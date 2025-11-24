#![cfg(feature = "persistence")]

use crate::block::{Block, BlockHeader};
use crate::metrics;
use bincode::{deserialize, serialize};
use rocksdb::{ColumnFamilyDescriptor, Options, WriteBatch, DB};
use std::time::Instant;
use thiserror::Error;
//use sha3::{Digest, Sha3_256};

const CF_BLOCKS: &str = "cf_blocks";
const CF_HEADERS: &str = "cf_headers";
const CF_TX_INDEX: &str = "cf_tx_index";
const CF_METADATA: &str = "cf_metadata";

const META_TIP: &[u8] = b"tip";
const META_GENESIS: &[u8] = b"genesis";

#[derive(Debug, Error)]
pub enum PersistError {
    #[error("rocksdb error: {0}")]
    Rocks(#[from] rocksdb::Error),
    #[error("codec error: {0}")]
    Codec(#[from] Box<bincode::ErrorKind>),
    #[error("not found")]
    NotFound,
}

pub type Result<T> = std::result::Result<T, PersistError>;

pub struct RocksStore {
    db: DB,
}

#[derive(Clone, Debug)]
pub struct OpenOpts {
    pub path: std::path::PathBuf,
    pub enable_compression: bool,
    pub cache_size_mb: usize,
}

impl Default for OpenOpts {
    fn default() -> Self {
        Self {
            path: "./data/eezo-db".into(),
            enable_compression: true,
            cache_size_mb: 128,
        }
    }
}

fn opts(enable_compression: bool, _cache_size_mb: usize) -> Options {
    let mut o = Options::default();
    o.create_if_missing(true);
    o.create_missing_column_families(true);
    if enable_compression {
        o.set_compression_type(rocksdb::DBCompressionType::Lz4);
    }
    // You can tune block cache/bloom here later.
    o
}

pub fn open_db(cfg: &crate::config::PersistenceCfg) -> Result<RocksStore> {
    let o = opts(cfg.enable_compression, cfg.cache_size_mb);
    let cfs = vec![
        ColumnFamilyDescriptor::new(CF_BLOCKS, Options::default()),
        ColumnFamilyDescriptor::new(CF_HEADERS, Options::default()),
        ColumnFamilyDescriptor::new(CF_TX_INDEX, Options::default()),
        ColumnFamilyDescriptor::new(CF_METADATA, Options::default()),
    ];

    let start = Instant::now();
    let db = DB::open_cf_descriptors(&o, &cfg.db_path, cfs)?;
    #[cfg(feature = "metrics")]
    {
        let ms = start.elapsed().as_millis() as u64;
        metrics::RECOVERY_DUR_MS.inc_by(ms);
    }

    Ok(RocksStore { db })
}

// ----- helpers -----

fn k_height(h: u64) -> [u8; 8] {
    h.to_be_bytes()
}

fn k_tx_hash(hash32: [u8; 32]) -> [u8; 32] {
    hash32
}

fn tx_hash(tx: &crate::SignedTx) -> [u8; 32] {
    use sha3::{Digest, Sha3_256};
    let bytes = crate::block::encode_signed_tx(tx);
    let mut hasher = Sha3_256::new();
    hasher.update(&bytes);
    let out = hasher.finalize();
    let mut h = [0u8; 32];
    h.copy_from_slice(&out[..32]);
    h
}

// ----- public API -----

impl RocksStore {
    pub fn set_genesis(&self, height: u64) -> Result<()> {
        let cf_meta = self.db.cf_handle(CF_METADATA).unwrap();
        let mut wb = WriteBatch::default();
        wb.put_cf(cf_meta, META_GENESIS, k_height(height));
        wb.put_cf(cf_meta, META_TIP, k_height(height));
        self.db.write(wb)?;
        Ok(())
    }

    pub fn get_genesis(&self) -> Result<u64> {
        let cf_meta = self.db.cf_handle(CF_METADATA).unwrap();
        if let Some(v) = self.db.get_cf(cf_meta, META_GENESIS)? {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&v);
            Ok(u64::from_be_bytes(buf))
        } else {
            Err(PersistError::NotFound)
        }
    }

    pub fn set_tip(&self, height: u64) -> Result<()> {
        let cf_meta = self.db.cf_handle(CF_METADATA).unwrap();
        self.db.put_cf(cf_meta, META_TIP, k_height(height))?;
        Ok(())
    }

    pub fn get_tip(&self) -> Result<u64> {
        let cf_meta = self.db.cf_handle(CF_METADATA).unwrap();
        if let Some(v) = self.db.get_cf(cf_meta, META_TIP)? {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&v);
            Ok(u64::from_be_bytes(buf))
        } else {
            Err(PersistError::NotFound)
        }
    }

    pub fn put_block(&self, height: u64, block: &Block) -> Result<()> {
        let cf_hdrs = self.db.cf_handle(CF_HEADERS).unwrap();
        let cf_blks = self.db.cf_handle(CF_BLOCKS).unwrap();
        let cf_txix = self.db.cf_handle(CF_TX_INDEX).unwrap();

        let start = Instant::now();

        // encode
        let hdr = BlockHeader {
            height: block.header.height,
            prev_hash: block.header.prev_hash,
            tx_root: block.header.tx_root,
            fee_total: block.header.fee_total,
            tx_count: block.header.tx_count,
            timestamp_ms: block.header.timestamp_ms,
        };
        let hdr_bytes = serialize(&hdr)?;
        let blk_bytes = serialize(block)?;

        // atomic batch
        let mut wb = WriteBatch::default();
        wb.put_cf(cf_hdrs, k_height(height), &hdr_bytes);
        wb.put_cf(cf_blks, k_height(height), &blk_bytes);

        for (idx, tx) in block.txs.iter().enumerate() {
            let key = k_tx_hash(tx_hash(tx));
            let val = serialize(&(height, idx as u32))?;
            wb.put_cf(cf_txix, key, val);
        }

        self.db.write(wb)?;

        #[cfg(feature = "metrics")]
        {
            let ms = start.elapsed().as_millis() as u64;
            metrics::PERSIST_WRITE_DUR_MS.inc_by(ms);
        }
        Ok(())
    }

    pub fn get_header(&self, height: u64) -> Result<BlockHeader> {
        let cf_hdrs = self.db.cf_handle(CF_HEADERS).unwrap();
        let start = Instant::now();
        let bytes = self
            .db
            .get_cf(cf_hdrs, k_height(height))?
            .ok_or(PersistError::NotFound)?;
        let hdr: BlockHeader = deserialize(&bytes)?;
        #[cfg(feature = "metrics")]
        {
            let ms = start.elapsed().as_millis() as u64;
            metrics::PERSIST_READ_DUR_MS.inc_by(ms);
        }
        Ok(hdr)
    }

    pub fn get_block(&self, height: u64) -> Result<Block> {
        let cf_blks = self.db.cf_handle(CF_BLOCKS).unwrap();
        let start = Instant::now();
        let bytes = self
            .db
            .get_cf(cf_blks, k_height(height))?
            .ok_or(PersistError::NotFound)?;
        let blk: Block = deserialize(&bytes)?;
        #[cfg(feature = "metrics")]
        {
            let ms = start.elapsed().as_millis() as u64;
            metrics::PERSIST_READ_DUR_MS.inc_by(ms);
        }
        Ok(blk)
    }

    pub fn lookup_tx(&self, hash32: [u8; 32]) -> Result<(u64, u32)> {
        let cf_txix = self.db.cf_handle(CF_TX_INDEX).unwrap();
        if let Some(v) = self.db.get_cf(cf_txix, k_tx_hash(hash32))? {
            let (h, idx): (u64, u32) = deserialize(&v)?;
            Ok((h, idx))
        } else {
            Err(PersistError::NotFound)
        }
    }
}