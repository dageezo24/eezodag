#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Address(pub [u8; 20]);

impl Address {
    #[inline]
    pub fn from_bytes(b: [u8; 20]) -> Self { Address(b) }
    #[inline]
    pub fn as_bytes(&self) -> &[u8; 20] { &self.0 }
}
