# T16 Proofs

## T16.1 – Wire Envelope Roundtrip
- File: `t16_1_wire_envelope_roundtrip.log`
- Proves: SignedConsensusMsg ↔ GossipEnvelope encode/decode with strict kind check.

## T16.2 – Network Simulator
- File: `t16_2_sim_basics.log`
- Proves: Deterministic in-process simulator with latency and partition; messages block during partition and deliver post-heal.

## T16.3 – Multi-Node Harness (Happy Path)
- File: `t16_3_harness_happy.log`
- Proves: 3-node message flow: Proposal → PreVote → PreCommit; quorum observed via inbox aggregation.

## T16.4 – Fault Injection & Partition/Heal
- File: `t16_4_faults_partition.log`
- Proves: Byzantine double-prevote (equivocation) is observable; partition halts flow, healing resumes.
