//! # ternary-mirror
//!
//! State mirroring for GPU cluster replication with ternary consistency.
//! Everything is in memory in one process: keys, versions and checksums.

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consistency {
    Consistent = 1,
    Lagging = 0,
    Diverged = -1,
}

#[derive(Debug, Clone)]
pub struct MirrorEntry {
    pub key: Vec<u8>,
    pub version: u64,
    pub checksum: u64,
}

#[derive(Debug, Clone)]
pub struct MirrorNode {
    pub id: String,
    entries: HashMap<Vec<u8>, MirrorEntry>,
    sync_lag: u64,
}

impl MirrorNode {
    pub fn new(id: &str) -> Self {
        Self {
            id: id.into(),
            entries: HashMap::new(),
            sync_lag: 0,
        }
    }

    pub fn put(&mut self, key: Vec<u8>, version: u64, checksum: u64) {
        self.entries.insert(
            key.clone(),
            MirrorEntry {
                key,
                version,
                checksum,
            },
        );
    }

    pub fn get(&self, key: &[u8]) -> Option<&MirrorEntry> {
        self.entries.get(key)
    }

    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }
}

pub struct MirrorManager {
    primary: MirrorNode,
    replicas: Vec<MirrorNode>,
    repair_count: u64,
    version: u64,
}

impl MirrorManager {
    pub fn new(primary_id: &str) -> Self {
        Self {
            primary: MirrorNode::new(primary_id),
            replicas: Vec::new(),
            repair_count: 0,
            version: 0,
        }
    }

    pub fn add_replica(&mut self, id: &str) {
        let mut replica = MirrorNode::new(id);
        // It has missed every write so far.
        replica.sync_lag = self.version;
        self.replicas.push(replica);
    }

    /// Store a value and return its version, which only ever increases.
    pub fn write_primary(&mut self, key: Vec<u8>, data: &[u8]) -> u64 {
        self.version = self.version.saturating_add(1);
        self.primary.put(key, self.version, simple_hash(data));
        for replica in &mut self.replicas {
            replica.sync_lag = replica.sync_lag.saturating_add(1);
        }
        self.version
    }

    /// Sync a replica: copy entries from primary that are newer. Returns 0 for
    /// an index with no replica.
    pub fn sync_replica(&mut self, replica_idx: usize) -> usize {
        let Some(replica) = self.replicas.get_mut(replica_idx) else {
            return 0;
        };
        let mut synced = 0;
        for entry in self.primary.entries.values() {
            let needs_sync = match replica.get(&entry.key) {
                None => true,
                Some(r) => r.version < entry.version,
            };
            if needs_sync {
                replica.put(entry.key.clone(), entry.version, entry.checksum);
                synced += 1;
            }
        }
        replica.sync_lag = 0;
        synced
    }

    /// `Lagging` while the replica is missing writes, `Diverged` once more than
    /// five writes have passed without a sync, or if it holds something the
    /// primary never wrote. An index with no replica is `Diverged`.
    pub fn consistency(&self, replica_idx: usize) -> Consistency {
        let Some(replica) = self.replicas.get(replica_idx) else {
            return Consistency::Diverged;
        };
        let known = |key: &Vec<u8>| self.primary.entries.contains_key(key);
        if !replica.entries.keys().all(known) {
            return Consistency::Diverged;
        }
        let mut behind = false;
        for (key, primary_entry) in &self.primary.entries {
            match replica.get(key) {
                None => behind = true,
                Some(r) if r.version < primary_entry.version => behind = true,
                Some(r)
                    if r.version > primary_entry.version
                        || r.checksum != primary_entry.checksum =>
                {
                    return Consistency::Diverged
                }
                _ => {}
            }
        }
        match behind {
            false => Consistency::Consistent,
            true if replica.sync_lag > 5 => Consistency::Diverged,
            true => Consistency::Lagging,
        }
    }

    /// Replace a replica's entries with the primary's. Returns the number
    /// copied, or 0 for an index with no replica.
    pub fn repair(&mut self, replica_idx: usize) -> usize {
        let Some(replica) = self.replicas.get_mut(replica_idx) else {
            return 0;
        };
        replica.entries = self.primary.entries.clone();
        replica.sync_lag = 0;
        self.repair_count += 1;
        replica.entries.len()
    }

    pub fn replica_count(&self) -> usize {
        self.replicas.len()
    }
    pub fn repairs(&self) -> u64 {
        self.repair_count
    }
}

fn simple_hash(data: &[u8]) -> u64 {
    let mut h: u64 = 14695981039346656037;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(1099511628211);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_write_and_read() {
        let mut mm = MirrorManager::new("primary");
        mm.write_primary(b"key1".to_vec(), b"data1");
        assert!(mm.primary.get(b"key1").is_some());
    }

    #[test]
    fn test_sync_replica() {
        let mut mm = MirrorManager::new("primary");
        mm.add_replica("r1");
        mm.write_primary(b"k".to_vec(), b"v");
        let synced = mm.sync_replica(0);
        assert_eq!(synced, 1);
        assert_eq!(mm.replicas[0].entry_count(), 1);
    }

    #[test]
    fn test_consistency_after_sync() {
        let mut mm = MirrorManager::new("primary");
        mm.add_replica("r1");
        mm.write_primary(b"k".to_vec(), b"v");
        mm.sync_replica(0);
        assert_eq!(mm.consistency(0), Consistency::Consistent);
    }

    #[test]
    fn test_lagging() {
        let mut mm = MirrorManager::new("primary");
        mm.add_replica("r1");
        mm.write_primary(b"k".to_vec(), b"v");
        assert_eq!(mm.consistency(0), Consistency::Lagging);
    }

    #[test]
    fn test_repair() {
        let mut mm = MirrorManager::new("primary");
        mm.add_replica("r1");
        mm.write_primary(b"k1".to_vec(), b"v1");
        mm.write_primary(b"k2".to_vec(), b"v2");
        mm.repair(0);
        assert_eq!(mm.consistency(0), Consistency::Consistent);
        assert_eq!(mm.repairs(), 1);
    }

    #[test]
    fn test_diverged_after_corruption() {
        let mut mm = MirrorManager::new("primary");
        mm.add_replica("r1");
        mm.write_primary(b"k".to_vec(), b"v1");
        mm.sync_replica(0);
        // Corrupt replica
        mm.replicas[0].put(b"k".to_vec(), 1, 999);
        assert_eq!(mm.consistency(0), Consistency::Diverged);
    }

    #[test]
    fn test_multi_replica() {
        let mut mm = MirrorManager::new("primary");
        mm.add_replica("r1");
        mm.add_replica("r2");
        mm.write_primary(b"k".to_vec(), b"v");
        mm.sync_replica(0);
        assert_eq!(mm.replica_count(), 2);
        assert_eq!(mm.consistency(0), Consistency::Consistent);
        assert_eq!(mm.consistency(1), Consistency::Lagging);
    }

    #[test]
    fn test_incremental_sync() {
        let mut mm = MirrorManager::new("primary");
        mm.add_replica("r1");
        mm.write_primary(b"k1".to_vec(), b"v1");
        mm.sync_replica(0);
        mm.write_primary(b"k2".to_vec(), b"v2");
        let synced = mm.sync_replica(0);
        assert_eq!(synced, 1); // only k2 synced
    }

    #[test]
    fn test_random_histories_match_the_definition() {
        let mut s = 41u64;
        let mut rnd = |n: u64| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            s % n
        };
        for _ in 0..300 {
            let mut mm = MirrorManager::new("p");
            mm.add_replica("r");
            // The model: the last value written per key, on each side.
            let mut primary = HashMap::new();
            let mut replica = HashMap::new();
            let mut unsynced = 0;
            for step in 0..30u32 {
                if rnd(4) == 0 {
                    mm.sync_replica(0);
                    replica = primary.clone();
                    unsynced = 0;
                } else {
                    let key = vec![rnd(4) as u8];
                    mm.write_primary(key.clone(), &step.to_le_bytes());
                    primary.insert(key, step);
                    unsynced += 1;
                }
                let want = if primary == replica {
                    Consistency::Consistent
                } else if unsynced > 5 {
                    Consistency::Diverged
                } else {
                    Consistency::Lagging
                };
                assert_eq!(mm.consistency(0), want);
            }
            mm.sync_replica(0);
            assert_eq!(mm.consistency(0), Consistency::Consistent);
        }
    }

    #[test]
    fn test_replica_added_late_has_missed_every_write() {
        let mut mm = MirrorManager::new("p");
        for i in 0..6u8 {
            mm.write_primary(vec![i], b"v");
        }
        mm.add_replica("r");
        assert_eq!(mm.consistency(0), Consistency::Diverged);
    }

    #[test]
    fn test_unknown_replica_is_not_consistent() {
        let mut mm = MirrorManager::new("p");
        assert_eq!(mm.sync_replica(3), 0);
        assert_eq!(mm.repair(3), 0);
        assert_eq!(mm.repairs(), 0);
        assert_eq!(mm.consistency(3), Consistency::Diverged);
    }
}
