//! Versioned committed state. Only the coordinator writes; workers read snapshots.
use super::timing::{LockTimings, TimedGuard};
use codedb::CodeDB;
use exepipe_common::acc_data::decode_account_info_from_bz;
use parking_lot::{Mutex, RwLock};
use qmdb::def::{BYTES_CACHE_SHARD_COUNT, OP_CREATE, OP_DELETE, OP_WRITE};
use qmdb::entryfile::readbuf::ReadBuf;
use qmdb::utils::{changeset::ChangeSet, hasher::Hash32};
use qmdb::ADS;
use revm::primitives::{Address, B256};
use revm::state::{AccountInfo, Bytecode};
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};

pub(crate) type ReadSet = HashMap<Hash32, u64>;
type Value = Option<Arc<[u8]>>;

struct VersionedValue {
    version: u64,
    value: Value,
}

type Values = HashMap<Hash32, Vec<VersionedValue>>;

struct PreparedWrite {
    hash: Hash32,
    shard: usize,
    baseline: Value,
    value: Value,
}

/// Attempt-private owned buffers. Preparing them never changes committed state.
/// After publication, unused baselines and containers are retired off-thread.
pub(crate) struct PreparedPublication {
    writes: Vec<PreparedWrite>,
    codes: Vec<(B256, Bytecode)>,
}

impl PreparedPublication {
    pub fn new(changes: &ChangeSet, codes: &HashMap<Address, Bytecode>) -> Self {
        // Native transfers usually publish two account records.
        let mut writes = Vec::with_capacity(2);
        changes.apply_op_in_range(|op, hash, _, value, old_value, _| {
            if matches!(op, OP_CREATE | OP_WRITE | OP_DELETE) {
                writes.push(PreparedWrite {
                    hash: *hash,
                    shard: VersionedState::shard_index(hash),
                    baseline: if op == OP_CREATE {
                        None
                    } else {
                        Some(Arc::from(old_value))
                    },
                    value: if op == OP_DELETE {
                        None
                    } else {
                        Some(Arc::from(value))
                    },
                });
            }
        });
        Self {
            writes,
            codes: codes
                .values()
                .map(|code| (code.hash_slow(), code.clone()))
                .collect(),
        }
    }
}

pub(crate) struct VersionedState {
    // Only the coordinator publishes. The watermark advances after all of a
    // transaction's writes are installed, so snapshots never see half a commit.
    version: AtomicU64,
    shards: [RwLock<Values>; BYTES_CACHE_SHARD_COUNT],
    codes: RwLock<HashMap<B256, Bytecode>>,
    base_codes: Mutex<HashMap<B256, Bytecode>>,
}

impl Default for VersionedState {
    fn default() -> Self {
        Self {
            version: AtomicU64::new(0),
            shards: std::array::from_fn(|_| RwLock::new(HashMap::new())),
            codes: RwLock::new(HashMap::new()),
            base_codes: Mutex::new(HashMap::new()),
        }
    }
}

impl VersionedState {
    fn shard_index(hash: &Hash32) -> usize {
        // Same partitioning as FAFO's byte cache.
        let index = u64::from_be_bytes(hash[..8].try_into().unwrap()) as usize;
        index % BYTES_CACHE_SHARD_COUNT
    }

    fn shard(&self, hash: &Hash32) -> &RwLock<Values> {
        &self.shards[Self::shard_index(hash)]
    }

    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    fn lookup<T: ADS>(
        values: &Values,
        ads: &T,
        height: i64,
        snapshot: u64,
        hash: &Hash32,
        key: &[u8],
    ) -> (u64, Value) {
        if let Some(history) = values.get(hash) {
            let index = history.partition_point(|entry| entry.version <= snapshot);
            let entry = &history[index.checked_sub(1).expect("snapshot was reclaimed")];
            return (entry.version, entry.value.clone());
        }
        // Keep the read guard held across the base read. A commit installs its
        // old value in the overlay before QMDB can update that key underneath us.
        let mut buf = ReadBuf::new();
        ads.read_entry(height, hash, key, &mut buf);
        if buf.is_empty() {
            (0, None)
        } else {
            (0, Some(Arc::from(buf.as_entry_bz().value())))
        }
    }

    #[cfg(test)]
    pub fn read<T: ADS>(
        &self,
        ads: &T,
        height: i64,
        snapshot: u64,
        hash: &Hash32,
        key: &[u8],
    ) -> (u64, Value) {
        self.read_timed(ads, height, snapshot, hash, key, None)
    }

    pub fn read_timed<T: ADS>(
        &self,
        ads: &T,
        height: i64,
        snapshot: u64,
        hash: &Hash32,
        key: &[u8],
        timing: Option<&mut LockTimings>,
    ) -> (u64, Value) {
        Self::lookup(
            &TimedGuard::new(|| self.shard(hash).read(), timing),
            ads,
            height,
            snapshot,
            hash,
            key,
        )
    }

    #[cfg(test)]
    pub fn account<T: ADS>(
        &self,
        ads: &T,
        code_db: &CodeDB,
        height: i64,
        snapshot: u64,
        address: &Address,
        hash: &Hash32,
    ) -> (u64, Option<AccountInfo>) {
        self.account_timed(ads, code_db, height, snapshot, address, hash, None)
    }

    // Preserve the account lookup arguments and add only a local timing sink.
    #[allow(clippy::too_many_arguments)]
    pub fn account_timed<T: ADS>(
        &self,
        ads: &T,
        code_db: &CodeDB,
        height: i64,
        snapshot: u64,
        address: &Address,
        hash: &Hash32,
        timing: Option<&mut LockTimings>,
    ) -> (u64, Option<AccountInfo>) {
        let (version, value) =
            self.read_timed(ads, height, snapshot, hash, address.as_slice(), timing);
        // Immutable bytes and bytecode can be decoded outside the shard lock.
        let Some(value) = value else {
            return (version, None);
        };
        let mut info = decode_account_info_from_bz(&value);
        if info.is_empty_code_hash() {
            info.code = Some(Bytecode::default());
        } else if info.code.is_none() {
            let code = if let Some(code) = self.codes.read().get(&info.code_hash) {
                code.clone()
            } else {
                let mut cache = self.base_codes.lock();
                cache
                    .entry(info.code_hash)
                    .or_insert_with(|| {
                        let code = code_db.get_byte_code(address);
                        assert_eq!(code.hash_slow(), info.code_hash);
                        code
                    })
                    .clone()
            };
            info.code = Some(code);
        }
        (version, Some(info))
    }

    #[cfg(test)]
    pub fn validate(&self, reads: &ReadSet) -> bool {
        self.validate_timed(reads, None)
    }

    pub fn validate_timed(&self, reads: &ReadSet, mut timing: Option<&mut LockTimings>) -> bool {
        // The sole coordinator is also the sole publisher: no commit can race
        // this validation, even though each key has its own shard guard.
        reads.iter().all(|(key, version)| {
            let values = TimedGuard::new(|| self.shard(key).read(), timing.as_deref_mut());
            values
                .get(key)
                .map_or(0, |history| history.last().unwrap().version)
                == *version
        })
    }

    /// Publish all writes together. Even deletions retain a version and an
    /// explicit absence value, so reads cannot resurrect a value from QMDB.
    #[cfg(test)]
    pub fn publish(&self, changes: &ChangeSet, codes: &HashMap<Address, Bytecode>) {
        let mut prepared = PreparedPublication::new(changes, codes);
        self.publish_prepared_timed(&mut prepared, None)
    }

    /// Called once, only for a validated attempt, by the sole coordinator.
    pub fn publish_prepared_timed(
        &self,
        prepared: &mut PreparedPublication,
        mut timing: Option<&mut LockTimings>,
    ) {
        let version = self.version() + 1;
        if !prepared.codes.is_empty() {
            let mut committed_codes = self.codes.write();
            for (hash, code) in prepared.codes.drain(..) {
                committed_codes.insert(hash, code);
            }
        }
        for write in &mut prepared.writes {
            let mut values =
                TimedGuard::new(|| self.shards[write.shard].write(), timing.as_deref_mut());
            let history = values.entry(write.hash).or_insert_with(|| {
                // The baseline and first committed value are always installed
                // together. Reserve both slots to avoid an immediate reallocation.
                let mut history = Vec::with_capacity(2);
                history.push(VersionedValue {
                    version: 0,
                    value: write.baseline.take(),
                });
                history
            });
            history.push(VersionedValue {
                version,
                value: write.value.take(),
            });
        }
        self.version.store(version, Ordering::Release);
    }

    /// Called only after the scoped workers have all stopped. Keep the latest
    /// overlay across blocks until QMDB has drained; discard older snapshots.
    pub fn compact(&self) {
        for shard in &self.shards {
            for history in shard.write().values_mut() {
                if history.len() > 1 {
                    let latest = history.pop().unwrap();
                    history.clear();
                    history.push(latest); // Reuse the allocation across blocks.
                }
            }
        }
    }

    /// Between blocks, forget keys whose latest write is already durable.
    /// No snapshot is active here; future reads can use the QMDB base again.
    pub fn prune_durable(&self, version: u64) {
        for shard in &self.shards {
            shard
                .write()
                .retain(|_, history| history.last().unwrap().version > version);
        }
    }

    /// Safe only after persistence and all speculative work have completed.
    pub fn clear(&self) {
        for shard in &self.shards {
            *shard.write() = HashMap::new();
        }
        self.codes.write().clear();
        self.base_codes.lock().clear();
        self.version.store(0, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use exepipe::test_helper::MockADS;
    use std::time::{Duration, Instant};

    #[test]
    fn prepared_buffers_are_private_and_moved_into_histories_without_copying() {
        let state = VersionedState::default();
        let mut ads = MockADS::new();
        let key = b"prepared existing key";
        let hash = qmdb::utils::hasher::hash(key);
        ads.add_entry(
            qmdb::test_helper::EntryBuilder::kv(key.as_slice(), b"old".as_slice())
                .build_and_dump(&[]),
        );
        let change = |value: &[u8], old: &[u8]| {
            let mut changes = ChangeSet::new();
            changes.add_op_with_old_value(
                OP_WRITE,
                qmdb::utils::byte0_to_shard_id(hash[0]) as u8,
                &hash,
                key,
                value,
                old,
                None,
            );
            changes.sort();
            changes
        };
        let mut prepared = PreparedPublication::new(&change(b"new", b"old"), &HashMap::new());
        let owned = prepared.writes[0].value.as_ref().unwrap().clone();
        let baseline = prepared.writes[0].baseline.as_ref().unwrap().clone();
        assert_eq!(state.version(), 0);
        assert_eq!(
            state.read(&ads, 1, 0, &hash, key).1.unwrap().as_ref(),
            b"old"
        );
        state.publish_prepared_timed(&mut prepared, None);
        let committed = state.read(&ads, 1, 1, &hash, key).1.unwrap();
        let original = state.read(&ads, 1, 0, &hash, key).1.unwrap();
        assert!(Arc::ptr_eq(&owned, &committed));
        assert!(Arc::ptr_eq(&baseline, &original));
        assert!(prepared.writes[0].value.is_none());
        assert!(prepared.writes[0].baseline.is_none());

        let mut next = PreparedPublication::new(&change(b"latest", b"new"), &HashMap::new());
        state.publish_prepared_timed(&mut next, None);
        // Existing histories keep their original baseline. The redundant private
        // baseline stays with the retired preparation rather than being freed here.
        assert!(next.writes[0].baseline.is_some());
        assert_eq!(
            state.read(&ads, 1, 0, &hash, key).1.unwrap().as_ref(),
            b"old"
        );
        assert_eq!(
            state.read(&ads, 1, 1, &hash, key).1.unwrap().as_ref(),
            b"new"
        );
        assert_eq!(
            state.read(&ads, 1, 2, &hash, key).1.unwrap().as_ref(),
            b"latest"
        );
    }

    #[test]
    fn discarded_preparation_releases_buffers_without_changing_state() {
        let state = VersionedState::default();
        let hash = qmdb::utils::hasher::hash(b"private key");
        let mut changes = ChangeSet::new();
        changes.add_op_with_old_value(
            OP_CREATE,
            qmdb::utils::byte0_to_shard_id(hash[0]) as u8,
            &hash,
            b"private key",
            b"private value",
            b"",
            None,
        );
        changes.sort();
        let prepared = PreparedPublication::new(&changes, &HashMap::new());
        let buffer = Arc::downgrade(prepared.writes[0].value.as_ref().unwrap());
        drop(prepared);
        assert!(buffer.upgrade().is_none());
        assert_eq!(state.version(), 0);
        assert!(!state.shard(&hash).read().contains_key(&hash));
    }

    #[test]
    fn snapshot_watermark_hides_partial_cross_shard_publication() {
        let state = VersionedState::default();
        let ads = MockADS::new();
        let mut first = [0; 32];
        first[7] = 1;
        let mut second = [0; 32];
        second[0] = 1;
        second[7] = 2;
        let mut changes = ChangeSet::new();
        changes.add_op_with_old_value(OP_CREATE, 0, &first, b"first", b"new", b"", None);
        changes.add_op_with_old_value(OP_CREATE, 1, &second, b"second", b"new", b"", None);
        changes.sort();
        // Pause publication after its first shard, before its second shard.
        let held = state.shard(&second).write();
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| state.publish(&changes, &HashMap::new()));
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut partially_installed = false;
            while Instant::now() < deadline {
                if state.shard(&first).read().contains_key(&first) {
                    partially_installed = true;
                    break;
                }
                std::thread::yield_now();
            }
            let snapshot = state.version();
            let old_first = state.read(&ads, 1, snapshot, &first, b"first").1;
            // Release before asserting, so failed assertions cannot strand the
            // scoped publisher behind a guard held by this thread.
            drop(held);
            writer.join().unwrap();
            assert!(partially_installed);
            assert_eq!(snapshot, 0);
            assert!(old_first.is_none());
            assert!(state
                .read(&ads, 1, snapshot, &second, b"second")
                .1
                .is_none());
            let snapshot = state.version();
            assert_eq!(snapshot, 1);
            for (hash, key) in [(first, b"first".as_slice()), (second, b"second".as_slice())] {
                assert_eq!(
                    state
                        .read(&ads, 1, snapshot, &hash, key)
                        .1
                        .unwrap()
                        .as_ref(),
                    b"new"
                );
            }
        });
    }
}
