pub(crate) mod canonical_records;
use crate::*;

pub(crate) mod canonical_context;
pub(crate) mod canonical_memory;
pub(crate) mod heap_checkpoint;
pub(crate) mod ttl;
pub(crate) use ttl::*;

#[cfg(feature = "rocksdb-state")]
pub(crate) mod canonical_snapshot;
#[cfg(feature = "rocksdb-state")]
pub(crate) mod rocks_config;
#[cfg(all(feature = "rocksdb-io-uring", target_os = "linux"))]
mod rocks_io_uring;
#[cfg(feature = "rocksdb-state")]
pub(crate) mod rocks_jni;
#[cfg(feature = "rocksdb-state")]
pub(crate) mod rocks_lifecycle;
#[cfg(feature = "rocksdb-state")]
pub(crate) mod rocks_store;
#[cfg(feature = "rocksdb-state")]
pub(crate) use rocks_store::*;

/// The storage seam between a stateful operator and its per-key state. Operators are generic over
/// this trait and fully monomorphized — the memory implementation must compile to exactly the
/// direct `HashMap` accesses it replaced, so the hot per-row loop pays nothing for the seam.
///
/// Keys are Flink BinaryRow bytes (`ByteKey`); probes take borrowed `&[u8]` so a steady-state
/// lookup allocates nothing (the owned copy is made only when a key first enters the store).
///
/// The point-access methods carry a per-bundle contract for read-through backends: between
/// `begin_batch` (which must see every batch whose rows the operator will fold) and `end_bundle`,
/// every key of those batches is resident, so point accesses are truthful and allocation-free.
/// The memory store holds everything resident and the hooks default to no-ops.
pub(crate) trait KeyedStateStore<V> {
    /// The host backend copies values on MapState get/put rather than retaining row aliases.
    fn serializes_values(&self) -> bool {
        false
    }

    fn attach_memory(&mut self, _memory: StateMemory) {}
    fn owns_memory(&self) -> bool {
        false
    }
    fn account_memory(&mut self) -> Result<(), DataFusionError> {
        Ok(())
    }

    fn enable_resident_cache(&mut self, _limit: usize, _reservation: Option<MemoryReservation>) {}
    fn contains(&self, key: &[u8]) -> bool;
    fn get(&self, key: &[u8]) -> Option<&V>;
    fn get_mut(&mut self, key: &[u8]) -> Option<&mut V>;
    /// Admits a mutation before a read-through backend marks the state dirty.
    fn get_mut_if<F: FnOnce(&V) -> bool>(&mut self, key: &[u8], admit: F) -> Option<&mut V> {
        if self.get(key).is_some_and(admit) {
            self.get_mut(key)
        } else {
            None
        }
    }
    /// Inserts a fresh value for a key not currently present and returns it for mutation.
    fn insert(&mut self, key: ByteKey, value: V) -> &mut V;
    fn remove(&mut self, key: &[u8]);

    /// Makes actual savepoint keys resident before merging another transfer chunk. This reads
    /// raw state without expiring or refreshing it while the canonical import is in progress.
    /// Companion tables remain separate; their canonical import must follow the main rows.
    fn prepare_canonical_import(&mut self, _keys: &BinaryArray) -> Result<(), DataFusionError> {
        Ok(())
    }

    /// Hydrates the working set with every key the given batch can touch (the batch's key columns
    /// under the operator's BinaryRow encoding). Called before the operator folds the batch.
    fn begin_batch(
        &mut self,
        _batch: &RecordBatch,
        _key_columns: &[usize],
        _key_timestamp_precisions: &[i32],
    ) -> Result<(), DataFusionError> {
        Ok(())
    }

    /// Marks the end of the operator's logical bundle (an immediate-mode batch, or a mini-batch
    /// flush): point accesses for keys hydrated earlier are no longer guaranteed afterwards.
    fn end_bundle(&mut self) -> Result<(), DataFusionError> {
        Ok(())
    }

    /// The store's untracked footprint change since the last call (hydration, eviction) — folded
    /// into the operator's task off-heap accounting alongside the per-row deltas it tracks itself.
    fn footprint_delta(&mut self) -> isize {
        0
    }

    /// A read-through store's currently resident state, excluding separately reserved caches.
    /// Resident backends use the operator's incremental accounting instead.
    fn resident_bytes(&self) -> Option<usize> {
        None
    }

    /// Retains only the entries `keep` approves — the TTL sweep's surface for reclaiming keys that
    /// are never touched again. Default no-op: a persistent backend enforces TTL through its own
    /// read filtering and compaction instead of materializing the key space; only the resident
    /// memory store can (and should) walk its entries.
    fn retain_live(&mut self, _keep: &mut dyn FnMut(&[u8], &mut V) -> bool) {}

    /// Resolves any multiset extreme the current bundle's retractions invalidated for this key —
    /// a partial-view persistent backend reseeks its committed element table; the resident memory
    /// backend holds the full multiset and never needs it.
    fn resolve_multiset_extremes(&mut self, _key: &[u8]) -> Result<(), DataFusionError> {
        Ok(())
    }
}

/// Today's state backend: the whole working set resident in one hash map. This is the default
/// store every operator runs on unless a job selects a persistent backend.
#[derive(Clone)]
pub(crate) struct MemoryStateStore<V> {
    map: ahash::HashMap<ByteKey, V>,
}

impl<V> Default for MemoryStateStore<V> {
    fn default() -> Self {
        MemoryStateStore {
            map: ahash::HashMap::default(),
        }
    }
}

impl<V> KeyedStateStore<V> for MemoryStateStore<V> {
    #[inline]
    fn contains(&self, key: &[u8]) -> bool {
        self.map.contains_key(key)
    }

    #[inline]
    fn get(&self, key: &[u8]) -> Option<&V> {
        self.map.get(key)
    }

    #[inline]
    fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        self.map.get_mut(key)
    }

    #[inline]
    fn get_mut_if<F: FnOnce(&V) -> bool>(&mut self, key: &[u8], admit: F) -> Option<&mut V> {
        self.map.get_mut(key).filter(|value| admit(value))
    }

    #[inline]
    fn insert(&mut self, key: ByteKey, value: V) -> &mut V {
        self.map.entry(key).insert_entry(value).into_mut()
    }

    #[inline]
    fn remove(&mut self, key: &[u8]) {
        self.map.remove(key);
    }

    fn retain_live(&mut self, keep: &mut dyn FnMut(&[u8], &mut V) -> bool) {
        self.map.retain(|key, value| keep(&key.0, value));
    }
}

/// The resident map's full-iteration surface — snapshot and budget accounting walk every entry.
/// Only the memory store exposes it: a persistent store snapshots through its own commit path
/// instead of materializing the key space.
impl<V> MemoryStateStore<V> {
    pub(crate) fn keys(&self) -> impl Iterator<Item = &ByteKey> {
        self.map.keys()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&ByteKey, &V)> {
        self.map.iter()
    }
}

/// A resident key's value can be shared with an immutable checkpoint at the mailbox barrier.
#[derive(Clone)]
pub(crate) struct SharedMemoryStateStore<V>(MemoryStateStore<std::sync::Arc<V>>);

impl<V> Default for SharedMemoryStateStore<V> {
    fn default() -> Self {
        Self(MemoryStateStore::default())
    }
}

impl<V> SharedMemoryStateStore<V> {
    pub(crate) fn keys(&self) -> impl Iterator<Item = &ByteKey> {
        self.0.keys()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&ByteKey, &V)> {
        self.shared_values()
            .map(|(key, value)| (key, value.as_ref()))
    }

    pub(crate) fn shared_values(&self) -> impl Iterator<Item = (&ByteKey, &std::sync::Arc<V>)> {
        self.0.iter()
    }
}

impl<V: Clone> KeyedStateStore<V> for SharedMemoryStateStore<V> {
    #[inline]
    fn contains(&self, key: &[u8]) -> bool {
        self.0.contains(key)
    }

    #[inline]
    fn get(&self, key: &[u8]) -> Option<&V> {
        self.0.get(key).map(std::sync::Arc::as_ref)
    }

    #[inline]
    fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        self.0.get_mut(key).map(std::sync::Arc::make_mut)
    }

    #[inline]
    fn get_mut_if<F: FnOnce(&V) -> bool>(&mut self, key: &[u8], admit: F) -> Option<&mut V> {
        self.0
            .get_mut_if(key, |value| admit(value))
            .map(std::sync::Arc::make_mut)
    }

    #[inline]
    fn insert(&mut self, key: ByteKey, value: V) -> &mut V {
        std::sync::Arc::get_mut(self.0.insert(key, std::sync::Arc::new(value)))
            .expect("new state value")
    }

    #[inline]
    fn remove(&mut self, key: &[u8]) {
        self.0.remove(key);
    }

    fn retain_live(&mut self, keep: &mut dyn FnMut(&[u8], &mut V) -> bool) {
        self.0
            .retain_live(&mut |key, value| keep(key, std::sync::Arc::make_mut(value)));
    }
}
