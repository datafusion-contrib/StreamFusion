use super::*;
use jni::objects::{GlobalRef, JLongArray, JValue};

mod heap_order;
use heap_order::HeapOrder;
pub(super) use heap_order::KeyEdit;

pub(super) const MAX_PENDING_KEY_EDITS: usize = 128;

pub(super) struct CachedPartition {
    pub(super) key: ByteKey,
    pub(super) working: UpdatableTopNPartition,
    pub(super) shadowed: Vec<UpdatableRow>,
    pub(super) key_edits: Vec<KeyEdit>,
}

pub(super) struct UpdateCache {
    policy: GlobalRef,
    serialized_order: bool,
    heap_order: Option<HeapOrder>,
    pub(super) partitions: HashMap<i64, CachedPartition>,
    pub(super) bytes: usize,
}

impl UpdateCache {
    pub(super) fn new(
        policy: GlobalRef,
        serialized_order: bool,
        heap_order: Option<GlobalRef>,
    ) -> Self {
        Self {
            policy,
            serialized_order,
            heap_order: heap_order.map(HeapOrder),
            partitions: HashMap::default(),
            bytes: 0,
        }
    }

    pub(super) fn plan(
        &self,
        parts: &mut BinaryRowBatchEncoder<'_>,
        rows: usize,
    ) -> Result<Vec<i64>, DataFusionError> {
        let mut bytes = Vec::new();
        let mut offsets = Vec::with_capacity(rows);
        for row in 0..rows {
            bytes.extend_from_slice(parts.encode(row));
            offsets.push(i32::try_from(bytes.len()).map_err(|_| {
                DataFusionError::Execution("Top-N partition keys exceed JNI array limits".into())
            })?);
        }
        self.policy_result(|env| {
            let jbytes = env.byte_array_from_slice(&bytes)?;
            let joffsets = env.new_int_array(offsets.len() as i32)?;
            env.set_int_array_region(&joffsets, 0, &offsets)?;
            env.call_method(
                self.policy.as_obj(),
                "plan",
                "([B[I)[J",
                &[JValue::Object(&jbytes), JValue::Object(&joffsets)],
            )?
            .l()
        })
    }

    fn live_tokens(&self) -> Result<Vec<i64>, DataFusionError> {
        self.policy_result(|env| {
            env.call_method(self.policy.as_obj(), "liveTokens", "()[J", &[])?
                .l()
        })
    }

    fn policy_result(
        &self,
        read: impl for<'a> FnOnce(&mut JNIEnv<'a>) -> jni::errors::Result<jni::objects::JObject<'a>>,
    ) -> Result<Vec<i64>, DataFusionError> {
        let vm = streamfusion_bridge::JVM.get().ok_or_else(|| {
            DataFusionError::Execution("Top-N partition cache requires a Flink JVM".into())
        })?;
        let error = |err: jni::errors::Error| {
            DataFusionError::Execution(format!("Top-N partition cache: {err}"))
        };
        let mut env = vm.attach_current_thread().map_err(error)?;
        env.with_local_frame(4, |env| {
            let array = JLongArray::from(read(env)?);
            let mut actions = vec![0; env.get_array_length(&array)? as usize];
            env.get_long_array_region(&array, 0, &mut actions)?;
            Ok(actions)
        })
        .map_err(error)
    }

    pub(super) fn prepare_evictions(
        &self,
        actions: &[i64],
        groups: &mut impl KeyedStateStore<UpdatableTopNPartition>,
    ) -> Result<(), DataFusionError> {
        let mut actions = actions;
        let mut keys = BinaryBuilder::new();
        while !actions.is_empty() {
            let count = actions[1] as usize;
            for &token in &actions[2..2 + count] {
                if token > 0 {
                    if let Some(evicted) = self.partitions.get(&token) {
                        keys.append_value(&evicted.key.0);
                    }
                }
            }
            actions = &actions[2 + count..];
        }
        let keys = keys.finish();
        if !keys.is_empty() {
            groups.prepare_canonical_import(&keys)?;
        }
        Ok(())
    }

    pub(super) fn remove(
        &mut self,
        signed_token: i64,
        groups: &mut impl KeyedStateStore<UpdatableTopNPartition>,
        stamp: i64,
        delta: &mut isize,
        cache_delta: &mut isize,
        track: bool,
    ) -> Result<(), DataFusionError> {
        let token = signed_token.abs();
        if let Some(mut removed) = self.partitions.remove(&token) {
            if track {
                *cache_delta -= removed.bytes() as isize;
            }
            let publish_rows = signed_token > 0 && removed.is_dirty();
            removed.save_heap_order(self.heap_order.as_ref(), token, stamp, publish_rows, true)?;
            if publish_rows {
                let durable = durable_partition(groups, &removed.key, delta, track);
                removed.publish(durable, stamp, delta, track);
            }
        }
        Ok(())
    }

    pub(super) fn tracks_heap_order(&self) -> bool {
        self.heap_order.is_some()
    }

    pub(super) fn limit_pending_edits(
        &mut self,
        touched: HashSet<i64>,
        stamp: i64,
        cache_delta: &mut isize,
        track: bool,
    ) -> Result<(), DataFusionError> {
        for token in touched {
            if let Some(partition) = self.partitions.get_mut(&token) {
                if partition.key_edits.len() >= MAX_PENDING_KEY_EDITS {
                    if track {
                        *cache_delta -= partition.edit_bytes() as isize;
                    }
                    partition.save_heap_order(
                        self.heap_order.as_ref(),
                        token,
                        stamp,
                        false,
                        false,
                    )?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn working(
        &mut self,
        token: i64,
        part: &[u8],
        durable: &UpdatableTopNPartition,
        ttl: StateTtl,
        cache_delta: &mut isize,
        track: bool,
    ) -> Result<&mut CachedPartition, DataFusionError> {
        match self.partitions.entry(token) {
            std::collections::hash_map::Entry::Occupied(entry) => Ok(entry.into_mut()),
            std::collections::hash_map::Entry::Vacant(entry) => {
                let cached = CachedPartition::restore(
                    part,
                    durable,
                    ttl,
                    self.serialized_order,
                    self.heap_order.as_ref(),
                    token,
                )?;
                if track {
                    *cache_delta += cached.bytes() as isize;
                }
                Ok(entry.insert(cached))
            }
        }
    }

    pub(super) fn checkpoint(
        &mut self,
        groups: &mut impl KeyedStateStore<UpdatableTopNPartition>,
        stamp: i64,
        track: bool,
    ) -> Result<isize, DataFusionError> {
        let live_tokens = self.live_tokens()?;
        let live: HashSet<_> = live_tokens.iter().copied().collect();
        let expired: Vec<_> = self
            .partitions
            .keys()
            .filter(|id| !live.contains(id))
            .copied()
            .collect();
        let mut discarded = 0;
        for token in expired {
            let mut partition = self.partitions.remove(&token).expect("expired rank cache");
            if track {
                discarded += partition.bytes();
            }
            partition.save_heap_order(self.heap_order.as_ref(), token, stamp, false, true)?;
        }
        self.bytes -= discarded;
        let mut delta = -(discarded as isize);
        // Stock visits the Guava cache in this order. Heap TTL state cleanup can reshape
        // the durable map, which is observable when equal sort keys share an inner rank.
        let dirty: Vec<_> = live_tokens
            .into_iter()
            .filter(|token| {
                self.partitions.get(token).is_some_and(|partition| {
                    partition.is_dirty() || !partition.key_edits.is_empty()
                })
            })
            .collect();
        for chunk in dirty.chunks(512) {
            let mut keys = BinaryBuilder::new();
            for token in chunk {
                keys.append_value(&self.partitions[token].key.0);
            }
            groups.prepare_canonical_import(&keys.finish())?;
            for &token in chunk {
                let partition = self
                    .partitions
                    .get_mut(&token)
                    .expect("dirty rank cache token");
                let durable = durable_partition(groups, &partition.key, &mut delta, track);
                if track {
                    let edits = partition.edit_bytes();
                    self.bytes -= edits;
                    delta -= edits as isize;
                }
                partition.save_heap_order(self.heap_order.as_ref(), token, stamp, true, false)?;
                partition.publish(durable, stamp, &mut delta, track);
            }
            groups.end_bundle()?;
        }
        Ok(delta)
    }
}

fn durable_partition<'a>(
    groups: &'a mut impl KeyedStateStore<UpdatableTopNPartition>,
    key: &ByteKey,
    delta: &mut isize,
    track: bool,
) -> &'a mut UpdatableTopNPartition {
    if !groups.contains(&key.0) {
        if track {
            *delta += (key.len() + GROUP_ENTRY_OVERHEAD + TOPN_BOUND_BYTES) as isize;
        }
        return groups.insert(key.clone(), UpdatableTopNPartition::default());
    }
    groups.get_mut(&key.0).expect("resident Top-N partition")
}

impl CachedPartition {
    fn restore(
        part: &[u8],
        durable: &UpdatableTopNPartition,
        ttl: StateTtl,
        serialized_order: bool,
        heap_order: Option<&HeapOrder>,
        token: i64,
    ) -> Result<Self, DataFusionError> {
        let mut cached = Self {
            key: ByteKey::from(part),
            working: UpdatableTopNPartition::default(),
            shadowed: Vec::new(),
            key_edits: Vec::new(),
        };
        let live = durable.iter().filter(|row| !ttl.expired(row.ts_ms));
        if let Some(order) = heap_order {
            let live: Vec<_> = live.collect();
            let restored = order.restore(token, &cached.key, &live, ttl.now())?;
            let duplicate = live.windows(2).any(|pair| {
                pair[0].inner_rank == pair[1].inner_rank && pair[0].sort.row() == pair[1].sort.row()
            });
            if duplicate {
                let mut ordered: Vec<_> = restored.into_iter().map(|index| live[index]).collect();
                // Stable sort keeps the backend's iterator order at duplicate inner ranks.
                ordered.sort_by(|left, right| {
                    left.sort
                        .row()
                        .cmp(&right.sort.row())
                        .then(left.inner_rank.cmp(&right.inner_rank))
                });
                for row in ordered {
                    cached.restore_row(row, true, false);
                }
            } else {
                for row in live {
                    cached.working.push(row.clone());
                }
            }
        } else {
            for row in live {
                cached.restore_row(row, serialized_order, serialized_order);
            }
        }
        Ok(cached)
    }

    fn restore_row(&mut self, row: &UpdatableRow, resolve_ties: bool, serialized_order: bool) {
        // The last MapState entry at a duplicate rank wins in Flink's sorted cache.
        if resolve_ties {
            if let Some(previous) = self.working.last_mut() {
                if previous.inner_rank == row.inner_rank && previous.sort.row() == row.sort.row() {
                    // RocksDB compares the serialized row-key length before the payload bytes.
                    let replaces_previous = !serialized_order
                        || previous
                            .row_key
                            .0
                            .len()
                            .cmp(&row.row_key.0.len())
                            .then(previous.row_key.0.cmp(&row.row_key.0))
                            .is_lt();
                    if replaces_previous {
                        self.shadowed.push(std::mem::replace(previous, row.clone()));
                    } else {
                        self.shadowed.push(row.clone());
                    }
                    return;
                }
            }
        }
        self.working.push(row.clone());
    }

    fn save_heap_order(
        &mut self,
        heap_order: Option<&HeapOrder>,
        token: i64,
        stamp: i64,
        publish_rows: bool,
        retire: bool,
    ) -> Result<(), DataFusionError> {
        if let Some(order) = heap_order {
            let dirty = self
                .working
                .iter()
                .chain(&self.shadowed)
                .filter(|row| publish_rows && row.dirty)
                .map(|row| &row.row_key);
            order.save(token, &self.key, &self.key_edits, dirty, stamp, retire)?;
            self.key_edits.clear();
        }
        Ok(())
    }

    fn edit_bytes(&self) -> usize {
        self.key_edits.iter().map(KeyEdit::bytes).sum()
    }

    fn bytes(&self) -> usize {
        self.key.len()
            + GROUP_ENTRY_OVERHEAD
            + self.edit_bytes()
            + self
                .working
                .iter()
                .chain(&self.shadowed)
                .map(updatable_entry_bytes)
                .sum::<usize>()
    }

    fn is_dirty(&self) -> bool {
        self.working
            .iter()
            .chain(&self.shadowed)
            .any(|row| row.dirty)
    }

    fn publish(
        &mut self,
        durable: &mut UpdatableTopNPartition,
        stamp: i64,
        delta: &mut isize,
        track: bool,
    ) {
        for row in self
            .working
            .iter_mut()
            .chain(&mut self.shadowed)
            .filter(|row| row.dirty)
        {
            row.dirty = false;
            let mut saved = row.clone();
            saved.ts_ms = stamp;
            if track {
                *delta += updatable_entry_bytes(&saved) as isize;
            }
            if let Some(previous) = durable
                .iter_mut()
                .find(|previous| previous.row_key == row.row_key)
            {
                if track {
                    *delta -= updatable_entry_bytes(previous) as isize;
                }
                *previous = saved;
            } else {
                durable.push(saved);
            }
        }
        durable.sort_by(|left, right| {
            left.sort
                .row()
                .cmp(&right.sort.row())
                .then(left.inner_rank.cmp(&right.inner_rank))
        });
    }
}

pub(super) fn remove_durable(
    durable: &mut Option<&mut UpdatableTopNPartition>,
    key: &ByteKey,
    delta: &mut isize,
    track: bool,
) {
    if let Some(durable) = durable {
        if let Some(index) = durable.iter().position(|row| row.row_key == *key) {
            let removed = durable.remove(index);
            if track {
                *delta -= updatable_entry_bytes(&removed) as isize;
            }
        }
    }
}

pub(super) fn inner_rank(rows: &[UpdatableRow], index: usize) -> i32 {
    let first = rows.partition_point(|row| row.sort.row() < rows[index].sort.row());
    (index - first + 1) as i32
}

pub(super) fn refresh_peers(rows: &mut [UpdatableRow], sort: &OwnedRow) {
    let start = rows.partition_point(|row| row.sort.row() < sort.row());
    let end = rows.partition_point(|row| row.sort.row() <= sort.row());
    for (rank, row) in rows[start..end].iter_mut().enumerate() {
        let rank = rank as i32 + 1;
        if row.inner_rank != rank {
            row.inner_rank = rank;
            row.dirty = true;
        }
    }
}
