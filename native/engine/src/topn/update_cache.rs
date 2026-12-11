use super::*;
use jni::objects::{GlobalRef, JLongArray, JValue};

pub(super) struct CachedPartition {
    pub(super) key: ByteKey,
    pub(super) working: UpdatableTopNPartition,
    pub(super) shadowed: Vec<UpdatableRow>,
}

pub(super) struct UpdateCache {
    policy: GlobalRef,
    serialized_order: bool,
    pub(super) partitions: HashMap<i64, CachedPartition>,
    pub(super) bytes: usize,
}

impl UpdateCache {
    pub(super) fn new(policy: GlobalRef, serialized_order: bool) -> Self {
        Self {
            policy,
            serialized_order,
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
    ) {
        if let Some(mut removed) = self.partitions.remove(&signed_token.abs()) {
            if track {
                *cache_delta -= removed.bytes() as isize;
            }
            if signed_token > 0 && removed.is_dirty() {
                let durable = durable_partition(groups, &removed.key, delta, track);
                removed.publish(durable, stamp, delta, track);
            }
        }
    }

    pub(super) fn working(
        &mut self,
        token: i64,
        part: &[u8],
        durable: &UpdatableTopNPartition,
        ttl: StateTtl,
        cache_delta: &mut isize,
        track: bool,
    ) -> &mut CachedPartition {
        let serialized_order = self.serialized_order;
        self.partitions.entry(token).or_insert_with(|| {
            let cached = CachedPartition::restore(part, durable, ttl, serialized_order);
            if track {
                *cache_delta += cached.bytes() as isize;
            }
            cached
        })
    }

    pub(super) fn checkpoint(
        &mut self,
        groups: &mut impl KeyedStateStore<UpdatableTopNPartition>,
        stamp: i64,
        track: bool,
    ) -> Result<isize, DataFusionError> {
        let live: HashSet<i64> = self.live_tokens()?.into_iter().collect();
        let mut discarded = 0;
        self.partitions.retain(|id, partition| {
            let live = live.contains(id);
            if !live && track {
                discarded += partition.bytes();
            }
            live
        });
        self.bytes -= discarded;
        let mut delta = -(discarded as isize);
        let mut dirty = self
            .partitions
            .values_mut()
            .filter(|partition| partition.is_dirty());
        loop {
            let chunk: Vec<_> = dirty.by_ref().take(512).collect();
            if chunk.is_empty() {
                return Ok(delta);
            }
            let mut keys = BinaryBuilder::new();
            for partition in &chunk {
                keys.append_value(&partition.key.0);
            }
            groups.prepare_canonical_import(&keys.finish())?;
            for partition in chunk {
                let durable = durable_partition(groups, &partition.key, &mut delta, track);
                partition.publish(durable, stamp, &mut delta, track);
            }
            groups.end_bundle()?;
        }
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
    ) -> Self {
        let mut cached = Self {
            key: ByteKey::from(part),
            working: UpdatableTopNPartition::default(),
            shadowed: Vec::new(),
        };
        for row in durable.iter().filter(|row| !ttl.expired(row.ts_ms)) {
            if serialized_order {
                if let Some(previous) = cached.working.last_mut() {
                    if previous.inner_rank == row.inner_rank
                        && previous.sort.row() == row.sort.row()
                    {
                        // Stock first indexes each sort group by saved inner rank. The last
                        // durable MapState entry at a duplicate rank wins in the visible buffer.
                        // RocksDB orders the serialized row-key length before its payload bytes.
                        if previous
                            .row_key
                            .0
                            .len()
                            .cmp(&row.row_key.0.len())
                            .then(previous.row_key.0.cmp(&row.row_key.0))
                            .is_lt()
                        {
                            cached
                                .shadowed
                                .push(std::mem::replace(previous, row.clone()));
                        } else {
                            cached.shadowed.push(row.clone());
                        }
                        continue;
                    }
                }
            }
            cached.working.push(row.clone());
        }
        cached
    }

    fn bytes(&self) -> usize {
        self.key.len()
            + GROUP_ENTRY_OVERHEAD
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
