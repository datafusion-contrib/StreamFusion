use super::*;
use std::cmp::Reverse;
use std::collections::BinaryHeap;

impl TumblingAggregator {
    fn cumulative_prefix(&self) -> bool {
        self.cumulative && self.slide_millis != self.window_millis
    }

    fn shared_base(&self, end: i64) -> i64 {
        (end + self.effective_assignment_offset() - 1).div_euclid(self.window_millis)
            * self.window_millis
            - self.effective_assignment_offset()
    }

    pub(super) fn slice_end_thresholds(
        &self,
        ends: impl IntoIterator<Item = i64>,
    ) -> BTreeMap<i64, i64> {
        match &self.calendar {
            Some(calendar) => calendar.end_thresholds(ends),
            None => ends.into_iter().map(|end| (end, end)).collect(),
        }
    }

    pub(super) fn shared_assignments(&mut self, slice_ends: &[i64]) -> Vec<Option<(i64, i64)>> {
        let last_end = |end| {
            if self.cumulative_prefix() {
                self.shared_base(end) + self.window_millis
            } else {
                end - self.slide_millis + self.window_millis
            }
        };
        let deadlines = self.calendar.as_ref().map(|calendar| {
            calendar.end_thresholds(
                slice_ends
                    .iter()
                    .copied()
                    .flat_map(|end| [end, last_end(end)]),
            )
        });
        let deadline = |end| deadlines.as_ref().map_or(end, |dates| dates[&end]);
        let mut assignments = Vec::with_capacity(slice_ends.len());
        for &end in slice_ends {
            if deadline(end) > self.current_watermark {
                assignments.push(Some((end, end)));
                continue;
            }
            if deadline(last_end(end)) <= self.current_watermark {
                assignments.push(None);
                continue;
            }
            let mut timer = end + self.slide_millis;
            while self
                .calendar
                .as_ref()
                .map_or(timer, |calendar| calendar.end_thresholds([timer])[&timer])
                <= self.current_watermark
            {
                timer += self.slide_millis;
            }
            let target = if self.cumulative_prefix() {
                self.shared_base(end) + self.slide_millis
            } else {
                end
            };
            assignments.push(Some((target, timer)));
        }
        self.late_drops += assignments
            .iter()
            .filter(|assignment| assignment.is_none())
            .count() as u64;
        assignments
    }

    pub(super) fn add_slice_timer(
        &mut self,
        end: i64,
        key: OwnedRow,
        key_group: i32,
    ) -> Result<bool, DataFusionError> {
        #[cfg(feature = "rocksdb-state")]
        if self.slice_deadline_known {
            self.next_slice_end = Some(self.next_slice_end.map_or(end, |next| next.min(end)));
        }
        let bytes = self
            .tracks_window_state()
            .then(|| owned_row_bytes(&key) + std::mem::size_of::<(i64, i32)>());
        let added = self
            .slice_timers
            .entry(end)
            .or_default()
            .insert(key, key_group)
            .is_none();
        if let Some(bytes) = bytes.filter(|_| added) {
            self.memory.record(bytes as isize);
        }
        Ok(added)
    }

    pub(super) fn persist_slice_timers(&mut self) -> Result<(), DataFusionError> {
        #[cfg(feature = "rocksdb-state")]
        if let Some(store) = &mut self.store {
            store.put_slice_timers(self.slice_timers.iter().flat_map(|(&end, keys)| {
                keys.iter()
                    .map(move |(key, &group)| (group, end, key.row().data()))
            }))?;
        }
        Ok(())
    }

    pub(super) fn clear_resident_slice_timers(&mut self) {
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some() {
            self.slice_timers.clear();
            self.memory.set(self.computed_state_bytes());
            self.memory.account_shrink();
        }
    }

    pub(super) fn slice_key_group(&self, batch: &RecordBatch, row: usize) -> i32 {
        #[cfg(feature = "rocksdb-state")]
        if let Some(store) = &self.store {
            return store.key_group(binary_row_hash(
                batch,
                &key_column_indices(batch),
                row,
                &self.key_timestamp_precisions,
            ));
        }
        let _ = (batch, row);
        -1
    }

    pub(super) fn update_shared(
        &mut self,
        batch: &RecordBatch,
        discard_closed_windows: bool,
    ) -> Result<(), DataFusionError> {
        let ends = column_i64(batch, "ts")
            .values()
            .iter()
            .map(|time| {
                (time + self.effective_assignment_offset()).div_euclid(self.slide_millis)
                    * self.slide_millis
                    + self.slide_millis
                    - self.effective_assignment_offset()
            })
            .collect::<Vec<_>>();
        let assignments = if discard_closed_windows {
            self.shared_assignments(&ends)
        } else {
            ends.iter().map(|&end| Some((end, end))).collect()
        };
        let key_arrays = key_arrays(batch);
        self.key_types = key_types(&key_arrays);
        let encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
        let values = (0..self.aggregates.len())
            .map(|i| batch.column_by_name(&format!("value{i}")).expect("value"))
            .collect::<Vec<_>>();
        let mut grouped = ahash::HashMap::default();
        let mut timers = ahash::HashMap::default();
        for (row, assignment) in assignments.into_iter().enumerate() {
            if let Some((target, timer)) = assignment {
                let key = encoded.row(row);
                grouped
                    .entry((target - self.slide_millis, target, key))
                    .or_insert_with(Vec::new)
                    .push(row as u32);
                if self.legacy_slices {
                    let last = target + self.window_millis - self.slide_millis;
                    let mut end = timer;
                    while end <= last {
                        timers.entry((end, key)).or_insert(row);
                        end += self.slide_millis;
                    }
                } else {
                    timers.entry((timer, key)).or_insert(row);
                }
                // Released 1.18 combiners see MIN until the first watermark after restore.
                if self.timer_watermark_uninitialized {
                    timers.entry((target, key)).or_insert(row);
                }
            }
        }
        #[cfg(feature = "rocksdb-state")]
        let key_columns = key_column_indices(batch);
        #[cfg(feature = "rocksdb-state")]
        let mut encoder = self.store.as_ref().map(|_| {
            BinaryRowBatchEncoder::new(batch, &key_columns, &self.key_timestamp_precisions)
        });
        for ((timer, key), row) in timers {
            #[cfg(feature = "rocksdb-state")]
            let key_group = self.store.as_ref().map_or(-1, |store| {
                store.key_group(encoder.as_mut().expect("persistent key encoder").hash(row))
            });
            #[cfg(not(feature = "rocksdb-state"))]
            let key_group = -1;
            let _ = row;
            self.add_slice_timer(timer, key.owned(), key_group)?;
        }
        self.hydrate_and_accumulate(batch, grouped, &values)?;
        #[cfg(feature = "rocksdb-state")]
        if !self.has_pending_store_groups() {
            self.clear_resident_slice_timers();
        }
        self.memory.account()
    }

    pub(super) fn update_shared_partial(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<(), DataFusionError> {
        let assignments = self.shared_assignments(column_i64(batch, "slice_end").values());
        self.merge_shared_partial(
            batch,
            assignments
                .into_iter()
                .map(|assignment| assignment.map(|(target, timer)| (target, Some(timer))))
                .collect(),
        )
    }

    pub(super) fn merge_shared_partial(
        &mut self,
        batch: &RecordBatch,
        assignments: Vec<Option<(i64, Option<i64>)>>,
    ) -> Result<(), DataFusionError> {
        let key_arrays = key_arrays(batch);
        self.key_types = key_types(&key_arrays);
        let encoded = encode_keys(&mut self.key_converter, &key_arrays, batch.num_rows());
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some() {
            let touched = assignments
                .iter()
                .enumerate()
                .filter_map(|(row, assignment)| {
                    assignment.map(|(target, _)| {
                        (
                            target - self.slide_millis,
                            target,
                            encoded.row(row),
                            row as u32,
                        )
                    })
                })
                .collect::<Vec<_>>();
            self.hydrate_store_groups(batch, &touched)?;
        }
        let mut field = 0;
        let partials = self
            .aggregates
            .iter()
            .map(|aggregate| {
                aggregate
                    .state_fields()
                    .iter()
                    .map(|_| {
                        let column = batch
                            .column_by_name(&format!("partial{field}"))
                            .expect("partial");
                        field += 1;
                        column
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        for (row, assignment) in assignments.into_iter().enumerate() {
            let Some((target, timer)) = assignment else {
                continue;
            };
            let key = encoded.row(row).owned();
            let accumulators = self.accumulators(target - self.slide_millis, target, key.clone());
            for (accumulator, columns) in accumulators.iter_mut().zip(&partials) {
                accumulator.merge_batch(
                    &columns
                        .iter()
                        .map(|column| column.slice(row, 1))
                        .collect::<Vec<_>>(),
                )?;
            }
            if let Some(timer) = timer {
                let group = self.slice_key_group(batch, row);
                if self.timer_watermark_uninitialized {
                    self.add_slice_timer(target, key.clone(), group)?;
                }
                self.add_slice_timer(timer, key, group)?;
            }
        }
        self.memory.set(self.computed_state_bytes());
        self.memory.account()?;
        #[cfg(feature = "rocksdb-state")]
        self.write_through_store_with_timers(true)?;
        self.clear_resident_slice_timers();
        Ok(())
    }

    #[cfg(feature = "rocksdb-state")]
    fn hydrate_slice_timers(&mut self) -> Result<(), DataFusionError> {
        self.hydrate_slice_timers_from(None)
    }

    #[cfg(feature = "rocksdb-state")]
    fn hydrate_slice_timers_from(&mut self, lower_end: Option<i64>) -> Result<(), DataFusionError> {
        if let Some(store) = &self.store {
            let parser = self
                .key_converter
                .as_ref()
                .expect("slice key converter")
                .parser();
            let timers = match lower_end {
                Some(end) => store.slice_timers_from(end)?,
                None => store.slice_timers()?,
            };
            for (key_group, end, bytes) in timers {
                self.slice_timers
                    .entry(end)
                    .or_default()
                    .insert(parser.parse(&bytes).owned(), key_group);
            }
            self.memory.set(self.computed_state_bytes());
            self.memory.account()?;
        }
        Ok(())
    }

    fn load_slices(
        &mut self,
        ends: &[i64],
        key: &OwnedRow,
        key_group: i32,
    ) -> Result<(), DataFusionError> {
        #[cfg(feature = "rocksdb-state")]
        if let Some(store) = &self.store {
            let missing = ends
                .iter()
                .copied()
                .filter(|end| {
                    !self
                        .windows
                        .get(end)
                        .is_some_and(|window| window.keys.contains_key(key))
                })
                .collect::<Vec<_>>();
            if missing.is_empty() {
                return Ok(());
            }
            let probes = missing
                .iter()
                .map(|&end| store.db_key(key_group, end, key.row().data()))
                .collect::<Vec<_>>();
            let states = store.get(&probes)?;
            for (end, state) in missing.into_iter().zip(states) {
                if let Some((start, state)) = state {
                    let accumulators = self.accumulators_from_scalars(&state);
                    if self.tracks_window_state() {
                        self.memory.record(
                            (owned_row_bytes(key) + accumulators_bytes(&accumulators)) as isize,
                        );
                    }
                    self.windows
                        .entry(end)
                        .or_insert_with(|| AlignedWindow {
                            start,
                            keys: HashMap::default(),
                        })
                        .keys
                        .insert(key.clone(), accumulators);
                }
            }
            self.memory.account()?;
        }
        let _ = (ends, key, key_group);
        Ok(())
    }

    fn remove_slice(
        &mut self,
        end: i64,
        key: &OwnedRow,
        key_group: i32,
    ) -> Result<(), DataFusionError> {
        let track = self.tracks_window_state();
        if let Some(window) = self.windows.get_mut(&end) {
            if let Some(accumulators) = window.keys.remove(key) {
                if track {
                    self.memory
                        .forget(owned_row_bytes(key) + accumulators_bytes(&accumulators));
                }
            }
            if window.keys.is_empty() {
                self.windows.remove(&end);
            }
        }
        #[cfg(feature = "rocksdb-state")]
        if let Some(store) = &mut self.store {
            store.delete_slice(key_group, end, key.row().data())?;
        }
        let _ = key_group;
        Ok(())
    }

    fn merged_slices(
        &mut self,
        end: i64,
        key: &OwnedRow,
        key_group: i32,
    ) -> Result<Option<Vec<Box<dyn Accumulator>>>, DataFusionError> {
        let namespaces = if self.cumulative_prefix() {
            let first = self.shared_base(end) + self.slide_millis;
            if first == end {
                vec![first]
            } else {
                vec![first, end]
            }
        } else {
            (0..self.window_millis / self.slide_millis)
                .map(|i| end - i * self.slide_millis)
                .collect()
        };
        self.load_slices(&namespaces, key, key_group)?;
        let mut merged = self
            .aggregates
            .iter()
            .map(WindowAggregate::create_accumulator)
            .collect::<Vec<_>>();
        let mut present = false;
        for namespace in namespaces {
            if let Some(source) = self
                .windows
                .get_mut(&namespace)
                .and_then(|window| window.keys.get_mut(key))
            {
                present = true;
                for ((target, source), aggregate) in merged
                    .iter_mut()
                    .zip(source.iter_mut())
                    .zip(&self.aggregates)
                {
                    if matches!(aggregate, WindowAggregate::Count) {
                        let count = (crate::aggregates::raw_accumulator(source.as_mut())
                            .expect("captured accumulator")
                            as &mut dyn std::any::Any)
                            .downcast_ref::<crate::aggregates::WindowCountAccumulator>()
                            .expect("window count factory")
                            .count();
                        (crate::aggregates::raw_accumulator(target.as_mut())
                            .expect("captured accumulator")
                            as &mut dyn std::any::Any)
                            .downcast_mut::<crate::aggregates::WindowCountAccumulator>()
                            .expect("window count factory")
                            .merge_count(count);
                        continue;
                    }
                    let before = self.memory.tracking().then(|| source.size());
                    let state = source.state()?;
                    let columns = state
                        .iter()
                        .map(ScalarValue::to_array)
                        .collect::<Result<Vec<_>, _>>()?;
                    if aggregate.state_requires_restore() {
                        let mut restored = aggregate.create_accumulator();
                        restored.merge_batch(&columns)?;
                        *source = restored;
                    }
                    if let Some(before) = before {
                        self.memory.record(source.size() as isize - before as isize);
                    }
                    target.merge_batch(&columns)?;
                }
            }
        }
        Ok(present.then_some(merged))
    }

    pub(super) fn flush_shared_to(
        &mut self,
        watermark: i64,
        consume: &mut dyn FnMut(RecordBatch) -> Result<(), DataFusionError>,
    ) -> Result<(), DataFusionError> {
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some()
            && self.calendar.is_none()
            && self.slice_deadline_known
            && self.next_slice_end.is_none_or(|end| end > watermark)
        {
            return Ok(());
        }
        #[cfg(feature = "rocksdb-state")]
        let lower_end = (self.calendar.is_none() && self.slice_deadline_known)
            .then_some(self.next_slice_end)
            .flatten();
        #[cfg(feature = "rocksdb-state")]
        {
            // A COUNT bundle owns both the open slice values and their timers until flush.
            // Commit both before firing so expiry cannot leave a pending write for a closed slice.
            if self.has_pending_store_groups() {
                self.write_through_store_with_timers(true)?;
                self.clear_resident_slice_timers();
            }
            self.slice_deadline_known = false;
            self.hydrate_slice_timers_from(lower_end)?;
        }
        let mut deadlines = self.slice_end_thresholds(self.slice_timers.keys().copied());
        let mut queue = deadlines
            .iter()
            .map(|(&end, &epoch)| Reverse((epoch, end)))
            .collect::<BinaryHeap<_>>();
        let mut output = output::WindowOutput::new(self);
        while let Some(Reverse((epoch, end))) = queue.peek().copied() {
            if epoch > watermark {
                break;
            }
            queue.pop();
            let state_before_end = self.memory.state_bytes;
            let Some(timers) = self.slice_timers.remove(&end) else {
                continue;
            };
            if self.tracks_window_state() {
                self.memory.forget(
                    timers
                        .keys()
                        .map(|key| owned_row_bytes(key) + std::mem::size_of::<(i64, i32)>())
                        .sum(),
                );
            }
            for (key, key_group) in timers {
                #[cfg(feature = "rocksdb-state")]
                if let Some(store) = &mut self.store {
                    store.delete_slice_timer(key_group, end, key.row().data())?;
                }
                let merged = self.merged_slices(end, &key, key_group)?;
                let mut live = false;
                if let Some(mut merged) = merged {
                    live = crate::aggregates::window_group_is_live(self.live_count, &mut merged)?;
                    if live {
                        let start = if self.cumulative {
                            self.shared_base(end)
                        } else {
                            end - self.window_millis
                        };
                        output.push(self, key.clone(), start, end, &mut merged, consume)?;
                    }
                    if self.cumulative_prefix() {
                        let first = self.shared_base(end) + self.slide_millis;
                        let replacement_bytes = self
                            .memory
                            .tracking()
                            .then(|| owned_row_bytes(&key) + accumulators_bytes(&merged));
                        let replaced = self
                            .windows
                            .entry(first)
                            .or_insert_with(|| AlignedWindow {
                                start: first - self.slide_millis,
                                keys: HashMap::default(),
                            })
                            .keys
                            .insert(key.clone(), merged);
                        if let Some(bytes) = replacement_bytes {
                            self.memory.record(bytes as isize);
                            if let Some(previous) = replaced {
                                self.memory
                                    .forget(owned_row_bytes(&key) + accumulators_bytes(&previous));
                            }
                        }
                        #[cfg(feature = "rocksdb-state")]
                        if self.store.is_some() {
                            self.store_groups.insert((first, key.clone()), key_group);
                        }
                    }
                }
                let next = end + self.slide_millis;
                if (self.cumulative_prefix() && next <= self.shared_base(end) + self.window_millis)
                    || (!self.cumulative && !self.legacy_slices && live)
                {
                    let first_for_end = !self.slice_timers.contains_key(&next);
                    self.add_slice_timer(next, key.clone(), key_group)?;
                    if first_for_end {
                        let epoch = *deadlines
                            .entry(next)
                            .or_insert_with(|| self.slice_end_thresholds([next])[&next]);
                        queue.push(Reverse((epoch, next)));
                    }
                }
                if self.cumulative_prefix() {
                    let first = self.shared_base(end) + self.slide_millis;
                    if end != first {
                        self.remove_slice(end, &key, key_group)?;
                    }
                    if end == self.shared_base(end) + self.window_millis {
                        self.remove_slice(first, &key, key_group)?;
                        #[cfg(feature = "rocksdb-state")]
                        self.store_groups.remove(&(first, key.clone()));
                    }
                } else {
                    self.remove_slice(
                        end - self.window_millis + self.slide_millis,
                        &key,
                        key_group,
                    )?;
                }
                if self.memory.tracking() {
                    debug_assert_eq!(self.memory.state_bytes, self.computed_state_bytes());
                }
                #[cfg(feature = "rocksdb-state")]
                if self.store.is_some() {
                    self.memory.account()?;
                    self.write_through_store()?;
                } else if self.memory.state_bytes > state_before_end {
                    self.memory.account()?;
                }
                #[cfg(not(feature = "rocksdb-state"))]
                if self.memory.state_bytes > state_before_end {
                    self.memory.account()?;
                }
            }
            self.memory.account()?;
        }
        self.next_timer_deadline = queue
            .peek()
            .map_or(i64::MIN, |Reverse((epoch, _))| epoch.saturating_sub(1));
        self.memory.set(self.computed_state_bytes());
        self.memory.account_shrink();
        self.persist_slice_timers()?;
        self.clear_resident_slice_timers();
        #[cfg(feature = "rocksdb-state")]
        {
            self.next_slice_end = queue.peek().map(|Reverse((epoch, _))| *epoch);
            self.slice_deadline_known = self.store.is_some() && self.calendar.is_none();
        }
        output.emit(self, consume)
    }

    #[cfg(feature = "rocksdb-state")]
    pub(super) fn shared_canonical_partitions(
        &mut self,
        max_parallelism: usize,
        timestamp_precisions: &[i32],
    ) -> Result<BTreeMap<i32, Vec<u8>>, DataFusionError> {
        self.write_through_store_with_timers(true)?;
        self.hydrate_slice_timers()?;
        for group in self.store.as_ref().unwrap().scan_all()? {
            let key = self
                .key_converter
                .as_ref()
                .unwrap()
                .parser()
                .parse(&group.key)
                .owned();
            let accumulators = self.accumulators_from_scalars(&group.state);
            self.windows
                .entry(group.end)
                .or_insert_with(|| AlignedWindow {
                    start: group.start,
                    keys: HashMap::default(),
                })
                .keys
                .insert(key, accumulators);
        }
        self.memory.set(self.computed_state_bytes());
        self.memory.account()?;
        let result = self.snapshot_partitions(max_parallelism, timestamp_precisions);
        self.windows.clear();
        self.clear_resident_slice_timers();
        Ok(result)
    }

    #[cfg(feature = "rocksdb-state")]
    pub(super) fn import_shared_partitions(
        &mut self,
        snapshots: &[Vec<u8>],
        timer_deadline: i64,
    ) -> Result<(), DataFusionError> {
        self.shared_slices = true;
        self.store.as_mut().unwrap().set_shared_slices(true);
        for bytes in snapshots {
            for batch in read_ipc_if_present(bytes) {
                if let Some(watermark) = batch.schema().metadata().get("current_watermark") {
                    self.current_watermark = self
                        .current_watermark
                        .max(watermark.parse().expect("watermark"));
                }
                let kind_index = batch
                    .schema()
                    .index_of("window_record_kind")
                    .expect("shared snapshot layout");
                let kinds = batch
                    .column(kind_index)
                    .as_any()
                    .downcast_ref::<UInt8Array>()
                    .unwrap();
                let ends = column_i64(&batch, "window_end");
                let starts = column_i64(&batch, "window_start");
                let key_columns = (2..kind_index).collect::<Vec<_>>();
                let arrays = key_columns
                    .iter()
                    .map(|&i| batch.column(i))
                    .collect::<Vec<_>>();
                let keys = encode_keys(&mut self.key_converter, &arrays, batch.num_rows());
                let mut rows = Vec::new();
                let mut entries = Vec::new();
                let store = self.store.as_mut().unwrap();
                for row in 0..batch.num_rows() {
                    let key_group = store.key_group(binary_row_hash(
                        &batch,
                        &key_columns,
                        row,
                        &self.key_timestamp_precisions,
                    ));
                    if kinds.value(row) == 1 {
                        store.put_slice_timer(key_group, ends.value(row), keys.row(row).data())?;
                    } else {
                        rows.push(row as u32);
                        entries.push((
                            store.db_key(key_group, ends.value(row), keys.row(row).data()),
                            starts.value(row),
                        ));
                    }
                }
                let indices = UInt32Array::from(rows);
                let states = batch.columns()[kind_index + 1..]
                    .iter()
                    .map(|column| take(column, &indices, None))
                    .collect::<Result<Vec<_>, _>>()?;
                store.put(&entries, &states)?;
            }
        }
        self.store
            .as_mut()
            .unwrap()
            .adopt_restored(self.current_watermark, timer_deadline);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attached_cumulative_window_partials_keep_independent_ends_after_restore() {
        let batch = RecordBatch::try_from_iter(vec![
            (
                "window_start",
                Arc::new(Int64Array::from(vec![2000, 2000])) as ArrayRef,
            ),
            (
                "window_end",
                Arc::new(Int64Array::from(vec![3000, 4000])) as ArrayRef,
            ),
            ("key0", Arc::new(Int64Array::from(vec![1, 1])) as ArrayRef),
            ("value0", Arc::new(Int64Array::from(vec![4, 6])) as ArrayRef),
        ])
        .unwrap();
        let mut before = TumblingAggregator::new(2000, 2000, true, vec![0], vec![22]);
        before.update_attached_final(&batch).unwrap();
        before.shared_slices = true;
        let bytes = before.snapshot();
        let mut restored = TumblingAggregator::restore(2000, 2000, true, vec![0], vec![22], &bytes);
        assert!(restored.shared_slices);
        let key = restored.windows[&3000].keys.keys().next().unwrap().clone();
        for (end, expected) in [(3000, 4), (4000, 6)] {
            let mut states = restored.merged_slices(end, &key, -1).unwrap().unwrap();
            assert_eq!(
                states[0].evaluate().unwrap(),
                ScalarValue::Int64(Some(expected))
            );
        }
    }
}
