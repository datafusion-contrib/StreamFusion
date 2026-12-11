use super::*;

// Keep a bounded map of the additive inputs before fan-out into the existing window state layout.
const MAX_PANE_BYTES: usize = 1024 * 1024;

#[derive(Default)]
pub(super) struct CountPanes {
    values: HashMap<(i64, OwnedRow), (i64, i32)>,
    bytes: usize,
}

impl CountPanes {
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

impl TumblingAggregator {
    pub(super) fn accumulate_count_panes(
        &mut self,
        batch: &RecordBatch,
        keys: &Rows,
        values: &ArrayRef,
    ) -> Result<(), DataFusionError> {
        let timestamps = column_i64(batch, "ts");
        let nulls = values.logical_nulls();
        let offset = self.effective_assignment_offset();
        let previous_bytes = self.count_panes.bytes;
        #[cfg(feature = "rocksdb-state")]
        let columns = key_column_indices(batch);
        #[cfg(feature = "rocksdb-state")]
        let mut encoder = self
            .store
            .as_ref()
            .map(|_| BinaryRowBatchEncoder::new(batch, &columns, &self.key_timestamp_precisions));
        for (row, &time) in timestamps.values().iter().enumerate() {
            let shifted = time.checked_add(offset).expect("shifted timestamp pane");
            let end = (shifted.div_euclid(self.slide_millis) + 1) * self.slide_millis - offset;
            let last = if self.cumulative {
                shifted - shifted.rem_euclid(self.window_millis) + self.window_millis - offset
            } else {
                end + self.window_millis - self.slide_millis
            };
            if last <= self.current_watermark {
                self.late_drops += 1;
                continue;
            }
            let key = keys.row(row).owned();
            let bytes = owned_row_bytes(&key) + std::mem::size_of::<(i64, i64, i32)>();
            let entry = self
                .count_panes
                .values
                .entry((end, key))
                .or_insert_with(|| {
                    self.count_panes.bytes += bytes;
                    #[cfg(feature = "rocksdb-state")]
                    let group = encoder.as_mut().map_or(-1, |encoder| {
                        self.store.as_ref().unwrap().key_group(encoder.hash(row))
                    });
                    #[cfg(not(feature = "rocksdb-state"))]
                    let group = -1;
                    (0, group)
                });
            entry.0 += i64::from(nulls.as_ref().is_none_or(|nulls| nulls.is_valid(row)));
        }
        self.memory
            .record((self.count_panes.bytes - previous_bytes) as isize);
        if self.count_panes.bytes >= MAX_PANE_BYTES || self.memory.account().is_err() {
            self.materialize_count_panes()?;
        }
        Ok(())
    }

    pub(super) fn materialize_count_panes(&mut self) -> Result<(), DataFusionError> {
        if self.count_panes.is_empty() {
            return Ok(());
        }
        let panes = std::mem::take(&mut self.count_panes);
        self.memory.forget(panes.bytes);
        let track = self.tracks_window_state();
        let windows = panes
            .values
            .iter()
            .map(|((end, key), &(count, group))| (key, count, group, self.partial_windows(*end)))
            .collect::<Vec<_>>();
        #[cfg(feature = "rocksdb-state")]
        if let Some(store) = &self.store {
            let mut probes = Vec::new();
            let mut db_keys = Vec::new();
            for (key, _, group, windows) in &windows {
                for &(_, end) in windows {
                    let entry = (end, (*key).clone());
                    if let std::collections::hash_map::Entry::Vacant(slot) =
                        self.store_groups.entry(entry)
                    {
                        db_keys.push(store.db_key(*group, end, key.row().data()));
                        probes.push(slot.key().clone());
                        if track {
                            self.memory.record(
                                (owned_row_bytes(key) + std::mem::size_of::<(i64, i32)>()) as isize,
                            );
                        }
                        slot.insert(*group);
                    }
                }
            }
            self.load_store_groups(probes, db_keys, track)?;
        }
        for (key, count, _, windows) in windows {
            for (start, end) in windows {
                let accumulators = self
                    .windows
                    .entry(end)
                    .or_insert_with(|| AlignedWindow {
                        start,
                        keys: HashMap::default(),
                    })
                    .keys
                    .entry(key.clone())
                    .or_insert_with(|| {
                        let accumulators = vec![self.aggregates[0].create_accumulator()];
                        if track {
                            self.memory.record(
                                (owned_row_bytes(key) + accumulators_bytes(&accumulators)) as isize,
                            );
                        }
                        accumulators
                    });
                (crate::aggregates::raw_accumulator(accumulators[0].as_mut())
                    .expect("captured accumulator") as &mut dyn std::any::Any)
                    .downcast_mut::<crate::aggregates::WindowCountAccumulator>()
                    .expect("window count factory")
                    .merge_count(count);
            }
        }
        #[cfg(feature = "rocksdb-state")]
        if self.store.is_some() {
            return self.finish_store_bundle(false);
        }
        self.memory.account()
    }
}
