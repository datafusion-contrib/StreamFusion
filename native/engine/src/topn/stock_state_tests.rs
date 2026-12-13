use super::*;

fn represented_ranker(algorithm: usize, snapshots: &[Vec<u8>]) -> TopNHandle {
    let descriptor = vec![i32::MIN, -1, -1, -1];
    let sorts = vec![SortColumn {
        index: 1,
        ascending: true,
        nulls_first: true,
    }];
    if algorithm == 2 {
        TopNHandle::UpdateFast(UpdatableTopNRanker::restore_partitions(
            vec![0],
            descriptor,
            vec![2],
            vec![i32::MIN, -1],
            sorts,
            3,
            true,
            true,
            snapshots,
            0,
        ))
    } else {
        let mut owner = TopNHandle::restore_partitions(
            vec![0],
            descriptor,
            sorts,
            0,
            3,
            true,
            algorithm == 1,
            false,
            0,
            snapshots,
            0,
        );
        if let TopNHandle::Retract(inner) = &mut owner {
            inner.enable_stock_state().unwrap();
        }
        owner
    }
}

#[test]
fn represented_partition_rows_keep_rank_payloads_identical_through_native_recovery() {
    for algorithm in 0..3 {
        for count in [2, 2051] {
            let mut source = represented_ranker(algorithm, &[]);
            source
                .push(
                    &crate::flink_key::represented_row_key_fixture(count, false, 20),
                    100,
                )
                .unwrap();
            let snapshots = source
                .snapshot_partitions(128)
                .into_values()
                .collect::<Vec<_>>();
            let mut target = represented_ranker(algorithm, &snapshots);
            for (binary, time) in [(true, 10), (false, 5)] {
                let expected = source
                    .push(
                        &crate::flink_key::represented_row_key_fixture(count, binary, time),
                        500,
                    )
                    .unwrap();
                let actual = target
                    .push(
                        &crate::flink_key::represented_row_key_fixture(count, !binary, time),
                        500,
                    )
                    .unwrap();
                assert_eq!(expected, actual, "algorithm={algorithm},count={count}");
                assert!(actual.num_rows() > 0);
            }
            if algorithm == 1 {
                let change = |binary| {
                    let input = crate::flink_key::represented_row_key_fixture(count, binary, 20);
                    let mut columns = input.columns().to_vec();
                    columns.push(Arc::new(Int8Array::from(vec![3; count])));
                    let mut fields = input
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| f.as_ref().clone())
                        .collect::<Vec<_>>();
                    fields.push(Field::new(ROW_KIND_COLUMN, DataType::Int8, false));
                    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
                };
                assert_eq!(
                    source.push(&change(true), 600).unwrap(),
                    target.push(&change(false), 600).unwrap()
                );
            }
        }
    }
}

#[test]
fn async_rank_partitions_preserve_two_barriers_after_live_mutation_and_close() {
    for algorithm in 0..3 {
        let mut rank = represented_ranker(algorithm, &[]);
        rank.push(
            &crate::flink_key::represented_row_key_fixture(12, false, 30),
            100,
        )
        .unwrap();
        let earlier = rank.capture_snapshot(128).unwrap();
        let earlier_sync = rank.snapshot_partitions(128);
        rank.push(
            &crate::flink_key::represented_row_key_fixture(21, true, 20),
            200,
        )
        .unwrap();
        let later = rank.capture_snapshot(128).unwrap();
        let later_sync = rank.snapshot_partitions(128);
        rank.push(
            &crate::flink_key::represented_row_key_fixture(6, false, 10),
            300,
        )
        .unwrap();
        drop(rank);
        for (capture, expected) in [(later, later_sync), (earlier, earlier_sync)] {
            let encoded = capture
                .key_groups()
                .into_iter()
                .map(|group| (group, capture.encode(group).unwrap()))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(encoded, expected, "rank algorithm: {algorithm}");
            let mut restored =
                represented_ranker(algorithm, &encoded.into_values().collect::<Vec<_>>());
            let mut synchronous =
                represented_ranker(algorithm, &expected.into_values().collect::<Vec<_>>());
            let next = crate::flink_key::represented_row_key_fixture(18, true, 5);
            assert_eq!(
                restored.push(&next, 400).unwrap(),
                synchronous.push(&next, 400).unwrap()
            );
        }
    }
}

#[test]
fn async_retracting_rank_preserves_nanosecond_payloads_at_the_barrier() {
    use streamfusion_bridge::timestamp::{timestamp_array, TimestampColumn, TimestampValue};

    let batch = |fraction, kind| {
        RecordBatch::try_from_iter(vec![
            (
                "key",
                Arc::new(timestamp_array([Some(
                    TimestampValue::new(-62_135_596_800_000, 123456).unwrap(),
                )])) as ArrayRef,
            ),
            (
                "sort",
                Arc::new(timestamp_array([Some(
                    TimestampValue::new(253_402_300_799_999, fraction).unwrap(),
                )])) as ArrayRef,
            ),
            (
                ROW_KIND_COLUMN,
                Arc::new(Int8Array::from(vec![kind])) as ArrayRef,
            ),
        ])
        .unwrap()
    };
    let restore = |snapshots: &[Vec<u8>]| {
        TopNHandle::restore_partitions(
            vec![0],
            vec![9],
            vec![SortColumn {
                index: 1,
                ascending: true,
                nulls_first: true,
            }],
            0,
            1,
            false,
            true,
            false,
            0,
            snapshots,
            0,
        )
    };
    let mut live = restore(&[]);
    live.push(&batch(999999, 0), 100).unwrap();
    let capture = live.capture_snapshot(128).unwrap();
    let old_bytes = live.snapshot_partitions(128);
    live.push(&batch(999999, 3), 200).unwrap();
    live.push(&batch(5, 0), 300).unwrap();
    drop(live);

    let encoded: BTreeMap<_, _> = capture
        .key_groups()
        .into_iter()
        .map(|group| (group, capture.encode(group).unwrap()))
        .collect();
    assert_eq!(encoded, old_bytes);
    let mut recovered = restore(&encoded.into_values().collect::<Vec<_>>());
    let actual = recovered.push(&batch(1, 0), 400).unwrap();
    let sort = TimestampColumn::try_new(actual.column(1).as_ref()).unwrap();
    assert_eq!(sort.value(0).unwrap().nano_of_milli(), 999999);
    assert_eq!(sort.value(1).unwrap().nano_of_milli(), 1);
}

fn ranker(limit: i64) -> TopNRanker {
    TopNRanker::new(
        vec![0],
        vec![SortColumn {
            index: 1,
            ascending: true,
            nulls_first: true,
        }],
        limit,
        true,
        false,
    )
}

#[test]
fn projected_rank_keeps_hidden_overflow_without_emitting_it_in_either_bundle_mode() {
    for mini in [false, true] {
        let mut ranker = ranker(3);
        ranker.net_diff = mini;
        let input = |scores: Vec<i64>| {
            RecordBatch::try_from_iter(vec![
                (
                    "k",
                    Arc::new(Int64Array::from(vec![1; scores.len()])) as ArrayRef,
                ),
                ("v", Arc::new(Int64Array::from(scores))),
            ])
            .unwrap()
        };
        ranker.push(&input(vec![10, 20, 30]), 1000).unwrap();
        if mini {
            assert_eq!(ranker.flush_net_diff().num_rows(), 3);
        }
        ranker.push(&input(vec![15]), 1500).unwrap();
        assert_eq!(ranker.groups.iter().next().unwrap().1.len(), 4);
        ranker.push(&input(vec![12]), 1600).unwrap();
        let partition = ranker.groups.iter().next().unwrap().1;
        assert_eq!(partition.len(), 4);
        let payload = ranker
            .converters
            .as_ref()
            .unwrap()
            .payload
            .convert_rows(partition.iter().map(|row| row.payload.row()))
            .unwrap();
        let scores = payload[1].as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(scores.values().as_ref(), &[10, 12, 15, 20]);
        if mini {
            let result = ranker.flush_net_diff();
            let ranks = result
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert!(ranks.values().iter().all(|rank| *rank <= 3));
        }
    }
}

#[test]
fn fast_top1_replacements_emit_updates_even_when_rank_is_not_projected() {
    for mini in [false, true] {
        for before in [false, true] {
            let mut ranker = ranker(1);
            ranker.output_rank_number = false;
            ranker.generate_update_before = before;
            ranker.net_diff = mini;
            let input = |score| {
                RecordBatch::try_from_iter(vec![
                    ("k", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
                    ("v", Arc::new(Int64Array::from(vec![score]))),
                ])
                .unwrap()
            };
            ranker.push(&input(10), 1000).unwrap();
            if mini {
                ranker.flush_net_diff();
            }
            let immediate = ranker.push(&input(5), 1100).unwrap();
            let result = if mini {
                ranker.flush_net_diff()
            } else {
                immediate
            };
            let kinds = result
                .column(2)
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap();
            assert_eq!(
                kinds.values().as_ref(),
                if before { &[1, 2][..] } else { &[2][..] }
            );
        }
    }
}

fn updating_ranker(projected: bool) -> UpdatableTopNRanker {
    UpdatableTopNRanker::new(
        vec![0],
        vec![-1],
        vec![0, 1],
        vec![-1, -1],
        vec![SortColumn {
            index: 2,
            ascending: true,
            nulls_first: true,
        }],
        3,
        projected,
        true,
    )
}

fn updating_batch(rows: &[(i64, i64, i8)]) -> RecordBatch {
    RecordBatch::try_from_iter(vec![
        (
            "k",
            Arc::new(Int64Array::from(vec![1; rows.len()])) as ArrayRef,
        ),
        (
            "id",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.0))),
        ),
        (
            "score",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
        ),
        (
            ROW_KIND_COLUMN,
            Arc::new(Int8Array::from_iter_values(rows.iter().map(|row| row.2))),
        ),
    ])
    .unwrap()
}

#[test]
fn updating_projected_rank_retains_the_overflow_group_and_continues_after_restore() {
    let mut ranker = updating_ranker(true);
    ranker
        .push(&updating_batch(&[(3, 10, 0), (4, 20, 0), (5, 30, 0)]), 0)
        .unwrap();
    ranker.push(&updating_batch(&[(2, 15, 0)]), 0).unwrap();
    assert_eq!(ranker.groups.iter().next().unwrap().1.len(), 4);
    let snapshots = ranker
        .snapshot_partitions(128)
        .into_values()
        .collect::<Vec<_>>();
    let mut restored = UpdatableTopNRanker::restore_partitions(
        vec![0],
        vec![-1],
        vec![0, 1],
        vec![-1, -1],
        vec![SortColumn {
            index: 2,
            ascending: true,
            nulls_first: true,
        }],
        3,
        true,
        true,
        &snapshots,
        0,
    );
    let input = updating_batch(&[(5, 7, 2)]);
    assert_eq!(
        write_ipc(&ranker.push(&input, 0).unwrap()),
        write_ipc(&restored.push(&input, 0).unwrap())
    );
    assert_eq!(restored.groups.iter().next().unwrap().1[0].stored_kind, 2);
}

#[cfg(feature = "rocksdb-state")]
#[test]
fn updating_raw_codec_accepts_old_rows_and_preserves_new_row_kinds_with_bounds() {
    use crate::state::RocksStateCodec;
    let mut ranker = updating_ranker(true);
    ranker
        .push(&updating_batch(&[(3, 10, 0), (4, 20, 0)]), 0)
        .unwrap();
    let codec = UpdatableTopNStateCodec::new(ranker.converters.as_ref().unwrap());
    let key = ranker.groups.iter().next().unwrap().0 .0.to_vec();
    let partition = ranker.groups.get_mut(&key).unwrap();
    let mut old = Vec::new();
    codec.raw_write(partition, &mut old);
    assert_eq!(codec.value_bytes(partition), old.len());
    assert!(codec.from_raw(&old).iter().all(|row| row.stored_kind == 0));
    partition[1].stored_kind = 2;
    partition.first_rank_end = Some(FirstRankEnd {
        value: 3,
        written_at: 1234,
    });
    let mut new = Vec::new();
    codec.raw_write(partition, &mut new);
    assert_eq!(codec.value_bytes(partition), new.len());
    assert_eq!(&new[..old.len()], &old);
    let decoded = codec.from_raw(&new);
    assert_eq!(
        decoded
            .iter()
            .map(|row| row.stored_kind)
            .collect::<Vec<_>>(),
        vec![0, 2]
    );
    assert_eq!(decoded.first_rank_end.unwrap().written_at, 1234);
}
