use super::*;
use arrow::array::Decimal128Array;
use std::hint::black_box;
use streamfusion::bench::UniqueUpdatingJoin;

pub(super) fn bench(c: &mut Criterion) {
    let mut suite = c.benchmark_group("engine/heap_capture");
    const KEY_GROUPS: usize = 128;
    const DISTINCT_VALUES_PER_KEY: usize = 8;
    for keys in [1_024, 16_384] {
        let rows = keys * DISTINCT_VALUES_PER_KEY;
        let key: ArrayRef = Arc::new(Int64Array::from_iter_values(
            (0..rows).map(|index| (index % keys) as i64),
        ));
        let amounts: ArrayRef = Arc::new(
            Decimal128Array::from_iter_values((0..rows).map(|index| (index as i128) - 10_000))
                .with_precision_and_scale(18, 3)
                .unwrap(),
        );
        let users: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..rows).map(|index| format!("user-{:08}-{}", index, "x".repeat(40))),
        ));
        let input =
            RecordBatch::try_from_iter(vec![("key", key), ("amount", amounts), ("user", users)])
                .unwrap();
        let mut group = GroupBy::new(vec![0, 1, 7], vec![0, 2803, 3], vec![-1, 1, 2], vec![0]);
        group.update(&input);
        assert_eq!(
            group.snapshot_partitions(KEY_GROUPS),
            group.capture_heap(KEY_GROUPS).encode()
        );

        let mut join = UniqueUpdatingJoin::new(input.schema(), false);
        join.push(&input, true);
        // One match per key on the other side avoids materializing the full Cartesian product.
        join.push(&input.slice(0, keys), false);
        let join_snapshot = join.capture_heap(KEY_GROUPS);
        assert_eq!(
            join.snapshot_partitions(KEY_GROUPS),
            join_snapshot.encode().values().map(Vec::len).sum::<usize>()
        );
        drop(join_snapshot);

        suite.throughput(Throughput::Elements(keys as u64));
        for stage in ["sync", "capture", "encode"] {
            let group_snapshot = group.capture_heap(KEY_GROUPS);
            let join_snapshot = join.capture_heap(KEY_GROUPS);
            suite.bench_function(BenchmarkId::new(format!("group/{stage}"), keys), |b| {
                b.iter(|| match stage {
                    "sync" => {
                        black_box(group.snapshot_partitions(KEY_GROUPS));
                    }
                    "capture" => {
                        black_box(group.capture_heap(KEY_GROUPS));
                    }
                    _ => {
                        black_box(group_snapshot.encode());
                    }
                })
            });
            suite.bench_function(BenchmarkId::new(format!("join/{stage}"), keys), |b| {
                b.iter(|| match stage {
                    "sync" => {
                        black_box(join.snapshot_partitions(KEY_GROUPS));
                    }
                    "capture" => {
                        black_box(join.capture_heap(KEY_GROUPS));
                    }
                    _ => {
                        black_box(join_snapshot.encode());
                    }
                })
            });
        }
    }
    suite.finish();
}
