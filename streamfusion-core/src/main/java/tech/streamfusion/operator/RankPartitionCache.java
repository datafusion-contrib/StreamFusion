package tech.streamfusion.operator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.function.BiConsumer;
import org.apache.flink.core.memory.MemorySegmentFactory;
import org.apache.flink.table.data.binary.BinaryRowData;
import tech.streamfusion.compat.FlinkRankCache;

/** Runs the released rank cache policy while the working and durable rows stay in Rust. */
public final class RankPartitionCache {
  public interface Partitions {
    Long get(BinaryRowData key);

    void put(BinaryRowData key, long token);

    Collection<Long> liveTokens();
  }

  private final Partitions partitions;
  private final int keyArity;
  private final RankRowKeyOrder rowKeyOrder;
  private final List<Long> removed = new ArrayList<>();
  private long nextToken = 1;

  RankPartitionCache(int keyArity, long cacheSize, long ttlMillis, RankRowKeyOrder rowKeyOrder) {
    this.keyArity = keyArity;
    this.rowKeyOrder = rowKeyOrder;
    int maxPartitions = Math.max(1, (int) (cacheSize / 100));
    BiConsumer<Long, Boolean> onRemoval =
        (token, sizeEviction) -> removed.add(sizeEviction ? token : -token);
    partitions = FlinkRankCache.create(maxPartitions, ttlMillis, onRemoval);
  }

  RankRowKeyOrder rowKeyOrder() {
    return rowKeyOrder;
  }

  // Each record contributes the active token, eviction count and signed evicted tokens.
  // Positive tokens flush dirty rows. Expired tokens are discarded.
  long[] plan(byte[] keyBytes, int[] ends) {
    var segment = MemorySegmentFactory.wrap(keyBytes);
    var probe = new BinaryRowData(keyArity);
    long[] actions = new long[Math.multiplyExact(ends.length, 3)];
    int count = 0;
    int start = 0;
    for (int end : ends) {
      probe.pointTo(segment, start, end - start);
      Long token = partitions.get(probe);
      if (token == null) {
        token = nextToken;
        nextToken = Math.incrementExact(nextToken);
        partitions.put(probe.copy(), token);
      }
      if (count + 2 + removed.size() > actions.length) {
        actions = Arrays.copyOf(actions, Math.max(actions.length * 2, count + 2 + removed.size()));
      }
      actions[count++] = token;
      actions[count++] = removed.size();
      for (long eviction : removed) actions[count++] = eviction;
      removed.clear();
      start = end;
    }
    return Arrays.copyOf(actions, count);
  }

  long[] liveTokens() {
    var tokens = java.util.stream.LongStream.builder();
    partitions.liveTokens().forEach(tokens::add);
    removed.clear();
    return tokens.build().toArray();
  }
}
