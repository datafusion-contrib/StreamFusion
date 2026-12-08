package tech.streamfusion.maxcompute;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.StatefulSink;
import org.apache.flink.api.connector.sink2.TwoPhaseCommittingSink;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import tech.streamfusion.maxcompute.MaxComputeTransactionalUpsertSink.StagedPartition;

/** Puts only complete partition manifests into Flink's checkpointed committer. */
final class MaxComputeStreamingUpsertManifests
    implements StatefulSink<byte[], byte[]>, TwoPhaseCommittingSink<byte[], StagedPartition> {
  private final MaxComputeTransactionalUpsertSink sink;
  private final int writers;

  MaxComputeStreamingUpsertManifests(MaxComputeTransactionalUpsertSink sink, int writers) {
    this.sink = sink;
    this.writers = writers;
  }

  static byte[] manifest(
      int subtask, long epoch, long next, Collection<StagedPartition> partitions,
      SimpleVersionedSerializer<StagedPartition> serializer) throws IOException {
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(subtask);
      out.writeLong(epoch);
      out.writeLong(next);
      out.writeInt(partitions.size());
      for (var partition : partitions) writeEntry(out, partition, serializer);
    }
    return bytes.toByteArray();
  }

  private static void writeEntry(DataOutputStream out, StagedPartition entry,
      SimpleVersionedSerializer<StagedPartition> serializer) throws IOException {
    byte[] encoded = serializer.serialize(entry);
    out.writeInt(encoded.length);
    out.write(encoded);
  }

  @Override
  public Writer createWriter(InitContext context) {
    return new Writer(context.getRestoredCheckpointId().orElse(0));
  }

  @Override
  public Writer restoreWriter(InitContext context, Collection<byte[]> recovered) throws IOException {
    var writer = createWriter(context);
    for (byte[] bytes : recovered) writer.restore(bytes, context.getRestoredCheckpointId().orElse(0));
    return writer;
  }

  @Override
  public SimpleVersionedSerializer<byte[]> getWriterStateSerializer() {
    return new SimpleVersionedSerializer<byte[]>() {
      @Override
      public int getVersion() {
        return 1;
      }

      @Override
      public byte[] serialize(byte[] bytes) {
        return bytes;
      }

      @Override
      public byte[] deserialize(int version, byte[] bytes) throws IOException {
        if (version != 1) throw new IOException("Unexpected MaxCompute manifest state version");
        return bytes;
      }
    };
  }

  @Override
  public Committer<StagedPartition> createCommitter() {
    return sink.createCommitter();
  }

  @Override
  public SimpleVersionedSerializer<StagedPartition> getCommittableSerializer() {
    return sink.getCommittableSerializer();
  }

  final class Writer
      implements StatefulSinkWriter<byte[], byte[]>, PrecommittingSinkWriter<byte[], StagedPartition> {
    private final long[] progress = new long[writers];
    private final long[] terminalEpochs = new long[writers];
    private final TreeMap<Long, Map<String, PartitionStreams>> pending = new TreeMap<>();
    private final SimpleVersionedSerializer<StagedPartition> serializer = getCommittableSerializer();

    Writer(long initialEpoch) {
      Arrays.fill(progress, initialEpoch);
      Arrays.fill(terminalEpochs, Long.MIN_VALUE);
    }

    @Override
    public void write(byte[] manifest, Context context) throws IOException {
      try (var in = new DataInputStream(new ByteArrayInputStream(manifest))) {
        int subtask = in.readInt();
        long epoch = in.readLong();
        long next = in.readLong();
        int count = in.readInt();
        if (subtask < 0 || subtask >= writers || next < epoch || count < 0) {
          throw new IOException("Invalid MaxCompute writer progress");
        }
        if (next == epoch) {
          if (count != 0 || (progress[subtask] != epoch && progress[subtask] != Long.MAX_VALUE)) {
            throw new IOException("Invalid MaxCompute writer registration");
          }
          progress[subtask] = epoch;
          return;
        }
        if (epoch != progress[subtask]) {
          throw new IOException("Unexpected MaxCompute checkpoint epoch for writer " + subtask
              + ": expected " + progress[subtask] + ", received " + epoch);
        }
        for (int i = 0; i < count; i++) add(epoch, readEntry(in, serializer.getVersion()));
        if (next == Long.MAX_VALUE) terminalEpochs[subtask] = epoch;
        progress[subtask] = next;
      }
    }

    private StagedPartition readEntry(DataInputStream in, int version) throws IOException {
      int length = in.readInt();
      if (length <= 0 || length > in.available()) {
        throw new IOException("Invalid MaxCompute staged manifest length " + length);
      }
      return serializer.deserialize(version, in.readNBytes(length));
    }

    private void add(long epoch, StagedPartition entry) throws IOException {
      var partitions = pending.computeIfAbsent(epoch, ignored -> new TreeMap<>());
      var session = partitions.computeIfAbsent(entry.partition, ignored -> new PartitionStreams(entry));
      if (!session.session.equals(entry.session)) {
        throw new IOException("Multiple MaxCompute sessions for partition " + entry.partition
            + " in epoch " + epoch);
      }
      for (int i = 0; i < entry.streams.size(); i++) {
        session.streams.merge(entry.streams.get(i), entry.versions.get(i), Math::max);
      }
    }

    @Override
    public Collection<StagedPartition> prepareCommit() {
      long common = Arrays.stream(progress).min().orElse(Long.MAX_VALUE);
      var ready = pending.headMap(common, false);
      var result = new ArrayList<StagedPartition>(ready.size());
      ready.forEach((epoch, partitions) ->
          partitions.values().forEach(session -> result.add(session.staged(epoch))));
      ready.clear();
      return result;
    }

    @Override
    public List<byte[]> snapshotState(long checkpointId) throws IOException {
      var bytes = new ByteArrayOutputStream();
      try (var out = new DataOutputStream(bytes)) {
        out.writeInt(progress.length);
        // At-least-once channels can deliver newer manifests while an older barrier
        // still waits for another writer. Flink restores at this barrier and replays them.
        for (int writer = 0; writer < writers; writer++) {
          long epoch = progress[writer];
          if (epoch != Long.MAX_VALUE || terminalEpochs[writer] >= checkpointId) {
            epoch = Math.min(epoch, checkpointId);
          }
          out.writeLong(epoch);
        }
        var beforeBarrier = pending.headMap(checkpointId, false);
        out.writeInt(serializer.getVersion());
        out.writeInt(beforeBarrier.values().stream().mapToInt(Map::size).sum());
        for (var epoch : beforeBarrier.entrySet()) {
          for (var partition : epoch.getValue().values()) {
            writeEntry(out, partition.staged(epoch.getKey()), serializer);
          }
        }
      }
      return List.of(bytes.toByteArray());
    }

    void restore(byte[] bytes, long checkpoint) throws IOException {
      try (var in = new DataInputStream(new ByteArrayInputStream(bytes))) {
        int previousWriters = in.readInt();
        long terminal = 0;
        for (int writer = 0; writer < previousWriters; writer++) {
          long epoch = in.readLong();
          if (previousWriters == writers) progress[writer] = epoch;
          if (epoch == Long.MAX_VALUE) terminal++;
          else if (epoch != checkpoint) {
            throw new IOException("MaxCompute writer state did not finish the restored barrier");
          }
        }
        int version = in.readInt();
        int count = in.readInt();
        if (previousWriters != writers && terminal == previousWriters) {
          Arrays.fill(progress, Long.MAX_VALUE);
        }
        for (int i = 0; i < count; i++) {
          var entry = readEntry(in, version);
          add(entry.epoch, entry);
        }
      }
    }

    @Override
    public void flush(boolean endOfInput) {}

    @Override
    public void close() {}
  }

  private static final class PartitionStreams {
    final String partition;
    final String session;
    final Map<String, Long> streams = new TreeMap<>();

    PartitionStreams(StagedPartition initial) {
      this.partition = initial.partition;
      this.session = initial.session;
    }

    StagedPartition staged(long epoch) {
      return new StagedPartition(
          partition, session, new ArrayList<>(streams.keySet()), new ArrayList<>(streams.values()), epoch);
    }
  }
}
