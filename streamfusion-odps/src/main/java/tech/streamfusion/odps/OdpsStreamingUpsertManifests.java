package tech.streamfusion.odps;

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
import tech.streamfusion.odps.OdpsTransactionalUpsertSink.StagedPartition;

/** Puts only complete partition manifests into Flink's checkpointed committer. */
final class OdpsStreamingUpsertManifests
    implements StatefulSink<byte[], byte[]>, TwoPhaseCommittingSink<byte[], StagedPartition> {
  private final OdpsTransactionalUpsertSink sink;
  private final int writers;

  OdpsStreamingUpsertManifests(OdpsTransactionalUpsertSink sink, int writers) {
    this.sink = sink;
    this.writers = writers;
  }

  static byte[] manifest(
      int subtask, long epoch, long next, Collection<StagedPartition> partitions,
      SimpleVersionedSerializer<StagedPartition> serializer) throws IOException {
    if (partitions.size() > 1) throw new IOException("Expected one static MaxCompute partition");
    var bytes = new ByteArrayOutputStream();
    try (var out = new DataOutputStream(bytes)) {
      out.writeInt(subtask);
      out.writeLong(epoch);
      out.writeLong(next);
      if (!partitions.isEmpty()) out.write(serializer.serialize(partitions.iterator().next()));
    }
    return bytes.toByteArray();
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
    private final TreeMap<Long, PartitionStreams> pending = new TreeMap<>();
    private final SimpleVersionedSerializer<StagedPartition> serializer = getCommittableSerializer();

    Writer(long initialEpoch) {
      Arrays.fill(progress, initialEpoch);
    }

    @Override
    public void write(byte[] manifest, Context context) throws IOException {
      try (var in = new DataInputStream(new ByteArrayInputStream(manifest))) {
        int subtask = in.readInt();
        long epoch = in.readLong();
        long next = in.readLong();
        if (subtask < 0 || subtask >= writers || next < epoch) {
          throw new IOException("Invalid MaxCompute writer progress");
        }
        if (next == epoch) {
          if (in.available() > 0
              || (progress[subtask] != epoch && progress[subtask] != Long.MAX_VALUE)) {
            throw new IOException("Invalid MaxCompute writer registration");
          }
          progress[subtask] = epoch;
          return;
        }
        if (epoch != progress[subtask]) {
          throw new IOException("Unexpected MaxCompute checkpoint epoch for writer " + subtask
              + ": expected " + progress[subtask] + ", received " + epoch);
        }
        if (in.available() > 0) {
          add(epoch, serializer.deserialize(serializer.getVersion(), in.readAllBytes()));
        }
        progress[subtask] = next;
      }
    }

    private void add(long epoch, StagedPartition entry) throws IOException {
      var session = pending.computeIfAbsent(epoch, ignored -> new PartitionStreams(entry));
      if (!session.session.equals(entry.session) || !session.partition.equals(entry.partition)) {
        throw new IOException("Multiple MaxCompute sessions for epoch " + epoch);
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
      ready.forEach((epoch, session) -> result.add(session.staged(epoch)));
      ready.clear();
      return result;
    }

    @Override
    public List<byte[]> snapshotState(long checkpointId) throws IOException {
      var bytes = new ByteArrayOutputStream();
      try (var out = new DataOutputStream(bytes)) {
        out.writeInt(progress.length);
        for (long epoch : progress) out.writeLong(epoch);
        out.writeInt(serializer.getVersion());
        out.writeInt(pending.size());
        for (var session : pending.entrySet()) {
          byte[] encoded = serializer.serialize(session.getValue().staged(session.getKey()));
          out.writeInt(encoded.length);
          out.write(encoded);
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
          int length = in.readInt();
          if (length <= 0 || length > in.available()) {
            throw new IOException("Invalid MaxCompute staged manifest length " + length);
          }
          var entry = serializer.deserialize(version, in.readNBytes(length));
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
