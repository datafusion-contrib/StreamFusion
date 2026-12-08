package tech.streamfusion.maxcompute;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.odps.table.OdpsOptions;
import tech.streamfusion.operator.NativeAllocator;

/** A task-local Arrow IPC stream. Every batch is staged before its checkpoint can acknowledge. */
final class MaxComputeUpsertSpill implements AutoCloseable {
  private final Path directory;
  private final int bufferBytes;
  private final long rollBytes;
  private final boolean flushAlways;
  private final Counter batches;
  private Path path;
  private WriteChannel channel;
  private Schema schema;

  MaxComputeUpsertSpill(Configuration options, Counter batches) {
    directory = Path.of(options.get(OdpsOptions.SINK_FILE_TMP_DIRS));
    long pageBytes = options.get(OdpsOptions.SINK_FILE_MEMORY_SEGMENT_SIZE).getBytes();
    long maxMemory = options.get(OdpsOptions.SINK_FILE_CACHE_MEMORY).getBytes();
    bufferBytes = Math.toIntExact(Math.min(pageBytes, maxMemory));
    rollBytes = options.get(OdpsOptions.SINK_FILE_ROLLING_MAX_SIZE).getBytes();
    flushAlways = options.get(OdpsOptions.SINK_FILE_FLUSH_ALWAYS);
    this.batches = batches;
  }

  @FunctionalInterface
  interface Output {
    void write(VectorSchemaRoot owned) throws IOException;
  }

  void append(VectorSchemaRoot owned, Output upload) throws IOException {
    try (owned) {
      if (owned.getRowCount() == 0) return;
      var layout = owned.getSchema();
      if (channel != null && !schema.equals(layout)) drain(upload);
      if (channel == null) open(layout);
      try (var batch = new VectorUnloader(owned).getRecordBatch()) {
        MessageSerializer.serialize(channel, batch);
      }
      batches.inc();
      if (channel.getCurrentPosition() < rollBytes) return;
    }
    drain(upload);
  }

  private void open(Schema layout) throws IOException {
    path = Files.createTempFile(Files.createDirectories(directory), "maxcompute-upsert-", ".arrow");
    channel = new WriteChannel(flushAlways
        ? FileChannel.open(path, StandardOpenOption.WRITE)
        : Channels.newChannel(new BufferedOutputStream(Files.newOutputStream(path), bufferBytes)));
    MessageSerializer.serialize(channel, layout);
    schema = layout;
  }

  void drain(Output upload) throws IOException {
    if (channel == null) return;
    try {
      ArrowStreamWriter.writeEndOfStream(channel, IpcOption.DEFAULT);
      closeChannel();
      try (var input = FileChannel.open(path, StandardOpenOption.READ);
          var reader = new ArrowStreamReader(input, NativeAllocator.SHARED)) {
        var root = reader.getVectorSchemaRoot();
        while (reader.loadNextBatch()) upload.write(transfer(root));
      }
    } catch (IOException | RuntimeException | Error failure) {
      try {
        close();
      } catch (IOException cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
    close();
  }

  private static VectorSchemaRoot transfer(VectorSchemaRoot root) {
    // Transfer the loaded buffers out of the reusable reader vectors before grouping or uploading.
    var vectors = new ArrayList<FieldVector>(root.getFieldVectors().size());
    try {
      for (var vector : root.getFieldVectors()) {
        var pair = vector.getTransferPair(NativeAllocator.SHARED);
        vectors.add((FieldVector) pair.getTo());
        pair.transfer();
      }
      return new VectorSchemaRoot(root.getSchema(), vectors, root.getRowCount());
    } catch (RuntimeException | Error failure) {
      for (var vector : vectors) {
        try {
          vector.close();
        } catch (RuntimeException | Error cleanup) {
          failure.addSuppressed(cleanup);
        }
      }
      throw failure;
    }
  }

  private void closeChannel() throws IOException {
    var stream = channel;
    channel = null;
    if (stream != null) stream.close();
  }

  @Override
  public void close() throws IOException {
    try {
      closeChannel();
    } catch (IOException failure) {
      try {
        delete();
      } catch (IOException cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
    delete();
  }

  private void delete() throws IOException {
    if (path == null) return;
    Files.deleteIfExists(path);
    path = null;
  }
}
