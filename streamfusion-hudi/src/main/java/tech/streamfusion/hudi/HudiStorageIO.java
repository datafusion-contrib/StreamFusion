package tech.streamfusion.hudi;

import java.io.EOFException;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.file.FileAlreadyExistsException;
import java.util.LinkedHashMap;
import org.apache.hudi.io.SeekableDataInputStream;
import org.apache.hudi.storage.HoodieStorage;
import org.apache.hudi.storage.StoragePath;
import org.apache.hudi.storage.StoragePathInfo;
import tech.streamfusion.operator.TaskOffHeapMemory;

/** Resolves file-group paths through the authenticated Java filesystem already used by Hudi. */
final class HudiStorageIO implements AutoCloseable {
  private static final int CACHE_SIZE = 8;
  private final HoodieStorage storage;
  private final StoragePath table;
  private final LinkedHashMap<String, File> files = new LinkedHashMap<>(16, 0.75f, true);
  private final byte[] chunk = new byte[64 * 1024];
  private final TaskOffHeapMemory.Reservation memory;

  HudiStorageIO(HoodieStorage storage, StoragePath table) {
    this(storage, table, true);
  }

  HudiStorageIO(HoodieStorage storage, StoragePath table, boolean task) {
    this.storage = storage;
    this.table = table;
    memory =
        task ? TaskOffHeapMemory.reserve("hudi-storage", table.toString(), chunk.length) : null;
  }

  public synchronized long[] metadata(String key) throws IOException {
    var info = file(key).info;
    return new long[] {info.getLength(), info.getModificationTime()};
  }

  /** JNI borrows the destination for this call and never shares the seekable stream. */
  public synchronized void readFully(String key, long position, ByteBuffer target)
      throws IOException {
    var file = file(key);
    if (file.input == null) file.input = storage.openSeekable(file.info.getPath(), true);
    if (file.input.getPos() != position) file.input.seek(position);
    while (target.hasRemaining()) {
      int count = file.input.read(chunk, 0, Math.min(chunk.length, target.remaining()));
      if (count < 0) throw new EOFException("Truncated Hudi input at " + file.info.getPath());
      if (count == 0) throw new IOException("Hudi storage read made no progress");
      target.put(chunk, 0, count);
    }
  }

  private File file(String key) throws IOException {
    var existing = files.get(key);
    if (existing != null) return existing;
    var path = path(key);
    if (files.size() == CACHE_SIZE) {
      var oldest = files.entrySet().iterator().next();
      files.remove(oldest.getKey()).close();
    }
    var file = new File(storage.getPathInfo(path));
    files.put(key, file);
    return file;
  }

  /** JNI supplies encoded bytes. Flink/Hadoop owns the authenticated output stream. */
  public synchronized void put(String key, ByteBuffer[] buffers, boolean overwrite)
      throws IOException {
    var path = path(key);
    invalidate(key);
    final java.io.OutputStream output;
    try {
      output = storage.create(path, overwrite);
    } catch (IOException failure) {
      if (!overwrite && storage.exists(path)) {
        var exists = new FileAlreadyExistsException(path.toString());
        exists.initCause(failure);
        throw exists;
      }
      throw failure;
    }
    try (output) {
      for (var buffer : buffers) {
        while (buffer.hasRemaining()) {
          int count = Math.min(chunk.length, buffer.remaining());
          buffer.get(chunk, 0, count);
          output.write(chunk, 0, count);
        }
      }
    }
  }

  public synchronized void delete(String key) throws IOException {
    invalidate(key);
    storage.deleteFile(path(key));
  }

  private void invalidate(String key) throws IOException {
    var file = files.remove(key);
    if (file != null) file.close();
  }

  private StoragePath path(String key) throws IOException {
    var uri = table.toUri();
    final StoragePath path;
    try {
      path = new StoragePath(new URI(uri.getScheme(), uri.getAuthority(), "/" + key, null, null));
      HudiRs.relative(table.toString(), path.toString());
    } catch (IllegalArgumentException | URISyntaxException failure) {
      throw new IOException("Invalid Hudi object path " + key, failure);
    }
    return path;
  }

  @Override
  public synchronized void close() throws IOException {
    try {
      org.apache.flink.util.IOUtils.closeAll(files.values());
    } catch (Exception failure) {
      if (failure instanceof IOException) throw (IOException) failure;
      throw new IOException("Cannot close Hudi input streams", failure);
    } finally {
      files.clear();
      if (memory != null) memory.close();
    }
  }

  private static final class File implements AutoCloseable {
    private final StoragePathInfo info;
    private SeekableDataInputStream input;

    private File(StoragePathInfo info) {
      this.info = info;
    }

    @Override
    public void close() throws IOException {
      if (input != null) input.close();
    }
  }
}
