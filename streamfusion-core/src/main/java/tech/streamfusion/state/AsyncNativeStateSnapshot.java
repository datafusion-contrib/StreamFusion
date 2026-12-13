package tech.streamfusion.state;

import tech.streamfusion.Native;
import tech.streamfusion.operator.TaskOffHeapMemory;
import java.lang.ref.Cleaner;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Immutable keyed-state value whose native bytes are materialized by Flink's asynchronous heap
 * checkpoint serializer. A restored value already owns its byte array; a live value retains a
 * native heap snapshot until every heap snapshot referencing it has been released.
 */
final class AsyncNativeStateSnapshot {

  private final SnapshotToken token;
  private final int keyGroup;
  private final byte[] restoredBytes;

  private AsyncNativeStateSnapshot(SnapshotToken token, int keyGroup, byte[] restoredBytes) {
    this.token = token;
    this.keyGroup = keyGroup;
    this.restoredBytes = restoredBytes;
  }

  static SnapshotToken capture(java.util.function.LongSupplier view, TaskOffHeapMemory.Reservation reservation) {
    long handle = view.getAsLong();
    return handle == 0 ? null : new SnapshotToken(handle, reservation);
  }

  static AsyncNativeStateSnapshot restored(byte[] bytes) {
    return new AsyncNativeStateSnapshot(null, -1, bytes);
  }

  byte[] materialize() {
    return restoredBytes != null ? restoredBytes : token.encode(keyGroup);
  }

  static final class SnapshotToken implements java.io.Closeable {
    private static final Cleaner CLEANER = Cleaner.create();

    private final NativeHandle nativeHandle;
    private final Cleaner.Cleanable cleanable;
    private final int[] keyGroups;
    private int remainingPartitions;
    private Runnable releaseTracking;
    private boolean closed;

    private SnapshotToken(long handle, TaskOffHeapMemory.Reservation reservation) {
      nativeHandle = new NativeHandle(handle, reservation);
      cleanable = CLEANER.register(this, nativeHandle);
      try {
        keyGroups = Native.heapSnapshotKeyGroups(handle);
      } catch (Throwable failure) {
        close();
        throw failure;
      }
      remainingPartitions = keyGroups.length;
    }

    int[] keyGroups() {
      return keyGroups;
    }

    AsyncNativeStateSnapshot partition(int keyGroup) {
      return new AsyncNativeStateSnapshot(this, keyGroup, null);
    }

    synchronized byte[] encode(int keyGroup) {
      try {
        return Native.encodeHeapSnapshotPartition(nativeHandle.requireOpen(), keyGroup);
      } finally {
        if (--remainingPartitions == 0) {
          close();
        }
      }
    }

    void onClose(Runnable releaseTracking) {
      this.releaseTracking = releaseTracking;
    }

    @Override
    public synchronized void close() {
      if (closed) return;
      closed = true;
      try {
        cleanable.clean();
      } finally {
        if (releaseTracking != null) releaseTracking.run();
      }
    }
  }

  private static final class NativeHandle implements Runnable {
    private final AtomicLong handle;
    private final TaskOffHeapMemory.Reservation reservation;

    private NativeHandle(long handle, TaskOffHeapMemory.Reservation reservation) {
      this.handle = new AtomicLong(handle);
      this.reservation = reservation;
    }

    long requireOpen() {
      long current = handle.get();
      if (current == 0) {
        throw new IllegalStateException("native heap snapshot is already closed");
      }
      return current;
    }

    @Override
    public void run() {
      long current = handle.getAndSet(0);
      if (current != 0) {
        try {
          Native.closeHeapSnapshot(current);
        } finally {
          reservation.close();
        }
      }
    }
  }
}
