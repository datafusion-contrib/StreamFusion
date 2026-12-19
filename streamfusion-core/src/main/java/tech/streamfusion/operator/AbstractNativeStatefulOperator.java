package tech.streamfusion.operator;

import static org.apache.flink.util.Preconditions.checkState;

import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.LongBinaryOperator;
import java.util.function.LongUnaryOperator;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.CDataDictionaryProvider;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.table.types.logical.RowType;
import tech.streamfusion.Native;
import tech.streamfusion.arrow.ArrowConversion;
import tech.streamfusion.arrow.MapListRepresentation;
import tech.streamfusion.compat.FlinkCanonicalStreamOperator;
import tech.streamfusion.compat.RuntimeCompat;
import tech.streamfusion.state.CanonicalKeyedStateBackend;
import tech.streamfusion.state.CanonicalNativeState;
import tech.streamfusion.state.CanonicalProjection;
import tech.streamfusion.state.RocksDBNativeKeyedStateBackend;
import tech.streamfusion.state.RocksDBNativeState;
import tech.streamfusion.state.RocksDBNativeStateSupport;
import tech.streamfusion.state.StockCanonicalSnapshot;
import tech.streamfusion.state.StockStateContract;

/**
 * Lifecycle shared by every native operator whose hot state lives in Rust: the handle, its task
 * off-heap reservation, and the two ways that state can be checkpointed.
 *
 * <p>State travels one of two routes, decided once at {@link #initializeState}. On the native
 * RocksDB backend it checkpoints incrementally through the keyed state backend. Otherwise state
 * stays a Rust hot map and travels as reserved Flink managed keyed state, one versioned payload per
 * non-empty key group, which lets Flink's own protocol redistribute it on rescale. Legacy raw keyed
 * state remains readable.
 *
 * <p>Subclasses supply only the native calls that differ — create, restore, snapshot, close, and
 * the state-size probe — plus optional direct-RocksDB and processing-time-timer hooks. Everything
 * else (budget reservation, restore/snapshot plumbing, handle release) is identical across
 * operators and lives here.
 */
public abstract class AbstractNativeStatefulOperator<OUT>
    extends FlinkCanonicalStreamOperator<OUT> {
  private static final long serialVersionUID = -4752774063963392934L;

  private final String stateLabel;
  private transient CanonicalNativeState.HeapSnapshots heapSnapshots;
  private final int[] keyTimestampPrecisions;
  private final int maxParallelism;

  protected transient BufferAllocator allocator;
  protected transient CDataDictionaryProvider dictionaries;
  protected transient long handle;

  private transient boolean rocksdbState;
  private transient boolean directRocksDBState;
  private transient RocksDBNativeStateSupport rocksdbSupport;
  private transient long rocksdbSnapshotStoreHandle;
  private transient NativeMemoryBudget memoryBudget;
  private transient long restoredProcessingTimeTimerDeadline;
  private StockStateContract stockStateContract;
  private transient CanonicalProjection canonicalProjection;
  private transient CanonicalKeyedStateBackend<?> canonicalBackend;
  private transient NativeResources resources;
  private transient boolean closed;

  public void setStockStateContract(StockStateContract contract) {
    stockStateContract = contract;
  }

  @Override
  public <K> org.apache.flink.runtime.state.KeyedStateBackend<K> getKeyedStateBackend() {
    var backend = super.<K>getKeyedStateBackend();
    return backend instanceof CanonicalKeyedStateBackend
        ? ((CanonicalKeyedStateBackend<K>) backend).delegate()
        : backend;
  }

  /**
   * @param stateLabel human-readable operator name, used in backend logs and errors
   * @param keyTimestampPrecisions recursive timestamp descriptors for the grouping key's BinaryRow
   *     layout, in field order — the native side needs them to reproduce Flink's key-group hash
   * @param maxParallelism Flink's max parallelism, mapping native key hashes onto raw key groups
   */
  protected AbstractNativeStatefulOperator(
      String stateLabel, int[] keyTimestampPrecisions, int maxParallelism) {
    this.stateLabel = stateLabel;
    this.keyTimestampPrecisions = keyTimestampPrecisions;
    if (maxParallelism <= 0) {
      throw new IllegalArgumentException(
          "native " + stateLabel + " state requires a positive max parallelism");
    }
    this.maxParallelism = maxParallelism;
  }

  // ---------------------------------------------------------------- native handle (subclass API)

  /** Creates a fresh native handle for an operator starting with no state. */
  protected abstract long createHandle();

  /** Rebuilds the native handle from the raw key-group payloads assigned to this subtask. */
  protected abstract long restoreRawHandle(byte[][] snapshots);

  /** Returns every non-empty raw key group from one native checkpoint pass. */
  protected abstract byte[][] snapshotRawPartitions();

  /** Logical partitions used by canonical savepoints; direct stores may override their exporter. */
  protected byte[][] snapshotCanonicalPartitions() {
    return snapshotRawPartitions();
  }

  /**
   * Captures immutable state for asynchronous backend serialization when an operator supports it.
   */
  protected boolean writeAsyncMemorySnapshot(
      CheckpointableKeyedStateBackend<?> backend, long timerDeadline, long checkpointId)
      throws Exception {
    return false;
  }

  protected final boolean captureAsyncMemorySnapshot(
      CheckpointableKeyedStateBackend<?> backend, long timerDeadline, long checkpointId,
      java.util.function.LongSupplier capture) throws Exception {
    if (!runtimeOptions().get(tech.streamfusion.configuration.NativeRuntimeOptions.ASYNC_MEMORY_SNAPSHOTS))
      return false;
    if (heapSnapshots == null)
      heapSnapshots = new CanonicalNativeState.HeapSnapshots(getContainingTask().getCancelables());
    return CanonicalNativeState.captureAndWriteAsyncHeap(
        backend, stateLabel, timerDeadline, stateBytesHandle(), heapSnapshots, checkpointId, capture);
  }

  /** Releases the native handle. */
  protected abstract void closeHandle();

  protected java.util.function.LongConsumer memoryStateCopier() {
    return null;
  }

  protected void configureCapturedHandle(long captured, boolean persistent) {}

  protected void closeCapturedHandle(long captured, boolean persistent) {
    throw new UnsupportedOperationException("native state disposer is not bound");
  }

  /** The native state's tracked footprint in bytes (zero when unaccounted). */
  protected abstract long stateBytesHandle();

  // --------------------------------------------------------------------- direct RocksDB hooks

  protected RocksDBNativeStateSupport resolveRocksDBState(boolean rawStateRestored) {
    return resolveRocksDB(rawStateRestored, () -> true, 0);
  }

  /** True for an operator with a typed RocksDB data plane instead of key-group snapshot blobs. */
  protected boolean usesDirectRocksDBState() {
    return false;
  }

  /**
   * Creates the operator's typed RocksDB handle. {@code restoredPartitions} carries the key-group
   * blobs of a canonical or raw restore (empty on a fresh start or a native RocksDB restore); the
   * create decodes them once and bulk-writes the state into the typed store, so such a restore
   * still runs direct.
   */
  protected long createRocksDBHandle(
      RocksDBNativeStateSupport rocksdb, byte[][] restoredPartitions) {
    throw new UnsupportedOperationException("operator resolved RocksDB state without a create");
  }

  /**
   * The processing-time timer deadline the typed RocksDB store restored from its checkpoint — the
   * direct-store analog of the snapshot store's deadline. A timer-carrying operator with a typed
   * store overrides this with its handle's accessor.
   */
  protected long rocksdbTimerDeadline() {
    return Long.MIN_VALUE;
  }

  protected String[] checkpointRocksDBHandle(String snapshotDirectory) {
    byte[][] partitions = snapshotRawPartitions();
    long deadline =
        carriesProcessingTimeTimer() ? processingTimeTimerDeadlineForSnapshot() : Long.MIN_VALUE;
    return Native.checkpointRocksDBSnapshotStore(
        rocksdbSnapshotStoreHandle, partitions, deadline, snapshotDirectory);
  }

  protected final RocksDBNativeStateSupport resolveRocksDB(
      boolean rawStateRestored, BooleanSupplier operatorSupported, long stateTtlMillis) {
    return RocksDBNativeStateSupport.resolve(
        getKeyedStateBackend(), stateLabel, rawStateRestored, operatorSupported, stateTtlMillis);
  }

  // -------------------------------------------------------------------- processing-time recovery

  /**
   * Whether raw payloads carry a processing-time cleanup deadline. An operator that arms
   * processing-time timers must copy its deadline into every key group so Flink can redistribute
   * and re-arm it after recovery; a purely watermark-driven one writes the payloads bare.
   */
  protected boolean carriesProcessingTimeTimer() {
    return false;
  }

  /** The latest cleanup deadline to copy into every raw key group at checkpoint time. */
  protected long processingTimeTimerDeadlineForSnapshot() {
    return Long.MIN_VALUE;
  }

  /** The latest native processing-time cleanup deadline restored from the previous checkpoint. */
  protected final long restoredProcessingTimeTimerDeadline() {
    return restoredProcessingTimeTimerDeadline;
  }

  // -------------------------------------------------------------------------------- extra points

  /** Runs before the native handle is created, for state a subclass's create call depends on. */
  protected void beforeHandleCreation() throws Exception {}

  /** Runs before raw partitions are written, for input a subclass still holds unflushed. */
  protected void beforeSnapshotState() {}

  // ------------------------------------------------------------------------------------ lifecycle

  @Override
  protected final boolean isUsingCustomRawKeyedState() {
    return true;
  }

  @Override
  public void initializeState(StateInitializationContext context) throws Exception {
    resources = new NativeResources();
    closed = false;
    var backend = super.getKeyedStateBackend();
    canonicalBackend =
        backend instanceof CanonicalKeyedStateBackend
            ? (CanonicalKeyedStateBackend<?>) backend
            : null;
    canonicalProjection =
        backend instanceof CanonicalKeyedStateBackend
            ? ((CanonicalKeyedStateBackend<?>) backend).projection()
            : null;
    resources.own(canonicalProjection);
    if (usesBackendCanonicalSnapshot() && stockStateContract != null) {
      if (!(backend instanceof CanonicalKeyedStateBackend))
        throw new IllegalStateException("stock canonical snapshot backend was not installed");
      ((CanonicalKeyedStateBackend<?>) backend)
          .configureSnapshots(this::prepareStockCanonicalSnapshot, this::snapshotNativeState);
    }
    if (stockStateContract != null) {
      tech.streamfusion.state.CanonicalStateBackend.configureOperatorSnapshots(
          getOperatorStateBackend(),
          getContainingTask().getCancelables(),
          () ->
              rocksdbSupport != null
                  ? rocksdbSupport.retainCanonicalReader()
                  : canonicalBackend.retainCanonicalReader());
    }
    super.initializeState(context);
    if (stockStateContract != null) {
      stockStateContract.initializeOperatorState(
          context.getOperatorStateStore(), context.isRestored());
      if (context.isRestored()) restoreCanonicalWatermark(stockStateContract.restoredWatermark());
    }
    if (getKeyedStateBackend() != null) {
      int deployedMaxParallelism = RuntimeCompat.maxParallelism(getRuntimeContext());
      checkState(
          maxParallelism == deployedMaxParallelism,
          "Native %s state max parallelism changed after planning: expected %s key groups, deployed"
              + " %s",
          stateLabel,
          maxParallelism,
          deployedMaxParallelism);
    }
    List<byte[]> snapshots;
    if (carriesProcessingTimeTimer()) {
      RawKeyedState.TimedRestore restored = RawKeyedState.restoreWithTimer(context);
      snapshots = restored.snapshots();
      restoredProcessingTimeTimerDeadline = restored.deadline();
    } else {
      snapshots = RawKeyedState.restore(context);
      restoredProcessingTimeTimerDeadline = Long.MIN_VALUE;
    }
    if (!isStatelessAtBarrier()
        && getKeyedStateBackend() instanceof CheckpointableKeyedStateBackend) {
      CanonicalNativeState.Restore canonical;
      if (getKeyedStateBackend() instanceof RocksDBNativeKeyedStateBackend) {
        RocksDBNativeKeyedStateBackend.CanonicalRestore restored =
            ((RocksDBNativeKeyedStateBackend<?>) getKeyedStateBackend())
                .restoreCanonicalState(stateLabel);
        canonical = new CanonicalNativeState.Restore(restored.partitions, restored.timerDeadline);
      } else {
        canonical =
            CanonicalNativeState.readAndClear(
                (CheckpointableKeyedStateBackend<?>) getKeyedStateBackend(), stateLabel);
      }
      if (!canonical.partitions.isEmpty()) {
        if (!snapshots.isEmpty()) {
          throw new IllegalStateException("restore contains both raw and canonical native state");
        }
        snapshots.addAll(canonical.partitions);
        restoredProcessingTimeTimerDeadline = canonical.timerDeadline;
      }
    }
    memoryBudget = resources.own(NativeMemoryBudget.registerFor(this));
    memoryBudget.registerStateMetric(getMetricGroup());
    beforeHandleCreation();
    RocksDBNativeStateSupport rocksdb = resolveRocksDBState(!snapshots.isEmpty());
    rocksdbState = rocksdb != null;
    if (rocksdbState) {
      rocksdbSupport = resources.own(rocksdb);
      directRocksDBState = usesDirectRocksDBState();
      if (directRocksDBState) {
        ownHandle(createRocksDBHandle(rocksdb, snapshots.toArray(new byte[0][])));
        if (carriesProcessingTimeTimer()) {
          restoredProcessingTimeTimerDeadline = rocksdbTimerDeadline();
        }
      } else {
        rocksdbSnapshotStoreHandle =
            Native.createRocksDBSnapshotStore(
                rocksdb.tableDirectory(),
                maxParallelism(),
                rocksdb.optionsJson(),
                rocksdb.sharedResourcesHandle(),
                rocksdb.sourceDirectories(),
                rocksdb.sourceSnapshotTokens(),
                rocksdb.keyGroupStart(),
                rocksdb.keyGroupEnd(),
                rocksdb.aligned());
        resources.own(
            () -> {
              long closing = rocksdbSnapshotStoreHandle;
              rocksdbSnapshotStoreHandle = 0;
              if (closing != 0) Native.closeRocksDBSnapshotStore(closing);
            });
        byte[][] restored =
            Native.restoreRocksDBSnapshotStorePartitions(rocksdbSnapshotStoreHandle);
        if (carriesProcessingTimeTimer()) {
          restoredProcessingTimeTimerDeadline =
              Native.rocksdbSnapshotStoreTimerDeadline(rocksdbSnapshotStoreHandle);
        }
        if (restored.length == 0 && !snapshots.isEmpty()) {
          restored = snapshots.toArray(new byte[0][]);
        }
        ownHandle(restored.length == 0 ? createHandle() : restoreRawHandle(restored));
      }
      rocksdb.register(
          new RocksDBNativeState() {
            @Override
            public String[] checkpoint(String snapshotDirectory) {
              return checkpointRocksDBHandle(snapshotDirectory);
            }

            @Override
            public byte[][] canonicalPartitions() {
              return snapshotCanonicalPartitions();
            }

            @Override
            public String canonicalOperatorId() {
              return stateLabel;
            }

            @Override
            public long canonicalTimerDeadline() {
              return carriesProcessingTimeTimer()
                  ? processingTimeTimerDeadlineForSnapshot()
                  : Long.MIN_VALUE;
            }
          });
      initializeStockState();
      return;
    }
    ownHandle(
        snapshots.isEmpty() ? createHandle() : restoreRawHandle(snapshots.toArray(new byte[0][])));
    initializeStockState();
  }

  private void ownHandle(long acquired) throws Exception {
    handle = acquired;
    resources.own(
        () -> {
          if (handle == 0) return;
          try {
            closeHandle();
          } finally {
            handle = 0;
          }
        });
  }

  protected final <T extends AutoCloseable> T ownResource(T resource) throws Exception {
    return resources.own(resource);
  }

  private void initializeStockState() throws Exception {
    configureStateHandle();
    if (stockStateContract != null)
      stockStateContract.configureNativeState(handle, directRocksDBState());
    if (canonicalProjection != null && canonicalProjection.isRestored()) {
      if (stockStateContract == null) {
        throw new IllegalStateException(
            "stock savepoint has no native state contract for " + stateLabel);
      }
      stockStateContract.importState(canonicalProjection.backend(), handle, directRocksDBState());
      publishStateBytes();
    }
    String storage = rocksdbState ? directRocksDBState ? "rocksdb" : "rocksdb-snapshot" : "memory";
    getMetricGroup().gauge("nativeStateStorage", () -> storage);
  }

  private org.apache.flink.runtime.state.SavepointResources<?> prepareStockCanonicalSnapshot()
      throws Exception {
    if (!directRocksDBState()) {
      var copier = memoryStateCopier();
      if (copier == null)
        throw new IllegalStateException("No asynchronous memory capture for " + stateLabel);
      return captureFrozenState(false, copier);
    }
    var direct =
        stockStateContract.snapshot(
            new tech.streamfusion.state.StockSnapshotContext(
                stockStateContract.keySerializer(),
                maxParallelism,
                ((CheckpointableKeyedStateBackend<?>) getKeyedStateBackend()).getKeyGroupRange(),
                rocksdbSupport::retainCanonicalReader),
            handle,
            true);
    return direct == null ? captureFrozenState(true, null) : direct;
  }

  private org.apache.flink.runtime.state.SavepointResources<?> captureFrozenState(
      boolean persistent, java.util.function.LongConsumer copy) throws Exception {
    var retained =
        rocksdbSupport != null
            ? rocksdbSupport.retainCanonicalReader()
            : canonicalBackend.retainCanonicalReader();
    long captured = 0, pinned = 0;
    RocksDBNativeStateSupport readerSupport = null;
    try {
      var contract =
          org.apache.flink.util.InstantiationUtil.clone(
              stockStateContract, getUserCodeClassloader());
      contract.initializeOperatorState(getOperatorStateBackend(), true);
      tech.streamfusion.state.StockDeferredSnapshot.NativeReader reader;
      if (persistent) {
        checkpointRocksDBHandle("");
        pinned = Native.pinCanonicalDatabases(rocksdbSupport.tableDirectory(), memoryBudgetBytes());
        readerSupport = rocksdbSupport.canonicalReader();
        final var support = readerSupport;
        reader =
            tech.streamfusion.state.StockDeferredSnapshot.NativeReader.deferred(
                () -> {
                  long value = createRocksDBHandle(support, new byte[0][]);
                  if (value == 0)
                    throw new IllegalStateException(
                        "canonical native constructor returned no handle");
                  try {
                    configureCapturedHandle(value, true);
                    contract.configureNativeState(value, true);
                    return value;
                  } catch (Exception | Error failure) {
                    try {
                      closeCapturedHandle(value, true);
                    } catch (Throwable cleanup) {
                      failure.addSuppressed(cleanup);
                    }
                    throw failure;
                  }
                },
                value -> closeCapturedHandle(value, true));
      } else {
        pinned = Native.createCanonicalMemoryContext(memoryBudgetBytes());
        captured = createHandle();
        if (captured == 0)
          throw new IllegalStateException("canonical native constructor returned no handle");
        configureCapturedHandle(captured, false);
        contract.configureNativeState(captured, false);
        copy.accept(captured);
        reader =
            tech.streamfusion.state.StockDeferredSnapshot.NativeReader.captured(
                captured, value -> closeCapturedHandle(value, false));
      }
      final long ownedPin = pinned;
      final var ownedSupport = readerSupport;
      var resources =
          new tech.streamfusion.state.StockDeferredSnapshot(
              contract.keySerializer(),
              ((CheckpointableKeyedStateBackend<?>) getKeyedStateBackend()).getKeyGroupRange(),
              contract,
              reader,
              ownedPin,
              persistent,
              canonicalProjection::fresh,
              () -> {
                try {
                  Native.closeCanonicalDatabases(ownedPin);
                } finally {
                  try {
                    if (ownedSupport != null) ownedSupport.close();
                  } finally {
                    retained.close();
                  }
                }
              });
      return new org.apache.flink.runtime.state.SavepointResources<>(
          resources, org.apache.flink.runtime.state.SnapshotExecutionType.ASYNCHRONOUS);
    } catch (Exception | Error failure) {
      try {
        if (captured != 0) closeCapturedHandle(captured, persistent);
      } catch (Throwable cleanup) {
        failure.addSuppressed(cleanup);
      }
      try {
        if (pinned != 0) Native.closeCanonicalDatabases(pinned);
      } catch (Throwable cleanup) {
        failure.addSuppressed(cleanup);
      }
      try {
        if (readerSupport != null) readerSupport.close();
      } catch (Throwable cleanup) {
        failure.addSuppressed(cleanup);
      }
      try {
        retained.close();
      } catch (Throwable cleanup) {
        failure.addSuppressed(cleanup);
      }
      throw failure;
    }
  }

  /** Binds runtime modes before restored logical state is transferred into the native handle. */
  protected void configureStateHandle() {}

  protected boolean isStatelessAtBarrier() {
    return false;
  }

  protected long canonicalWatermark() {
    return Long.MIN_VALUE;
  }

  protected void restoreCanonicalWatermark(long watermark) {}

  protected final boolean hasStockStateContract() {
    return stockStateContract != null;
  }

  @Override
  public void open() throws Exception {
    super.open();
    allocator = NativeAllocator.SHARED;
    dictionaries = NativeAllocator.DICTIONARIES;
  }

  @Override
  protected org.apache.flink.streaming.api.operators.OperatorSnapshotFutures snapshotCanonicalState(
      long checkpointId,
      long timestamp,
      org.apache.flink.runtime.checkpoint.CheckpointOptions options,
      org.apache.flink.runtime.state.CheckpointStreamFactory streamFactory)
      throws Exception {
    if (stockStateContract == null
        || !options.getCheckpointType().isSavepoint()
        || ((org.apache.flink.runtime.checkpoint.SavepointType) options.getCheckpointType())
                .getFormatType()
            != org.apache.flink.core.execution.SavepointFormatType.CANONICAL) {
      return null;
    }
    if (canonicalProjection == null) {
      throw new IllegalStateException("stock canonical snapshot backend was not installed");
    }
    beforeSnapshotState();
    stockStateContract.snapshotOperatorState(canonicalWatermark());
    return StockCanonicalSnapshot.capture(
        this::prepareStockCanonicalSnapshot,
        getOperatorStateBackend(),
        checkpointId,
        timestamp,
        streamFactory,
        options,
        getContainingTask().getCancelables());
  }

  @Override
  public void snapshotState(StateSnapshotContext context) throws Exception {
    super.snapshotState(context);
    beforeSnapshotState();
    if (stockStateContract != null) stockStateContract.snapshotOperatorState(canonicalWatermark());
    if (usesBackendCanonicalSnapshot() && stockStateContract != null) return;
    snapshotNativeState(context.getCheckpointId());
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) throws Exception {
    try {
      super.notifyCheckpointComplete(checkpointId);
    } finally {
      if (heapSnapshots != null) heapSnapshots.complete(checkpointId);
    }
  }

  @Override
  public void notifyCheckpointAborted(long checkpointId) throws Exception {
    try {
      super.notifyCheckpointAborted(checkpointId);
    } finally {
      if (heapSnapshots != null) heapSnapshots.abort(checkpointId);
    }
  }

  private void snapshotNativeState(long checkpointId) throws Exception {
    if (isStatelessAtBarrier()) return;
    // Native RocksDB state checkpoints through the keyed backend. Standalone memory state uses the
    // same managed canonical representation that RocksDB materializes for a canonical savepoint.
    if (rocksdbState) {
      return;
    }
    CheckpointableKeyedStateBackend<?> backend =
        (CheckpointableKeyedStateBackend<?>) getKeyedStateBackend();
    long timerDeadline =
        carriesProcessingTimeTimer() ? processingTimeTimerDeadlineForSnapshot() : Long.MIN_VALUE;
    if (!writeAsyncMemorySnapshot(backend, timerDeadline, checkpointId)) {
      CanonicalNativeState.write(backend, snapshotCanonicalPartitions(), stateLabel, timerDeadline);
    }
  }

  @Override
  public void close() throws Exception {
    if (closed) return;
    closed = true;
    NativeResources.closeAll(
        () -> {
          if (canonicalBackend != null) canonicalBackend.closeCanonicalReaders();
        },
        () -> {
          if (rocksdbSupport != null) rocksdbSupport.closeCanonicalReaders();
        },
        resources,
        super::close);
  }

  // ---------------------------------------------------------------------------------- accessors

  protected final boolean rocksdbState() {
    return rocksdbState;
  }

  /** Whether this operator uses its typed RocksDB handle rather than the generic snapshot store. */
  protected final boolean directRocksDBState() {
    return directRocksDBState;
  }

  /** Encoded owner of this operator's reservation in the TaskManager-wide off-heap pool. */
  protected final long memoryBudgetBytes() {
    return memoryBudget == null ? NativeMemoryBudget.UNACCOUNTED : memoryBudget.nativeHandle();
  }

  /** The Flink max parallelism used to map native BinaryRow hashes to raw state key groups. */
  protected final int maxParallelism() {
    return maxParallelism;
  }

  /** Recursive logical timestamp descriptors for the grouping key's BinaryRow layout. */
  protected final int[] keyTimestampPrecisions() {
    return keyTimestampPrecisions;
  }

  /**
   * Samples the native state size and publishes it to the operator's gauges; call after batches and
   * flushes on the task thread (the handle is not thread-safe). No-op without a budget — the native
   * side only tracks its footprint when accounted.
   */
  protected final void publishStateBytes() {
    if (memoryBudget != null && handle != 0) {
      memoryBudget.publishStateBytes(stateBytesHandle());
    }
  }

  /** Publishes a state size included in the native operation's result. */
  protected final void publishStateBytes(long bytes) {
    if (memoryBudget != null) memoryBudget.publishStateBytes(bytes);
  }

  // ------------------------------------------------------------------------------ schema exports

  /**
   * Exports a row type as an FFI Arrow schema for the duration of one native call; the native side
   * consumes the schema contents, the wrapper struct is released here.
   */
  protected final long withRowSchema(RowType rowType, LongUnaryOperator call) {
    return withRowSchema(rowType, false, call);
  }

  protected final long withMapListSchema(RowType rowType, LongUnaryOperator call) {
    return withRowSchema(rowType, true, call);
  }

  private long withRowSchema(RowType rowType, boolean mapList, LongUnaryOperator call) {
    return withRowSchema(rowSchema(rowType, mapList), call);
  }

  protected static long withRowSchema(
      org.apache.arrow.vector.types.pojo.Schema inputSchema, LongUnaryOperator call) {
    try (ArrowSchema schema = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
      Data.exportSchema(NativeAllocator.SHARED, inputSchema, NativeAllocator.DICTIONARIES, schema);
      return call.applyAsLong(schema.memoryAddress());
    }
  }

  /** Two-input variant of {@link #withRowSchema}, for the joins' left and right row types. */
  protected final long withRowSchemas(
      RowType leftType, RowType rightType, LongBinaryOperator call) {
    return withRowSchemas(leftType, rightType, false, call);
  }

  protected final long withMapListSchemas(
      RowType leftType, RowType rightType, LongBinaryOperator call) {
    return withRowSchemas(leftType, rightType, true, call);
  }

  protected static long withRetainedRowSchemas(
      RowType leftType,
      RowType rightType,
      int[] leftByteColumns,
      int[] rightByteColumns,
      LongBinaryOperator call) {
    try (ArrowSchema left = ArrowSchema.allocateNew(NativeAllocator.SHARED);
        ArrowSchema right = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
      Data.exportSchema(
          NativeAllocator.SHARED,
          tech.streamfusion.arrow.ByteStringTransport.inputSchema(
              MapListRepresentation.forIpc(
                  tech.streamfusion.arrow.NestedRepresentation.withBinaryRows(
                      ArrowConversion.toArrowSchema(leftType))),
              leftByteColumns),
          NativeAllocator.DICTIONARIES,
          left);
      Data.exportSchema(
          NativeAllocator.SHARED,
          tech.streamfusion.arrow.ByteStringTransport.inputSchema(
              MapListRepresentation.forIpc(
                  tech.streamfusion.arrow.NestedRepresentation.withBinaryRows(
                      ArrowConversion.toArrowSchema(rightType))),
              rightByteColumns),
          NativeAllocator.DICTIONARIES,
          right);
      return call.applyAsLong(left.memoryAddress(), right.memoryAddress());
    }
  }

  private long withRowSchemas(
      RowType leftType, RowType rightType, boolean mapList, LongBinaryOperator call) {
    try (ArrowSchema left = ArrowSchema.allocateNew(NativeAllocator.SHARED);
        ArrowSchema right = ArrowSchema.allocateNew(NativeAllocator.SHARED)) {
      Data.exportSchema(
          NativeAllocator.SHARED, rowSchema(leftType, mapList), NativeAllocator.DICTIONARIES, left);
      Data.exportSchema(
          NativeAllocator.SHARED,
          rowSchema(rightType, mapList),
          NativeAllocator.DICTIONARIES,
          right);
      return call.applyAsLong(left.memoryAddress(), right.memoryAddress());
    }
  }

  private org.apache.arrow.vector.types.pojo.Schema rowSchema(RowType rowType, boolean mapList) {
    var schema = runtimeOptions().arrowSchema(rowType);
    return mapList ? MapListRepresentation.forIpc(schema) : schema;
  }
}
