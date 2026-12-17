package tech.streamfusion.operator;

import java.io.Serializable;
import java.lang.reflect.Array;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.FixedSizeBinaryVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.NullVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.binary.BinaryStringData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.ScalarFunction;
import tech.streamfusion.Native;
import tech.streamfusion.configuration.NativeRuntimeOptions;
import tech.streamfusion.configuration.StreamFusionConfig;
import tech.streamfusion.planner.common.CertifiedOp;
import tech.streamfusion.planner.FlinkExpressionFunction;
import tech.streamfusion.udf.ArrowScalarFunction;

/**
 * The JVM half of native UDF support (the StreamFusion analog of datafusion-comet's {@code
 * CometScalaUDF}/{@code CometUdfBridge}). A Flink {@link ScalarFunction} the native expression
 * engine cannot implement itself is registered here at plan time and invoked from native code per
 * batch: the {@code JvmUdf} native expression node exports its argument columns over the Arrow C
 * Data Interface and upcalls {@link #invokeUdf}, which runs the actual {@code eval} over the whole
 * batch (columnar in and out, one JNI crossing per batch — no per-row boundary) and hands the
 * result column back. Because it runs the same JVM {@code eval} Flink would, the result is
 * byte-identical by construction.
 *
 * <p>The registry is process-global but populated at operator {@code open()}, not at plan time: the
 * planner encodes a {@link Descriptor} per UDF (the {@code Serializable} {@link ScalarFunction} or
 * a builtin's class + method) into the operator's {@link Binding}, and {@code open()} registers it
 * into <em>this</em> JVM's registry, obtaining a task-local id that patches the encoded call. This
 * works on a distributed task manager (a different JVM from the planner) as well as the
 * local/benchmark path, and {@code close()} unregisters, so the registry doesn't leak across a
 * task's lifetime.
 */
public final class NativeUdf {
  private NativeUdf() {}

  /** Functions embedded in generated expressions share the owning Calc's lifecycle. */
  public interface FunctionDependencies {
    List<ScalarFunction> functions();
  }

  /** Runtime clocks belong to the operator attempt, never to the serialized expression plan. */
  public interface ProcessingTimeAware {
    void processingTimeService(
        org.apache.flink.streaming.runtime.tasks.ProcessingTimeService service);
  }

  /** A complete generated Calc returns one row after all of its call sites have run. */
  public interface RowResult {
    org.apache.flink.table.types.logical.RowType rowResultType();

    default org.apache.arrow.vector.types.pojo.Schema arrowResultSchema() {
      return tech.streamfusion.arrow.ArrowConversion.toArrowRowResultSchema(rowResultType());
    }
  }

  public interface InternalArguments {
    org.apache.flink.table.types.logical.LogicalType[] argumentTypes();
  }

  // Native value-type codes for a UDF argument or result column (mirrored by the JVM encoder in
  // RexExpression). Kept independent of the aggregate value codes — this is the UDF marshalling
  // ABI.
  public static final int TYPE_STRING = 0;
  public static final int TYPE_LONG = 1;
  public static final int TYPE_INT = 2;
  public static final int TYPE_DOUBLE = 3;
  public static final int TYPE_BOOLEAN = 4;
  public static final int TYPE_FLOAT = 5;
  public static final int TYPE_SHORT = 6;
  public static final int TYPE_BYTE = 7;
  // Legacy LTZ formatting/extraction arguments marshal TimestampData as epoch-millis Longs.
  public static final int TYPE_TIMESTAMP = 8;
  public static final int TYPE_DATE = 9;
  public static final int TYPE_TIME = 10;
  public static final int TYPE_TIMESTAMP_DATA = 11;
  public static final int TYPE_INTERVAL_MONTHS = 12;
  public static final int TYPE_INTERVAL_MILLIS = 13;
  public static final int TYPE_BINARY = 14;
  public static final int TYPE_ROW = 15;
  // Internal ARRAY/ROW views borrowed only while the imported argument batch remains open.
  public static final int TYPE_INTERNAL = 16;

  // DECIMAL(p, s) argument/result values, marshalled as BigDecimal. The precision and scale ride in
  // the code itself so one int carries the full type: 1000 + p*100 + s. Used by the host-exact
  // number<->string CAST upcall.
  private static final int DECIMAL_BASE = 1000;

  /** The packed value-type code for a {@code DECIMAL(precision, scale)} argument or result. */
  public static int decimalType(int precision, int scale) {
    return DECIMAL_BASE + precision * 100 + scale;
  }

  private static final class Registered {
    final ScalarFunction function;
    final ArrowScalarFunction batchFunction;
    final Method eval;
    final int[] argTypes;
    final int returnType;
    // Per argument, whether the eval method declares Flink's byte-backed string (BinaryStringData):
    // those args are wrapped from the Arrow column's UTF-8 bytes with fromBytes — no UTF-16 decode,
    // no java.lang.String — so byte-level builtins (case folding's ASCII fast path) stay in bytes
    // across the whole upcall. A String parameter keeps the materializing path.
    final boolean[] argAsStringData;
    final int fixedArity;
    final Class<?> varArgComponent;
    final FlinkExpressionFunction generated;
    final Schema rowSchema;
    final tech.streamfusion.configuration.NativeRuntimeOptions options =
        tech.streamfusion.configuration.NativeRuntimeOptions.capture();

    Registered(
        ScalarFunction function, Method eval, int[] argTypes, int returnType, boolean batchEnabled) {
      this.function = function;
      this.batchFunction =
          batchEnabled && function instanceof ArrowScalarFunction ? (ArrowScalarFunction) function : null;
      this.eval = eval;
      this.argTypes = argTypes;
      this.returnType = returnType;
      this.rowSchema =
          returnType == TYPE_ROW && function instanceof RowResult
              ? ((RowResult) function).arrowResultSchema()
              : null;
      Class<?>[] params = eval.getParameterTypes();
      this.generated =
          function instanceof FlinkExpressionFunction
                  && eval.getName().equals("eval")
                  && Arrays.equals(params, new Class<?>[] {Object[].class})
              ? ((FlinkExpressionFunction) function)
              : null;
      this.fixedArity = eval.isVarArgs() ? params.length - 1 : params.length;
      this.varArgComponent = eval.isVarArgs() ? params[params.length - 1].getComponentType() : null;
      this.argAsStringData = new boolean[argTypes.length];
      for (int a = 0; a < argTypes.length; a++) {
        Class<?> parameter = a < fixedArity ? params[a] : varArgComponent;
        argAsStringData[a] = BinaryStringData.class.isAssignableFrom(parameter);
      }
    }
  }

  private static final ConcurrentHashMap<Integer, Registered> REGISTRY = new ConcurrentHashMap<>();
  private static final AtomicInteger NEXT_ID = new AtomicInteger();
  private static final ThreadLocal<Throwable> UPCALL_FAILURE = new ThreadLocal<>();

  /**
   * Restores the exception thrown by Flink's function after the native frame reports its JNI error.
   */
  static RuntimeException propagateUpcallFailure(RuntimeException nativeFailure) {
    Throwable failure = UPCALL_FAILURE.get();
    UPCALL_FAILURE.remove();
    if (failure == null) {
      return nativeFailure;
    }
    if (failure instanceof RuntimeException) {
      return (RuntimeException) failure;
    }
    return new RuntimeException("UDF invocation failed", failure);
  }

  /**
   * Registers a scalar function for native invocation and returns its id (baked into the encoded
   * expression). {@code argTypes}/{@code returnType} are the {@code TYPE_*} codes of the operands
   * and result; {@code eval} is the resolved {@code eval} method for that arity.
   */
  public static int register(ScalarFunction function, Method eval, int[] argTypes, int returnType) {
    return register(function, eval, argTypes, returnType, StreamFusionConfig.get(NativeRuntimeOptions.BATCH_UDFS));
  }

  private static int register(
      ScalarFunction function, Method eval, int[] argTypes, int returnType, boolean batchEnabled) {
    eval.setAccessible(true);
    int id = NEXT_ID.getAndIncrement();
    REGISTRY.put(id, new Registered(function, eval, argTypes, returnType, batchEnabled));
    return id;
  }

  /**
   * Registers a builtin scalar function backed by a {@code static} method (no receiver) for native
   * invocation. Used to route a SQL builtin whose native semantics can't be guaranteed to match the
   * host — e.g. {@code REGEXP_EXTRACT}, whose Rust {@code regex} result may differ from Java's
   * {@code java.util.regex} — through the host's own implementation, keeping it byte-identical
   * while the rest of the expression stays native.
   */
  public static int registerBuiltin(Method staticMethod, int[] argTypes, int returnType) {
    staticMethod.setAccessible(true);
    int id = NEXT_ID.getAndIncrement();
    REGISTRY.put(id, new Registered(null, staticMethod, argTypes, returnType, false));
    return id;
  }

  /** Removes a registration, freeing its id — called when an operator carrying it closes. */
  public static void unregister(int id) {
    Registered registered = REGISTRY.remove(id);
    if (registered != null && registered.function != null) {
      try {
        registered.function.close();
      } catch (Exception e) {
        throw new IllegalStateException("failed to close UDF " + registered.function.getClass(), e);
      }
    }
  }

  /**
   * A serializable description of a UDF to register, carried into the operator so a task manager (a
   * different JVM from the planner) can populate its own registry at {@code open()} — the fix for
   * distributed execution (the plan-time registry only exists in the planner JVM). Holds the Flink
   * {@link ScalarFunction} (which is {@code Serializable}) or, for a builtin, its declaring class;
   * the {@code eval}/static method is re-resolved from the (serializable) name + parameter types on
   * the task, since {@link Method} itself is not serializable.
   */
  public static final class Descriptor implements Serializable {
    private static final long serialVersionUID = 1L;

    private final ScalarFunction function; // null => a builtin static method
    private final Class<?> methodClass; // builtin: the declaring class (null for a user function)
    private final String methodName;
    private final Class<?>[] paramTypes;
    private final int[] argTypes;
    private final int returnType;
    private final boolean utf8Certified;
    private final boolean armMathFallback;
    private final boolean halfPowerFallback;
    private final boolean legacyCalendarCertified;
    private final boolean batchEnabled;

    private Descriptor(
        ScalarFunction function,
        Class<?> methodClass,
        String methodName,
        Class<?>[] paramTypes,
        int[] argTypes,
        int returnType,
        boolean utf8Certified,
        boolean armMathFallback) {
      this(function, methodClass, methodName, paramTypes, argTypes, returnType, utf8Certified,
          armMathFallback, false);
    }

    private Descriptor(
        ScalarFunction function,
        Class<?> methodClass,
        String methodName,
        Class<?>[] paramTypes,
        int[] argTypes,
        int returnType,
        boolean utf8Certified,
        boolean armMathFallback,
        boolean halfPowerFallback) {
      this(function, methodClass, methodName, paramTypes, argTypes, returnType, utf8Certified,
          armMathFallback, halfPowerFallback, false);
    }

    private Descriptor(
        ScalarFunction function, Class<?> methodClass, String methodName, Class<?>[] paramTypes,
        int[] argTypes, int returnType, boolean utf8Certified, boolean armMathFallback,
        boolean halfPowerFallback, boolean legacyCalendarCertified) {
      this.function = function;
      this.methodClass = methodClass;
      this.methodName = methodName;
      this.paramTypes = paramTypes;
      this.argTypes = argTypes;
      this.returnType = returnType;
      this.utf8Certified = utf8Certified;
      this.armMathFallback = armMathFallback;
      this.halfPowerFallback = halfPowerFallback;
      this.legacyCalendarCertified = legacyCalendarCertified;
      this.batchEnabled = function instanceof ArrowScalarFunction
          && StreamFusionConfig.get(NativeRuntimeOptions.BATCH_UDFS);
    }

    /** A user {@link ScalarFunction}, invoked via the given {@code eval} overload. */
    public static Descriptor forFunction(
        ScalarFunction function, Method eval, int[] argTypes, int returnType) {
      return new Descriptor(
          function, null, eval.getName(), eval.getParameterTypes(), argTypes, returnType, false, false);
    }

    /** A certified evaluator whose native shortcut requires a UTF-8 worker default charset. */
    public static Descriptor forUtf8CertifiedFunction(
        ScalarFunction function, Method eval, int[] argTypes, int returnType) {
      return new Descriptor(
          function, null, eval.getName(), eval.getParameterTypes(), argTypes, returnType, true, false);
    }

    /** An evaluator whose shortcut reproduces the worker's default Gregorian calendar. */
    public static Descriptor forLegacyCalendarCertifiedFunction(
        ScalarFunction function, Method eval, int[] argTypes, int returnType) {
      return new Descriptor(function, null, eval.getName(), eval.getParameterTypes(),
          argTypes, returnType, false, false, false, true);
    }

    /** Generated Flink evaluation carried for workers outside the verified ARM math profile. */
    public static Descriptor forArmMathFallback(
        ScalarFunction function, Method eval, int[] argTypes, int returnType) {
      return new Descriptor(
          function, null, eval.getName(), eval.getParameterTypes(), argTypes, returnType, false, true);
    }

    /** Generated Flink evaluation carried for workers outside the verified half-power profiles. */
    public static Descriptor forHalfPowerFallback(
        ScalarFunction function, Method eval, int[] argTypes, int returnType) {
      return new Descriptor(function, null, eval.getName(), eval.getParameterTypes(),
          argTypes, returnType, false, false, true);
    }

    /** A builtin backed by a {@code static} method (e.g. {@code UPPER}, {@code REGEXP_EXTRACT}). */
    public static Descriptor forBuiltin(Method staticMethod, int[] argTypes, int returnType) {
      return new Descriptor(
          null,
          staticMethod.getDeclaringClass(),
          staticMethod.getName(),
          staticMethod.getParameterTypes(),
          argTypes,
          returnType,
          false,
          false);
    }

    /** Resolves the method on this JVM and registers it, returning the task-local runtime id. */
    int registerLocally() {
      Class<?> owner = function != null ? function.getClass() : methodClass;
      Method method;
      try {
        method = owner.getMethod(methodName, paramTypes);
      } catch (NoSuchMethodException e) {
        throw new IllegalStateException(
            "cannot resolve UDF method " + methodName + " on " + owner.getName(), e);
      }
      if (function != null) {
        return register(function, method, argTypes, returnType, batchEnabled);
      }
      return registerBuiltin(method, argTypes, returnType);
    }
  }

  /**
   * The UDF registrations an encoded expression needs, carried alongside its {@code longs} pool
   * from the planner into the operator. At operator {@code open()} {@link #bind} registers each
   * descriptor into this JVM's registry (obtaining task-local ids) and rewrites the id slots of the
   * encoded {@code longs} — which the planner filled with a descriptor's <em>local index</em> — to
   * those ids, so the compiled {@code JvmUdf} nodes call the right registration on this task.
   * {@link #unbind} at {@code close()} frees them.
   */
  public static final class Binding implements Serializable {
    private static final long serialVersionUID = 1L;

    public static final Binding EMPTY = new Binding(new Descriptor[0], new int[0]);

    private final Descriptor[] descriptors; // indexed by local index
    private final int[] idSlots; // positions in the longs pool holding a local index
    private final int[] rowInputColumns;
    private transient int[] runtimeIds;
    private transient List<ScalarFunction> openedFunctions;

    public Binding(Descriptor[] descriptors, int[] idSlots) {
      this(descriptors, idSlots, null);
    }

    public Binding(Descriptor[] descriptors, int[] idSlots, int[] rowInputColumns) {
      this.descriptors = descriptors;
      this.idSlots = idSlots;
      this.rowInputColumns = rowInputColumns == null ? null : rowInputColumns.clone();
    }

    /** Copies the declaration without sharing an operator's transient runtime registrations. */
    public Binding planningCopy(int[] inputMapping) {
      int[] columns = rowInputColumns == null ? null : rowInputColumns.clone();
      if (columns != null && inputMapping != null)
        for (int i = 0; i < columns.length; i++) columns[i] = inputMapping[columns[i]];
      return new Binding(descriptors.clone(), idSlots.clone(), columns);
    }

    public boolean isEmpty() {
      return descriptors.length == 0;
    }

    public boolean hasUserFunctions() {
      for (Descriptor descriptor : descriptors) {
        ScalarFunction function = descriptor.function;
        if (function != null
            && !(function instanceof FlinkExpressionFunction
                && ((FlinkExpressionFunction) function).functions().isEmpty())) return true;
      }
      return false;
    }

    int[] rowInputColumns() {
      return rowInputColumns == null ? null : rowInputColumns.clone();
    }

    int rowCalcId() {
      return rowInputColumns != null && runtimeIds != null && runtimeIds.length == 1
          ? runtimeIds[0]
          : -1;
    }

    /**
     * Registers the carried UDFs on this JVM and returns {@code longs} with each id slot patched
     * from its local index to the task-local runtime id (a copy, leaving the encoded array pristine
     * so a re-open rebinds correctly). Returns {@code longs} unchanged when there are no UDFs.
     */
    public long[] bind(
        long[] longs,
        FunctionContext context,
        org.apache.flink.streaming.runtime.tasks.ProcessingTimeService processingTimeService,
        tech.streamfusion.configuration.NativeRuntimeOptions options) {
      try (var ignored = options.use()) {
        return bind(longs, context, processingTimeService);
      }
    }

    public long[] bind(long[] longs, FunctionContext context) {
      return bind(longs, context, null);
    }

    public long[] bind(
        long[] longs,
        FunctionContext context,
        org.apache.flink.streaming.runtime.tasks.ProcessingTimeService processingTimeService) {
      if (descriptors.length == 0) {
        return longs;
      }
      if (runtimeIds != null) {
        throw new IllegalStateException("UDF binding is already open");
      }
      runtimeIds = new int[descriptors.length];
      Arrays.fill(runtimeIds, -1);
      openedFunctions = new ArrayList<>();
      IdentityHashMap<ScalarFunction, Boolean> opened = new IdentityHashMap<>();
      try {
        for (int i = 0; i < descriptors.length; i++) {
          if (descriptors[i].armMathFallback && Native.hasVerifiedArmMath()) continue;
          if (descriptors[i].halfPowerFallback && Native.hasVerifiedHalfPowerWorker()) continue;
          ScalarFunction function = descriptors[i].function;
          openFunction(function, context, processingTimeService, opened);
          runtimeIds[i] = descriptors[i].registerLocally();
        }
        if (idSlots.length == 0) {
          return longs;
        }
        long[] patched = longs.clone();
        boolean utf8 = StandardCharsets.UTF_8.equals(Charset.defaultCharset());
        Boolean gregorian = null;
        for (int slot : idSlots) {
          int descriptor = (int) longs[slot];
          patched[slot] = runtimeIds[descriptor];
          if (patched[slot] == -1 && descriptors[descriptor].armMathFallback
              && Runtime.version().feature() == 17 && slot + 2 < patched.length) {
            // Use the evaluation order of the task's verified JDK, including fused rounding.
            if (patched[slot + 2] == CertifiedOp.ARM_SIN) {
              patched[slot + 2] = CertifiedOp.ARM_SIN_FUSED;
            } else if (patched[slot + 2] == CertifiedOp.ARM_COS) {
              patched[slot + 2] = CertifiedOp.ARM_COS_FUSED;
            }
          }
          if (descriptors[descriptor].legacyCalendarCertified && gregorian == null) {
            var formatter = new java.text.SimpleDateFormat("yyyy-MM-dd");
            gregorian = "gregory".equals(formatter.getCalendar().getCalendarType())
                && formatter.getNumberFormat() instanceof java.text.DecimalFormat
                && ((java.text.DecimalFormat) formatter.getNumberFormat())
                    .getDecimalFormatSymbols().getZeroDigit() == '0';
          }
          if (!utf8 && descriptors[descriptor].utf8Certified
              || descriptors[descriptor].legacyCalendarCertified && !gregorian) {
            // A certified node stores [function id, result type, certificate]. Zero retains
            // its generated Flink evaluator and original string arguments.
            patched[slot + 2] = 0;
          }
        }
        return patched;
      } catch (RuntimeException | Error failure) {
        try {
          unbind();
        } catch (RuntimeException | Error cleanupFailure) {
          failure.addSuppressed(cleanupFailure);
        }
        throw failure;
      }
    }

    private void openFunction(
        ScalarFunction function,
        FunctionContext context,
        org.apache.flink.streaming.runtime.tasks.ProcessingTimeService processingTimeService,
        IdentityHashMap<ScalarFunction, Boolean> opened) {
      if (function == null || opened.put(function, Boolean.TRUE) != null) return;
      if (function instanceof FunctionDependencies) {
        FunctionDependencies dependencies = ((FunctionDependencies) function);

        for (ScalarFunction dependency : dependencies.functions()) {
          openFunction(dependency, context, processingTimeService, opened);
        }
      }
      try {
        if (function instanceof ProcessingTimeAware) {
          ((ProcessingTimeAware) function).processingTimeService(processingTimeService);
        }
        function.open(context);
      } catch (Exception e) {
        throw new IllegalStateException("failed to open UDF " + function.getClass().getName(), e);
      }
      openedFunctions.add(function);
    }

    /** Binds without task runtime information, for local expression/unit-test use. */
    public long[] bind(long[] longs) {
      return bind(longs, new FunctionContext(null, null, null));
    }

    /** Frees call-site registrations and closes each successfully opened instance once. */
    public void unbind() {
      if (runtimeIds == null) {
        return;
      }
      int[] ids = runtimeIds;
      List<ScalarFunction> functions = openedFunctions;
      runtimeIds = null;
      openedFunctions = null;
      for (int id : ids) {
        if (id >= 0) {
          REGISTRY.remove(id);
        }
      }
      IllegalStateException failure = null;
      for (int i = functions.size() - 1; i >= 0; i--) {
        ScalarFunction function = functions.get(i);
        try {
          function.close();
        } catch (Exception e) {
          IllegalStateException closeFailure =
              new IllegalStateException("failed to close UDF " + function.getClass().getName(), e);
          if (failure == null) {
            failure = closeFailure;
          } else {
            failure.addSuppressed(closeFailure);
          }
        }
      }
      if (failure != null) {
        throw failure;
      }
    }
  }

  /**
   * Invoked from native code (via JNI) once per batch: imports the argument columns from the
   * Rust-owned C Data pointers, runs {@code eval} row by row, and exports the single result column
   * to the output pointers. Called on the task thread that drove the native evaluation, so it is
   * JVM-attached already.
   */
  public static void invokeUdf(
      int id,
      long inArrayAddress,
      long inSchemaAddress,
      long outArrayAddress,
      long outSchemaAddress) {
    Registered udf = REGISTRY.get(id);
    if (udf == null) {
      throw new IllegalStateException("no registered UDF for id " + id);
    }
    try (var ignored = udf.options.use();
        ArrowArray inArray = ArrowArray.wrap(inArrayAddress);
        ArrowSchema inSchema = ArrowSchema.wrap(inSchemaAddress);
        VectorSchemaRoot in =
            Data.importVectorSchemaRoot(
                NativeAllocator.SHARED, inArray, inSchema, NativeAllocator.DICTIONARIES)) {
      int rows = in.getRowCount();
      int arity = udf.argTypes.length;
      FieldVector[] argVectors = new FieldVector[arity];
      for (int a = 0; a < arity; a++) {
        argVectors[a] = in.getFieldVectors().get(a);
      }
      try (VectorSchemaRoot out = resultRoot(udf, rows)) {
        FieldVector result = out.getFieldVectors().get(0);
        if (udf.batchFunction != null) {
          try {
            udf.batchFunction.evalBatch(List.of(argVectors), rows, result);
          } catch (Throwable failure) {
            throw new InvocationTargetException(failure);
          }
          out.setRowCount(rows);
          exportResult(out, outArrayAddress, outSchemaAddress);
          return;
        }
        var timestampWriter =
            udf.returnType == TYPE_TIMESTAMP_DATA
                ? new tech.streamfusion.arrow.TimestampAccessor(result)
                : null;
        var rowWriter =
            udf.returnType == TYPE_ROW
                ? tech.streamfusion.arrow.ArrowConversion.createRowDataArrowWriter(
                    out,
                    org.apache.flink.table.types.logical.RowType.of(
                        ((RowResult) udf.function).rowResultType().copy(true)))
                : null;
        var rowResult =
            rowWriter == null ? null : new org.apache.flink.table.data.GenericRowData(1);
        // String arguments retain Java-backed StringData comparison and identity semantics.
        // Other generated arguments borrow the imported batch until evaluation completes.
        tech.streamfusion.arrow.ArrowReader generatedReader =
            udf.generated == null
                    || Arrays.stream(udf.argTypes).anyMatch(type -> type == TYPE_STRING)
                        && tech.streamfusion.arrow.StringCacheColumns.readers(in, arity) == null
                ? null
                : tech.streamfusion.arrow.ArrowConversion.createArrowReader(
                    in,
                    org.apache.flink.table.types.logical.RowType.of(udf.generated.argumentTypes()));
        Object[][] columns = generatedReader == null ? new Object[arity][] : null;
        tech.streamfusion.arrow.ArrowReader argumentReader = null;
        org.apache.flink.table.types.logical.LogicalType[] argumentTypes = null;
        for (int a = 0; generatedReader == null && a < arity; a++) {
          if (udf.argTypes[a] == TYPE_INTERNAL) {
            if (argumentReader == null) {
              argumentTypes = ((InternalArguments) udf.function).argumentTypes();
              argumentReader =
                  tech.streamfusion.arrow.ArrowConversion.createArrowReader(
                      in, org.apache.flink.table.types.logical.RowType.of(argumentTypes));
            }
            var getter = org.apache.flink.table.data.RowData.createFieldGetter(argumentTypes[a], a);
            columns[a] = new Object[rows];
            for (int row = 0; row < rows; row++) {
              columns[a][row] = getter.getFieldOrNull(argumentReader.read(row));
            }
          } else {
            columns[a] = readColumn(argVectors[a], udf.argTypes[a], udf.argAsStringData[a], rows);
          }
        }
        Object[] args = udf.generated == null ? new Object[arity] : null;
        Object[] invokeArgs =
            udf.generated != null || udf.varArgComponent == null
                ? args
                : new Object[udf.fixedArity + 1];
        Object varArgs =
            udf.generated != null || udf.varArgComponent == null
                ? null
                : Array.newInstance(udf.varArgComponent, arity - udf.fixedArity);
        if (varArgs != null) {
          invokeArgs[udf.fixedArity] = varArgs;
        }
        for (int row = 0; row < rows; row++) {
          Object value;
          if (udf.generated != null) {
            try {
              value =
                  generatedReader == null
                      ? udf.generated.evalColumns(columns, row)
                      : udf.generated.evalRow(generatedReader.read(row));
            } catch (Throwable failure) {
              // Use the same exception handover as reflective calls, including checked failures.
              throw new InvocationTargetException(failure);
            }
          } else {
            for (int a = 0; a < arity; a++) args[a] = columns[a][row];
            if (varArgs != null) {
              System.arraycopy(args, 0, invokeArgs, 0, udf.fixedArity);
              for (int a = udf.fixedArity; a < arity; a++) {
                Array.set(varArgs, a - udf.fixedArity, args[a]);
              }
            }
            value = udf.eval.invoke(udf.function, invokeArgs);
          }
          if (timestampWriter != null) {
            timestampWriter.set(row, (org.apache.flink.table.data.TimestampData) value);
          } else if (rowWriter == null) {
            writeValue(result, udf.returnType, row, value);
          } else {
            rowResult.setField(0, value);
            rowWriter.write(rowResult);
          }
        }
        if (rowWriter == null) out.setRowCount(rows);
        else rowWriter.finish();
        exportResult(out, outArrayAddress, outSchemaAddress);
      }
    } catch (InvocationTargetException e) {
      Throwable cause = e.getCause() == null ? e : e.getCause();
      UPCALL_FAILURE.set(cause);
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      throw new RuntimeException("UDF invocation failed", cause);
    } catch (ReflectiveOperationException e) {
      throw new RuntimeException("UDF invocation failed", e);
    }
  }

  private static void exportResult(VectorSchemaRoot out, long arrayAddress, long schemaAddress) {
    try (ArrowArray array = ArrowArray.wrap(arrayAddress);
        ArrowSchema schema = ArrowSchema.wrap(schemaAddress)) {
      Data.exportVectorSchemaRoot(
          NativeAllocator.SHARED, out, NativeAllocator.DICTIONARIES, array, schema);
    }
  }

  static boolean canEvaluateTemporalRowCalc(int id) {
    Registered udf = REGISTRY.get(id);
    return udf != null
        && udf.generated != null
        && udf.returnType == TYPE_ROW
        && hasFlatRowResult(udf)
        && Arrays.stream(udf.argTypes).anyMatch(type -> type == TYPE_TIMESTAMP_DATA)
        && Arrays.stream(udf.argTypes)
            .allMatch(type -> type == TYPE_TIMESTAMP_DATA || isPrimitiveArgument(type));
  }

  private static boolean hasFlatRowResult(Registered udf) {
    return udf.rowSchema
        .getFields()
        .get(0)
        .getChildren()
        .equals(udf.options.arrowSchema(udf.generated.rowResultType()).getFields());
  }

  private static boolean isPrimitiveArgument(int type) {
    return type == TYPE_INT
        || type == TYPE_LONG
        || type == TYPE_BYTE
        || type == TYPE_SHORT
        || type == TYPE_FLOAT
        || type == TYPE_DOUBLE
        || type == TYPE_BOOLEAN;
  }

  static boolean canEvaluatePrimitiveRowCalc(int id) {
    Registered udf = REGISTRY.get(id);
    if (udf == null
        || udf.generated == null
        || udf.returnType != TYPE_ROW
        || udf.generated.rowResultType().getFieldCount() == 0) return false;
    if (!hasFlatRowResult(udf)) return false;
    if (!Arrays.stream(udf.argTypes).allMatch(NativeUdf::isPrimitiveArgument)) return false;
    return udf.generated.rowResultType().getChildren().stream()
        .allMatch(
            type -> {
              switch (type.getTypeRoot()) {
                case TINYINT:
                case SMALLINT:
                case INTEGER:
                case BIGINT:
                case FLOAT:
                case DOUBLE:
                case BOOLEAN:
                case CHAR:
                case VARCHAR:
                  return true;
                default:
                  return false;
              }
            });
  }

  static VectorSchemaRoot evaluateRowCalc(int id, VectorSchemaRoot in, int[] columns) {
    Registered udf = REGISTRY.get(id);
    try (var ignored = udf.options.use()) {
      return evaluateRowCalc(udf, id, in, columns);
    }
  }

  static FlinkExpressionFunction generatedRowCalc(int id) {
    Registered udf = REGISTRY.get(id);
    if (udf == null || udf.returnType != TYPE_ROW || udf.generated == null)
      throw new IllegalStateException("adaptive Calc requires a bound generated evaluator");
    return udf.generated;
  }

  private static VectorSchemaRoot evaluateRowCalc(
      Registered udf, int id, VectorSchemaRoot in, int[] columns) {
    List<FieldVector> inputs = new ArrayList<>(columns.length);
    for (int column : columns) inputs.add(in.getVector(column));
    // This root only borrows vectors; its owner remains the consumed input batch.
    VectorSchemaRoot arguments = new VectorSchemaRoot(inputs);
    arguments.setRowCount(in.getRowCount());
    var reader =
        tech.streamfusion.arrow.ArrowConversion.createArrowReader(
            arguments,
            org.apache.flink.table.types.logical.RowType.of(udf.generated.argumentTypes()));
    var type = udf.generated.rowResultType();
    if (udf.options.get(tech.streamfusion.configuration.NativeRuntimeOptions.TEMPORAL_ALIASES)
        && !udf.generated.hasRowFilter()
        && type.getFieldCount() == columns.length
        && type.getChildren().stream()
            .allMatch(
                t ->
                    t.getTypeRoot()
                            == org.apache.flink.table.types.logical.LogicalTypeRoot
                                .TIMESTAMP_WITHOUT_TIME_ZONE
                        || t.getTypeRoot()
                            == org.apache.flink.table.types.logical.LogicalTypeRoot
                                .TIMESTAMP_WITH_LOCAL_TIME_ZONE)
        && inputs.stream()
            .allMatch(
                v ->
                    tech.streamfusion.arrow.TimestampAccessor.isComponentTimestamp(v.getField())
                        && v.getAllocator().getRoot() == NativeAllocator.SHARED.getRoot())) {
      return evaluateAliasedTimestamps(udf, inputs, reader, type, in.getRowCount());
    }
    var out =
        VectorSchemaRoot.create(
            tech.streamfusion.arrow.ArrowConversion.toArrowSchema(type), NativeAllocator.SHARED);
    try {
      for (FieldVector vector : out.getFieldVectors()) vector.setInitialCapacity(in.getRowCount());
      var writer = tech.streamfusion.arrow.ArrowConversion.createRowDataArrowWriter(out, type);
      if (!udf.generated.tryEvalBatch(reader, writer, in.getRowCount())) {
        for (int row = 0; row < in.getRowCount(); row++) {
          var value = (org.apache.flink.table.data.RowData) udf.generated.evalRow(reader.read(row));
          if (value != null) writer.write(value);
        }
      }
      writer.finish();
      return out;
    } catch (Throwable failure) {
      out.close();
      if (failure instanceof RuntimeException) throw (RuntimeException) failure;
      if (failure instanceof Error && !canEvaluatePrimitiveRowCalc(id)) throw (Error) failure;
      throw new RuntimeException("UDF invocation failed", failure);
    }
  }

  private static VectorSchemaRoot evaluateAliasedTimestamps(
      Registered udf,
      List<FieldVector> inputs,
      tech.streamfusion.arrow.ArrowReader reader,
      org.apache.flink.table.types.logical.RowType type,
      int rows) {
    var schema = tech.streamfusion.arrow.ArrowConversion.toArrowSchema(type);
    FieldVector[] outputs = new FieldVector[inputs.size()];
    var sources =
        inputs.stream()
            .map(tech.streamfusion.arrow.TimestampAccessor::new)
            .toArray(tech.streamfusion.arrow.TimestampAccessor[]::new);
    var writers = new tech.streamfusion.arrow.TimestampAccessor[inputs.size()];
    try {
      for (int row = 0; row < rows; row++) {
        var value = (org.apache.flink.table.data.RowData) udf.generated.evalRow(reader.read(row));
        for (int column = 0; column < outputs.length; column++) {
          var timestamp = value.isNullAt(column) ? null : value.getTimestamp(column, 9);
          if (outputs[column] == null) {
            var source = sources[column];
            boolean same =
                timestamp == null
                    ? source.isNull(row)
                    : !source.isNull(row)
                        && timestamp.getMillisecond() == source.getMillis(row)
                        && timestamp.getNanoOfMillisecond() == source.getNanoOfMillisecond(row);
            if (same) continue;
            var vector = schema.getFields().get(column).createVector(NativeAllocator.SHARED);
            outputs[column] = vector;
            vector.setInitialCapacity(rows);
            vector.allocateNew();
            writers[column] = new tech.streamfusion.arrow.TimestampAccessor(vector);
            for (int prefix = 0; prefix < row; prefix++)
              vector.copyFromSafe(prefix, prefix, inputs.get(column));
          }
          writers[column].set(row, timestamp);
        }
      }
      for (int column = 0; column < outputs.length; column++) {
        if (outputs[column] == null) {
          outputs[column] = schema.getFields().get(column).createVector(NativeAllocator.SHARED);
          var pair = inputs.get(column).makeTransferPair(outputs[column]);
          pair.splitAndTransfer(0, rows);
        } else {
          outputs[column].setValueCount(rows);
        }
      }
      for (FieldVector vector : outputs)
        if (!tech.streamfusion.arrow.TimestampAccessor.isComponentTimestamp(vector.getField()))
          throw new IllegalStateException("Aliased timestamp layout lost: " + vector.getField());
      return new VectorSchemaRoot(schema, Arrays.asList(outputs), rows);
    } catch (Throwable failure) {
      for (FieldVector vector : outputs) if (vector != null) vector.close();
      if (failure instanceof RuntimeException) throw (RuntimeException) failure;
      if (failure instanceof Error) throw (Error) failure;
      throw new RuntimeException("UDF invocation failed", failure);
    }
  }

  private static VectorSchemaRoot resultRoot(Registered udf, int rows) {
    int returnType = udf.returnType;
    if (returnType == TYPE_ROW) {
      var root = VectorSchemaRoot.create(udf.rowSchema, NativeAllocator.SHARED);
      root.getVector(0).setInitialCapacity(rows);
      return root;
    }
    Field field =
        returnType == TYPE_TIMESTAMP_DATA
            ? tech.streamfusion.arrow.TimestampAccessor.field("result", true)
            : new Field("result", FieldType.nullable(arrowType(returnType)), null);
    VectorSchemaRoot root =
        VectorSchemaRoot.create(new Schema(List.of(field)), NativeAllocator.SHARED);
    root.getFieldVectors().get(0).setInitialCapacity(rows);
    root.allocateNew();
    return root;
  }

  private static ArrowType arrowType(int code) {
    switch (code) {
      case TYPE_STRING:
        return ArrowType.Utf8.INSTANCE;
      case TYPE_BINARY:
        return ArrowType.Binary.INSTANCE;
      case TYPE_LONG:
      case TYPE_INTERVAL_MILLIS:
        return new ArrowType.Int(64, true);
      case TYPE_INT:
      case TYPE_INTERVAL_MONTHS:
        return new ArrowType.Int(32, true);
      case TYPE_DATE:
        return new ArrowType.Date(org.apache.arrow.vector.types.DateUnit.DAY);
      case TYPE_TIME:
        return new ArrowType.Time(org.apache.arrow.vector.types.TimeUnit.MILLISECOND, 32);
      case TYPE_TIMESTAMP_DATA:
        return ArrowType.Struct.INSTANCE;
      case TYPE_SHORT:
        return new ArrowType.Int(16, true);
      case TYPE_BYTE:
        return new ArrowType.Int(8, true);
      case TYPE_DOUBLE:
        return new ArrowType.FloatingPoint(
            org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE);
      case TYPE_FLOAT:
        return new ArrowType.FloatingPoint(
            org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE);
      case TYPE_BOOLEAN:
        return ArrowType.Bool.INSTANCE;
      default:
        if (code >= DECIMAL_BASE) {
          return new ArrowType.Decimal(
              (code - DECIMAL_BASE) / 100, (code - DECIMAL_BASE) % 100, 128);
        }
        throw new IllegalArgumentException("unsupported UDF type code " + code);
    }
  }

  /**
   * Materializes one argument column as boxed values (null for null rows) with a single downcast
   * and a monomorphic per-type loop, so the row loop above does no per-value vector dispatch.
   */
  private static Object[] readColumn(FieldVector vector, int code, boolean asStringData, int rows) {
    Object[] out = new Object[rows];
    if (vector instanceof NullVector) {
      return out;
    }
    switch (code) {
      case TYPE_STRING:
        {
          if (tech.streamfusion.arrow.NestedRepresentation.isString(vector.getField())) {
            var strings =
                new tech.streamfusion.arrow.NestedStringColumnVector(
                    (org.apache.arrow.vector.complex.StructVector) vector);
            for (int r = 0; r < rows; r++)
              if (!strings.isNullAt(r)) {
                var value = strings.getString(r);
                out[r] = asStringData ? value : value.toString();
              }
            return out;
          }
          // A byte-capable eval gets the column's UTF-8 bytes wrapped as BinaryStringData — no
          // UTF-16 decode; only a String-typed eval pays the materialization.
          VarCharVector v = (VarCharVector) vector;
          for (int r = 0; r < rows; r++) {
            if (!v.isNull(r)) {
              out[r] =
                  asStringData
                      ? BinaryStringData.fromBytes(v.get(r))
                      : new String(v.get(r), StandardCharsets.UTF_8);
            }
          }
          return out;
        }
      case TYPE_BINARY:
        {
          if (vector instanceof FixedSizeBinaryVector) {
            FixedSizeBinaryVector fixed = ((FixedSizeBinaryVector) vector);

            for (int r = 0; r < rows; r++) {
              if (!fixed.isNull(r)) out[r] = fixed.get(r);
            }
            return out;
          }
          VarBinaryVector v = (VarBinaryVector) vector;
          for (int r = 0; r < rows; r++) {
            if (!v.isNull(r)) {
              out[r] = v.get(r);
            }
          }
          return out;
        }
      case TYPE_LONG:
      case TYPE_INTERVAL_MILLIS:
        {
          if (vector instanceof org.apache.arrow.vector.IntervalDayVector) {
            org.apache.arrow.vector.IntervalDayVector intervals =
                ((org.apache.arrow.vector.IntervalDayVector) vector);

            for (int r = 0; r < rows; r++) {
              if (!intervals.isNull(r)) {
                out[r] = intervals.getObject(r).toMillis();
              }
            }
            return out;
          }
          BigIntVector v = (BigIntVector) vector;
          for (int r = 0; r < rows; r++) {
            if (!v.isNull(r)) {
              out[r] = v.get(r);
            }
          }
          return out;
        }
      case TYPE_INT:
      case TYPE_INTERVAL_MONTHS:
        {
          IntVector v = (IntVector) vector;
          for (int r = 0; r < rows; r++) {
            if (!v.isNull(r)) {
              out[r] = v.get(r);
            }
          }
          return out;
        }
      case TYPE_SHORT:
        {
          SmallIntVector v = (SmallIntVector) vector;
          for (int r = 0; r < rows; r++) {
            if (!v.isNull(r)) {
              out[r] = v.get(r);
            }
          }
          return out;
        }
      case TYPE_BYTE:
        {
          TinyIntVector v = (TinyIntVector) vector;
          for (int r = 0; r < rows; r++) {
            if (!v.isNull(r)) {
              out[r] = v.get(r);
            }
          }
          return out;
        }
      case TYPE_DOUBLE:
        {
          if (vector instanceof Float8Vector) {
            Float8Vector v = (Float8Vector) vector;
            for (int r = 0; r < rows; r++) {
              if (!v.isNull(r)) {
                out[r] = v.get(r);
              }
            }
          } else {
            Float4Vector v = (Float4Vector) vector;
            for (int r = 0; r < rows; r++) {
              if (!v.isNull(r)) {
                out[r] = (double) v.get(r);
              }
            }
          }
          return out;
        }
      case TYPE_FLOAT:
        {
          if (vector instanceof Float4Vector) {
            Float4Vector v = (Float4Vector) vector;
            for (int r = 0; r < rows; r++) {
              if (!v.isNull(r)) {
                out[r] = v.get(r);
              }
            }
          } else {
            // DataFusion can widen a FLOAT literal/expression to Float64 while the resolved Flink
            // eval overload still declares Float.  Marshal the declared logical argument type.
            Float8Vector v = (Float8Vector) vector;
            for (int r = 0; r < rows; r++) {
              if (!v.isNull(r)) {
                out[r] = (float) v.get(r);
              }
            }
          }
          return out;
        }
      case TYPE_BOOLEAN:
        {
          BitVector v = (BitVector) vector;
          for (int r = 0; r < rows; r++) {
            if (!v.isNull(r)) {
              out[r] = v.get(r) != 0;
            }
          }
          return out;
        }
      case TYPE_DATE:
        {
          var dates = (org.apache.arrow.vector.DateDayVector) vector;
          for (int r = 0; r < rows; r++) {
            if (!dates.isNull(r)) {
              out[r] = dates.get(r);
            }
          }
          return out;
        }
      case TYPE_TIME:
        {
          var times = new tech.streamfusion.arrow.vectors.ArrowTimeColumnVector(vector);
          for (int r = 0; r < rows; r++) {
            if (!times.isNullAt(r)) {
              out[r] = times.getInt(r);
            }
          }
          return out;
        }
      case TYPE_TIMESTAMP:
      case TYPE_TIMESTAMP_DATA:
        {
          var times = new tech.streamfusion.arrow.vectors.ArrowTimestampColumnVector(vector);
          for (int r = 0; r < rows; r++) {
            if (!times.isNullAt(r)) {
              var timestamp = times.getTimestamp(r, 9);
              out[r] = code == TYPE_TIMESTAMP ? timestamp.getMillisecond() : timestamp;
            }
          }
          return out;
        }
      default:
        if (code >= DECIMAL_BASE) {
          org.apache.arrow.vector.DecimalVector v = (org.apache.arrow.vector.DecimalVector) vector;
          for (int r = 0; r < rows; r++) {
            if (!v.isNull(r)) {
              out[r] = v.getObject(r);
            }
          }
          return out;
        }
        throw new IllegalArgumentException("unsupported UDF type code " + code);
    }
  }

  private static void writeValue(FieldVector vector, int code, int row, Object value) {
    if (code == TYPE_TIMESTAMP_DATA) {
      tech.streamfusion.arrow.TimestampAccessor.set(
          vector, row, (org.apache.flink.table.data.TimestampData) value);
      return;
    }
    if (value == null) {
      vector.setNull(row);
      return;
    }
    switch (code) {
      case TYPE_STRING:
        // A BinaryStringData result hands its UTF-8 bytes straight to the vector (toBytes returns
        // the backing array for an aligned heap string — the common fromBytes/ASCII-fold shape).
        ((VarCharVector) vector)
            .setSafe(
                row,
                value instanceof BinaryStringData
                    ? ((BinaryStringData) value).toBytes()
                    : value.toString().getBytes(StandardCharsets.UTF_8));
        break;
      case TYPE_BINARY:
        ((VarBinaryVector) vector).setSafe(
            row,
            value instanceof org.apache.flink.table.data.StringData
                ? ((org.apache.flink.table.data.StringData) value).toBytes()
                : (byte[]) value);
        break;
      case TYPE_LONG:
      case TYPE_INTERVAL_MILLIS:
        ((BigIntVector) vector).setSafe(row, ((Number) value).longValue());
        break;
      case TYPE_INT:
      case TYPE_INTERVAL_MONTHS:
        ((IntVector) vector).setSafe(row, ((Number) value).intValue());
        break;
      case TYPE_SHORT:
        ((SmallIntVector) vector).setSafe(row, ((Number) value).shortValue());
        break;
      case TYPE_BYTE:
        ((TinyIntVector) vector).setSafe(row, ((Number) value).byteValue());
        break;
      case TYPE_DOUBLE:
        ((Float8Vector) vector).setSafe(row, ((Number) value).doubleValue());
        break;
      case TYPE_FLOAT:
        ((Float4Vector) vector).setSafe(row, ((Number) value).floatValue());
        break;
      case TYPE_BOOLEAN:
        ((BitVector) vector).setSafe(row, ((Boolean) value) ? 1 : 0);
        break;
      case TYPE_DATE:
        ((org.apache.arrow.vector.DateDayVector) vector).setSafe(row, ((Number) value).intValue());
        break;
      case TYPE_TIME:
        ((org.apache.arrow.vector.TimeMilliVector) vector)
            .setSafe(row, ((Number) value).intValue());
        break;
      default:
        if (code >= DECIMAL_BASE) {
          DecimalData decimal =
              value instanceof DecimalData
                  ? ((DecimalData) value)
                  : DecimalData.fromBigDecimal(
                      (BigDecimal) value, (code - DECIMAL_BASE) / 100, (code - DECIMAL_BASE) % 100);
          tech.streamfusion.arrow.DecimalAccessor.set(
              (org.apache.arrow.vector.DecimalVector) vector, row, decimal);
          break;
        }
        throw new IllegalArgumentException("unsupported UDF type code " + code);
    }
  }
}
