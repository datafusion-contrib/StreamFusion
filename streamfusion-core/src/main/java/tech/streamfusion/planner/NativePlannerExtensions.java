package tech.streamfusion.planner;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import org.apache.calcite.plan.RelOptTable;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tech.streamfusion.planner.common.StreamRule;

/** Activates optional providers only after all of their planner rules have registered. */
public final class NativePlannerExtensions {
  private static final Logger LOG = LoggerFactory.getLogger(NativePlannerExtensions.class);

  private final List<NativePlannerExtension> extensions;
  private final List<StreamRule<?>> substitutions;

  private NativePlannerExtensions(
      List<NativePlannerExtension> extensions, List<StreamRule<?>> substitutions) {
    this.extensions = List.copyOf(extensions);
    this.substitutions = List.copyOf(substitutions);
  }

  /** Providers whose complete rule contribution passed optional-module validation. */
  public static List<NativePlannerExtension> batchFileSourceProviders(ClassLoader loader) {
    return load(loader).extensions();
  }

  public static NativePlannerExtensions load(ClassLoader loader) {
    return load(ServiceLoader.load(NativePlannerExtension.class, providerLoader(loader)).iterator());
  }

  public static RelOptTable prepareLookupTable(
      RelOptTable original, List<NativePlannerExtension> providers) {
    if (!(original instanceof TableSourceTable)) return original;
    var table = (TableSourceTable) original;
    for (var provider : providers) {
      var source = provider.planLookupSource(table);
      if (source != null) return table.copy(source, table.getRowType(), table.abilitySpecs());
    }
    return original;
  }

  private static ClassLoader providerLoader(ClassLoader loader) {
    // In a packaged Flink installation the isolated planner owns its own copy of this SPI.
    // Embedded planners can still discover providers from a compatible application loader.
    if (loader != null) {
      try {
        if (Class.forName(NativePlannerExtension.class.getName(), false, loader)
            == NativePlannerExtension.class) return loader;
      } catch (ClassNotFoundException ignored) {
        // The application loader cannot see the planner SPI.
      }
    }
    return NativePlannerExtension.class.getClassLoader();
  }

  static NativePlannerExtensions load(Iterator<NativePlannerExtension> providers) {
    List<NativePlannerExtension> extensions = new ArrayList<>();
    List<StreamRule<?>> substitutions = new ArrayList<>();
    while (true) {
      NativePlannerExtension extension;
      try {
        if (!providers.hasNext()) {
          break;
        }
        extension = providers.next();
      } catch (ServiceConfigurationError | LinkageError failure) {
        rethrowUnexpectedCause(failure);
        LOG.warn("Ignoring a broken StreamFusion planner extension during discovery", failure);
        continue;
      }
      List<StreamRule<?>> contribution;
      try {
        List<StreamRule<?>> pending = new ArrayList<>();
        extension.addSubstitutions(pending);
        contribution = List.copyOf(pending);
      } catch (ServiceConfigurationError | LinkageError failure) {
        rethrowUnexpectedCause(failure);
        LOG.warn(
            "Ignoring StreamFusion planner extension {}: registration failed",
            extension.getClass().getName(),
            failure);
        continue;
      }
      substitutions.addAll(contribution);
      extensions.add(extension);
    }
    return new NativePlannerExtensions(extensions, substitutions);
  }

  private static void rethrowUnexpectedCause(Throwable failure) {
    // ServiceLoader wraps provider constructor failures, including fatal JVM errors.
    for (Throwable cause = failure.getCause(); cause != null; cause = cause.getCause()) {
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error
          && !(cause instanceof LinkageError)
          && !(cause instanceof ServiceConfigurationError)) {
        throw (Error) cause;
      }
    }
  }

  public List<NativePlannerExtension> extensions() {
    return extensions;
  }

  public List<StreamRule<?>> substitutions() {
    return substitutions;
  }
}
