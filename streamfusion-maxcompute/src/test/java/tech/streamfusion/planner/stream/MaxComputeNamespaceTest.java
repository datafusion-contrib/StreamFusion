package tech.streamfusion.planner.stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tech.streamfusion.planner.NativePlannerExtensions;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class MaxComputeNamespaceTest {
  @TempDir Path directory;

  @ParameterizedTest
  @CsvSource({"true,true", "true,false", "false,true", "false,false"})
  void sourceAndSinkSettingsAreIndependentOfOdps(boolean source, boolean sink) throws Exception {
    withSettings(
        Map.of(
            "streamfusion.odps.enabled", "false",
            "streamfusion.operator.odpsSource.enabled", "false",
            "streamfusion.operator.odpsSink.enabled", "false",
            "streamfusion.maxcompute.enabled", "true",
            "streamfusion.operator.maxcomputeSource.enabled", Boolean.toString(source),
            "streamfusion.operator.maxcomputeSink.enabled", Boolean.toString(sink)),
        () -> {
          assertEquals(source, enabled("sourceEnabled"));
          assertEquals(sink, enabled("sinkEnabled"));
        });
  }

  @Test
  void maxComputeMasterDisablesBothPerimeters() throws Exception {
    withSettings(
        Map.of(
            "streamfusion.odps.enabled", "true",
            "streamfusion.maxcompute.enabled", "false",
            "streamfusion.operator.maxcomputeSource.enabled", "true",
            "streamfusion.operator.maxcomputeSink.enabled", "true"),
        () -> {
          assertFalse(enabled("sourceEnabled"));
          assertFalse(enabled("sinkEnabled"));
        });
  }

  @Test
  void distinctProvidersRegisterBothNamespacesInTheSameClassLoader() throws Exception {
    try (var loader = providerLoader(false)) {
      var extensions = NativePlannerExtensions.load(loader);
      var providers =
          extensions.extensions().stream()
              .map(extension -> extension.getClass().getName())
              .collect(Collectors.toSet());
      assertTrue(providers.contains(MaxComputePlannerExtension.class.getName()));
      assertTrue(providers.contains(OdpsPlannerExtension.class.getName()));
      var keys =
          extensions.substitutions().stream()
              .map(rule -> rule.operatorKey())
              .collect(Collectors.toSet());
      assertTrue(
          keys.containsAll(Set.of("maxcomputeSource", "maxcomputeSink", "odpsSource", "odpsSink")));
    }
  }

  @Test
  void missingMaxComputeDependencyDoesNotHideTheOtherProvider() throws Exception {
    try (var loader = providerLoader(true)) {
      var extensions = NativePlannerExtensions.load(loader);
      var providers =
          extensions.extensions().stream()
              .map(extension -> extension.getClass().getName())
              .collect(Collectors.toSet());
      assertTrue(providers.contains(OdpsPlannerExtension.class.getName()));
      assertFalse(providers.contains(MaxComputePlannerExtension.class.getName()));
    }
  }

  private URLClassLoader providerLoader(boolean missingVendor) throws Exception {
    Path jar = directory.resolve("independent-odps-provider.jar");
    try (var output = new JarOutputStream(Files.newOutputStream(jar))) {
      output.putNextEntry(
          new JarEntry("META-INF/services/tech.streamfusion.planner.NativePlannerExtension"));
      output.write((OdpsPlannerExtension.class.getName() + "\n").getBytes(StandardCharsets.UTF_8));
      output.closeEntry();
    }
    URL classes =
        MaxComputePlannerExtension.class.getProtectionDomain().getCodeSource().getLocation();
    return new URLClassLoader(
        new URL[] {jar.toUri().toURL(), classes}, getClass().getClassLoader()) {
      @Override
      protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (missingVendor && name.startsWith("org.apache.flink.odps.")) {
          throw new ClassNotFoundException(name);
        }
        if (missingVendor && name.equals(MaxComputePlannerExtension.class.getName())) {
          synchronized (getClassLoadingLock(name)) {
            Class<?> type = findLoadedClass(name);
            if (type == null) type = findClass(name);
            if (resolve) resolveClass(type);
            return type;
          }
        }
        return super.loadClass(name, resolve);
      }
    };
  }

  private static boolean enabled(String name) throws Exception {
    var method = MaxComputePlannerExtension.class.getDeclaredMethod(name);
    method.setAccessible(true);
    return (boolean) method.invoke(null);
  }

  private static void withSettings(Map<String, String> settings, Checked body) throws Exception {
    Map<String, String> previous = new HashMap<>();
    settings.forEach((key, value) -> previous.put(key, System.getProperty(key)));
    try {
      settings.forEach(System::setProperty);
      body.run();
    } finally {
      previous.forEach(
          (key, value) -> {
            if (value == null) System.clearProperty(key);
            else System.setProperty(key, value);
          });
    }
  }

  @FunctionalInterface
  private interface Checked {
    void run() throws Exception;
  }
}
