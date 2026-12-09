package tech.streamfusion.format;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;
import tech.streamfusion.planner.NativePlannerExtension;

class NativeModuleOwnershipTest {
  @Test
  void optionalImplementationsComeFromTheirDeploymentModules() throws Exception {
    Map<String, String> owners =
        Map.of(
            "tech.streamfusion.kafka.NativeKafka", "kafka",
            "tech.streamfusion.kafka.ConfluentSchemaRegistry", "avro-confluent-registry",
            "tech.streamfusion.format.json.NativeJsonFormat", "json",
            "tech.streamfusion.format.csv.NativeCsvFormat", "csv",
            "tech.streamfusion.format.raw.NativeRawFormat", "raw",
            "tech.streamfusion.format.avro.NativeAvroFormat", "avro",
            "tech.streamfusion.format.protobuf.NativeProtobufFormat", "protobuf",
            "tech.streamfusion.parquet.NativeParquet", "parquet",
            "tech.streamfusion.orc.NativeOrc", "orc");
    ClassLoader loader = getClass().getClassLoader();
    for (Map.Entry<String, String> entry : owners.entrySet()) {
      String name = entry.getKey();
      String artifact = "streamfusion-" + entry.getValue();
      Class<?> implementation = Class.forName(name, false, loader);
      Path origin =
          Path.of(implementation.getProtectionDomain().getCodeSource().getLocation().toURI());
      boolean moduleOutput = origin.endsWith(Path.of(artifact, "target", "classes"));
      boolean moduleJar =
          origin.getFileName().toString().matches(artifact + "-(?:flink1\\.18-)?[0-9].*\\.jar");
      assertTrue(moduleOutput || moduleJar, name + " loaded from " + origin);
      String resource = name.replace('.', '/') + ".class";
      List<URL> definitions = Collections.list(loader.getResources(resource));
      assertEquals(1, definitions.size(), name + " has duplicate definitions: " + definitions);
    }
  }

  @Test
  void servicesAreDiscoverableFromTheirOwningModules() throws Exception {
    assertModuleServices(NativeFormatProvider.class);
    assertModuleServices(NativePlannerExtension.class);
  }

  private static <T> void assertModuleServices(Class<T> service) throws Exception {
    var loader = service.getClassLoader();
    String resourceName = "META-INF/services/" + service.getName();
    var providers = ServiceLoader.load(service, loader).iterator();
    assertTrue(providers.hasNext(), resourceName);
    while (providers.hasNext()) {
      Class<?> implementation = providers.next().getClass();
      String binaryName = implementation.getName();
      String resource = binaryName.replace('.', '/') + ".class";
      assertEquals(1, Collections.list(loader.getResources(resource)).size(), binaryName);
      URL origin = implementation.getProtectionDomain().getCodeSource().getLocation();
      Path path = Path.of(origin.toURI());
      URL declaration = path.getFileName().toString().endsWith(".jar")
          ? new URL("jar:" + origin.toExternalForm() + "!/" + resourceName)
          : path.resolve(resourceName).toUri().toURL();
      try (var reader = new BufferedReader(
          new InputStreamReader(declaration.openStream(), StandardCharsets.UTF_8))) {
        assertTrue(reader.lines().anyMatch(binaryName::equals), declaration::toString);
      }
    }
  }
}
