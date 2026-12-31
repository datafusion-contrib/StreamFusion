package tech.streamfusion;

import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;

final class BenchmarkJobProfile {
  private static final String DIRECTORY = System.getenv("SF_HUDI_CAPTURE");
  private static URLClassLoader loader;
  private static Object profiler;
  private static Method command;

  static AutoCloseable open(String name) throws Exception {
    if (DIRECTORY == null || name == null) return null;
    if (profiler == null) {
      var jar = Path.of(System.getenv("SF_HUDI_PROFILER_JAR")).toUri().toURL();
      loader = new URLClassLoader(new URL[] {jar}, BenchmarkJobProfile.class.getClassLoader());
      var type = loader.loadClass("one.profiler.AsyncProfiler");
      profiler =
          type.getMethod("getInstance", String.class)
              .invoke(null, System.getenv("SF_HUDI_PROFILER_LIBRARY"));
      command = type.getMethod("execute", String.class);
    }
    Path output = Path.of(DIRECTORY).resolve(name + ".jfr").toAbsolutePath();
    Files.createDirectories(output.getParent());
    if (Files.exists(output)) throw new IllegalStateException("Profile already exists: " + output);
    command.invoke(
        profiler,
        "start,event=itimer,interval=2ms,threads,cstack=fp,file=" + output);
    return () -> command.invoke(profiler, "stop");
  }

  private BenchmarkJobProfile() {}
}
