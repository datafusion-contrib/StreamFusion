package tech.streamfusion.suite;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PaimonCompactionFixturesTest {
  @TempDir Path temporary;

  @Test
  void teardownWaitsForCancelledCompactionToFinishDeletingFiles() throws Exception {
    Path changelog = Files.createFile(temporary.resolve("changelog.parquet"));
    var release = new CountDownLatch(1);
    var compaction = new ThreadPoolExecutor(
        1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>()) {
      @Override
      public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        release.countDown();
        return super.awaitTermination(timeout, unit);
      }
    };
    var running = new CountDownLatch(1);
    var cancelled = new CountDownLatch(1);
    try {
      compaction.submit(() -> {
        running.countDown();
        try {
          release.await();
        } catch (InterruptedException expected) {
          cancelled.countDown();
          release.await();
        }
        Files.delete(changelog);
        return null;
      });
      assertTrue(running.await(5, TimeUnit.SECONDS));
      compaction.shutdownNow();
      assertTrue(cancelled.await(5, TimeUnit.SECONDS));
      assertTrue(Files.exists(changelog) && !compaction.isTerminated());
      PaimonCompactionFixtures.awaitOwnedCompaction(compaction);
      assertTrue(compaction.isTerminated());
      assertFalse(Files.exists(changelog));
    } finally {
      release.countDown();
      compaction.shutdown();
      assertTrue(compaction.awaitTermination(5, TimeUnit.SECONDS));
    }
  }
}
