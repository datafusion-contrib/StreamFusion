/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package tech.streamfusion.maxcompute;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.flink.api.connector.source.SourceOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.odps.source.partition.PartitionEvent;
import org.apache.flink.odps.source.split.OdpsSourceSplit;
import tech.streamfusion.operator.ArrowBatch;

/** Retires all queued batches before confirming a switch to Alibaba's partition enumerator. */
final class MaxComputeLatestPartitionReader implements SourceReader<ArrowBatch, OdpsSourceSplit> {
  private final SourceReaderContext context;
  private final Supplier<SourceReader<ArrowBatch, OdpsSourceSplit>> readers;
  private final List<OdpsSourceSplit> restored = new ArrayList<>();
  private final Set<String> outputSplits = new HashSet<>();
  private SourceReader<ArrowBatch, OdpsSourceSplit> active;
  private ReaderOutput<ArrowBatch> output;
  private CompletableFuture<Void> available = new CompletableFuture<>();
  private CompletableFuture<Void> observed;
  private long epoch = -1;

  MaxComputeLatestPartitionReader(
      SourceReaderContext context, Supplier<SourceReader<ArrowBatch, OdpsSourceSplit>> readers) {
    this.context = context;
    this.readers = readers;
  }

  @Override
  public void start() {
    // Restored data waits for an epoch handshake with the enumerator.
  }

  @Override
  public InputStatus pollNext(ReaderOutput<ArrowBatch> downstream) throws Exception {
    if (active == null) return InputStatus.NOTHING_AVAILABLE;
    output = downstream;
    return active.pollNext(
        new ReaderOutput<ArrowBatch>() {
          @Override
          public void collect(ArrowBatch batch) {
            downstream.collect(batch);
          }

          @Override
          public void collect(ArrowBatch batch, long timestamp) {
            downstream.collect(batch, timestamp);
          }

          @Override
          public void emitWatermark(Watermark watermark) {
            downstream.emitWatermark(watermark);
          }

          @Override
          public void markIdle() {
            downstream.markIdle();
          }

          @Override
          public void markActive() {
            downstream.markActive();
          }

          @Override
          public SourceOutput<ArrowBatch> createOutputForSplit(String id) {
            outputSplits.add(id);
            return downstream.createOutputForSplit(id);
          }

          @Override
          public void releaseOutputForSplit(String id) {
            outputSplits.remove(id);
            downstream.releaseOutputForSplit(id);
          }
        });
  }

  @Override
  public CompletableFuture<Void> isAvailable() {
    if (available.isDone()) {
      available = new CompletableFuture<>();
      observed = null;
    }
    if (active != null) {
      var next = active.isAvailable();
      if (observed != next) {
        observed = next;
        var waiting = available;
        next.whenComplete((ignored, failure) -> {
          if (failure == null) waiting.complete(null);
          else waiting.completeExceptionally(failure);
        });
      }
    }
    return available;
  }

  @Override
  public void handleSourceEvents(SourceEvent event) {
    if (!(event instanceof PartitionEvent)) {
      throw new IllegalArgumentException("Unexpected MaxCompute partition event: " + event);
    }
    var change = (PartitionEvent) event;
    if (change.kind != PartitionEvent.Kind.SWITCH) return;
    if (change.epoch < epoch) {
      if (active == null) {
        throw new IllegalStateException(
            "MaxCompute reader checkpoint is newer than the enumerator");
      }
      return;
    }
    boolean switchReader = active == null || change.epoch != epoch;
    try {
      if (switchReader) {
        closeActive();
        epoch = change.epoch;
        active = readers.get();
        addCurrent(restored);
        restored.clear();
        // Flink can still be waiting on a future from the retired reader.
        available.complete(null);
      }
      context.sendSourceEventToCoordinator(new PartitionEvent(PartitionEvent.Kind.READY, epoch));
      if (switchReader) active.start();
    } catch (Exception failure) {
      throw new IllegalStateException("Switching MaxCompute partition readers", failure);
    }
  }

  @Override
  public void addSplits(List<OdpsSourceSplit> splits) {
    var data = new ArrayList<OdpsSourceSplit>();
    for (OdpsSourceSplit split : splits) {
      if (PartitionEvent.isMarker(split)) {
        if (active == null) epoch = Math.max(epoch, PartitionEvent.markerEpoch(split));
      } else {
        data.add(split);
      }
    }
    if (active == null) restored.addAll(data);
    else addCurrent(data);
  }

  private void addCurrent(List<OdpsSourceSplit> splits) {
    var selected = new ArrayList<OdpsSourceSplit>();
    String prefix = PartitionEvent.prefix(epoch);
    for (OdpsSourceSplit split : splits) {
      if (split.splitId().startsWith(prefix)) selected.add(split);
    }
    if (!selected.isEmpty()) active.addSplits(selected);
  }

  @Override
  public List<OdpsSourceSplit> snapshotState(long checkpointId) {
    var result = new ArrayList<>(active == null ? restored : active.snapshotState(checkpointId));
    result.add(PartitionEvent.marker(epoch));
    return result;
  }

  @Override
  public void notifyNoMoreSplits() {
    throw new IllegalStateException("Latest-partition MaxCompute source is unbounded");
  }

  @Override
  public void notifyCheckpointComplete(long checkpointId) throws Exception {
    if (active != null) active.notifyCheckpointComplete(checkpointId);
  }

  @Override
  public void pauseOrResumeSplits(Collection<String> pause, Collection<String> resume) {
    if (active != null) active.pauseOrResumeSplits(pause, resume);
  }

  @Override
  public void close() throws Exception {
    closeActive();
  }

  private void closeActive() throws Exception {
    if (active == null) return;
    var closing = active;
    active = null;
    try {
      closing.close();
    } finally {
      if (output != null) {
        for (String id : outputSplits) output.releaseOutputForSplit(id);
      }
      outputSplits.clear();
    }
  }
}
