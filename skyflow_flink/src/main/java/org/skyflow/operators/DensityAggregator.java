package org.skyflow.operators;

import org.HdrHistogram.Histogram;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.skyflow.operators.DetectGridTransitions.DensityEvent;
import org.skyflow.types.GridCell;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedWriter;
import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.util.Random;

public class DensityAggregator extends KeyedProcessFunction<GridCell, DensityEvent, DensityEvent> {
    private static final Logger LOG = LoggerFactory.getLogger(DensityAggregator.class);

    // Configuration (serializable)
    private final double latencySampleRate;
    private final String latencyOutputDir;

    // accumulated density of the cell (persistent)
    private transient ValueState<Integer> totalDensityState;

    // Deltas received for future timestamps, waiting for watermark (temporary buffer)
    private transient MapState<Long, Integer> pendingDeltasState;

    // Latency measurement (transient)
    private transient Histogram latencyHistogram;
    private transient Random rng;

    public DensityAggregator() {
        this(0.0, null);
    }

    public DensityAggregator(double latencySampleRate, String latencyOutputDir) {
        this.latencySampleRate = latencySampleRate;
        this.latencyOutputDir = latencyOutputDir;
    }

    @Override
    public void open(Configuration parameters) {
        totalDensityState = getRuntimeContext().getState(
            new ValueStateDescriptor<>("totalDensity", Integer.class)
        );
        pendingDeltasState = getRuntimeContext().getMapState(
            new MapStateDescriptor<>("pendingDeltas", Long.class, Integer.class)
        );

        if (latencySampleRate > 0) {
            // Histogram for latencies from 1 nanosecond to 10 seconds, with 3 significant figures
            latencyHistogram = new Histogram(1, 10_000_000_000L, 3);
            rng = new Random();
            LOG.info("Latency measurement enabled: sampleRate={}, outputDir={}", latencySampleRate, latencyOutputDir);
        }
    }

    @Override
    public void processElement(DensityEvent event, Context ctx, Collector<DensityEvent> out) throws Exception {
        // Measure latency if configured and ingestTime is available
        if (latencyHistogram != null && event.ingestTime != null) {
            // Probabilistic sampling
            if (latencySampleRate >= 1.0 || rng.nextDouble() < latencySampleRate) {
                long latencyNanos = System.nanoTime() - event.ingestTime;
                long latencyMicros = latencyNanos / 1000;
                if (latencyNanos > 0) {
                    latencyHistogram.recordValue(latencyMicros);
                }
            }
        }

        long timestamp = ctx.timestamp();

        // buffer the delta
        Integer currentDelta = pendingDeltasState.get(timestamp);
        if (currentDelta == null) {  // notify only if no delta yet for this timestamp
            currentDelta = 0;
            ctx.timerService().registerEventTimeTimer(timestamp);
        }
        pendingDeltasState.put(timestamp, currentDelta + event.delta);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<DensityEvent> out) throws Exception {
        // get the accumulated delta for this timestamp
        Integer delta = pendingDeltasState.get(timestamp);
        pendingDeltasState.remove(timestamp);

        if (delta == null || delta == 0) {
            return;
        }

        // update persistent total density
        Integer currentTotal = totalDensityState.value();
        if (currentTotal == null) {
            currentTotal = 0;
        }

        int newTotal = currentTotal + delta;

        // emit NEW state
        out.collect(new DensityEvent(ctx.getCurrentKey(), newTotal, timestamp, null));

        // update/clear state
        if (newTotal <= 0) {
            totalDensityState.clear();
        } else {
            totalDensityState.update(newTotal);
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
        if (latencyHistogram != null && latencyHistogram.getTotalCount() > 0) {
            int workerIdx = getRuntimeContext().getIndexOfThisSubtask();
            LOG.info(
                "Latency Histogram (worker {}): {} samples, P50: {} us, P90: {} us, P99: {} us, P99.9: {} us, Max: {} us",
                workerIdx,
                latencyHistogram.getTotalCount(),
                latencyHistogram.getValueAtPercentile(50.0),
                latencyHistogram.getValueAtPercentile(90.0),
                latencyHistogram.getValueAtPercentile(99.0),
                latencyHistogram.getValueAtPercentile(99.9),
                latencyHistogram.getMaxValue()
            );

            // Write raw latencies to file if output dir is specified
            if (latencyOutputDir != null && !latencyOutputDir.isEmpty()) {
                File outDir = new File(latencyOutputDir);
                if (!outDir.exists()) {
                    outDir.mkdirs();
                }

                String filename = latencyOutputDir + "/latencies_worker_" + workerIdx + ".csv";
                try (BufferedWriter writer = new BufferedWriter(new FileWriter(filename))) {
                    writer.write("latency,count\n");
                    for (var v : latencyHistogram.recordedValues()) {
                        long latency = v.getValueIteratedTo();
                        long count = v.getCountAtValueIteratedTo();
                        writer.write(latency + "," + count + "\n");
                    }
                    LOG.info("Latencies for worker {} written to: {}", workerIdx, filename);
                } catch (IOException e) {
                    LOG.error("Failed to write latency file for worker {}", workerIdx, e);
                }
            }
        }
    }
}