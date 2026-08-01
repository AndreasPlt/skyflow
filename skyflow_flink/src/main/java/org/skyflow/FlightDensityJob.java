package org.skyflow;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.accumulators.LongCounter;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.skyflow.config.SkyflowConfig;
import org.skyflow.operators.DensityAggregator;
import org.skyflow.operators.DetectGridTransitions;
import org.skyflow.operators.DetectGridTransitions.DensityEvent;
import org.skyflow.operators.HttpStreamingSource;
import org.skyflow.operators.ArrowFileSource;
import org.skyflow.operators.ParallelArrowFileSource;
import org.skyflow.types.GridCell;
import org.skyflow.types.ReducedState;
import org.skyflow.types.StateVector;
import picocli.CommandLine.ParameterException;

public class FlightDensityJob {

    public static void main(String[] args) throws Exception {
        // Parse configuration
        SkyflowConfig config;
        try {
            config = SkyflowConfig.parse(args);
            if (config == null) {
                // Help or version was requested and displayed
                return;
            }
        } catch (ParameterException e) {
            System.exit(1);
            return;
        }

        // Print configuration summary
        config.printSummary();
        for (int i=0; i < config.nRepeat; i++) {     
            System.out.println("Iteration: " + i + "/" + config.nRepeat);
            final StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();
    
            // Optimize for benchmark
            env.getConfig().enableObjectReuse();
    
            // Set parallelism if specified (0 = auto/CPU cores)
            if (config.parallelism > 0) {
                env.setParallelism(config.parallelism);
            }
    
            // Create source based on configuration
            DataStream<StateVector> sourceStream;
            if (config.isFileSource()) {
                String sourceName = config.isParallelSource()
                    ? "Parallel File Source (in-memory)"
                    : "File Source (in-memory)";
                
                sourceStream = env
                    .addSource(config.isParallelSource()
                        ? new ParallelArrowFileSource(config.getFilePath())
                        : new ArrowFileSource(config.getFilePath()))
                    .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<StateVector>forMonotonousTimestamps()
                            .withTimestampAssigner((event, timestamp) -> timestamp)
                    )
                    .name(sourceName);
            } else {
                SkyflowConfig.HttpSource httpConfig = config.getHttpSource();
                sourceStream = env.fromSource(
                    new HttpStreamingSource(
                        httpConfig.httpUrl,
                        httpConfig.speed,
                        httpConfig.pollFrequency
                    ),
                    WatermarkStrategy.<
                            StateVector
                        >forMonotonousTimestamps().withTimestampAssigner(
                        (event, timestamp) -> timestamp
                    ),
                    "HTTP Source (" + httpConfig.clientType + ")"
                );
            }
            
    
            
            // Add record counter if throughput measurement is enabled
            if (config.measureThroughput) {
                sourceStream = sourceStream
                    .map(
                        new RichMapFunction<StateVector, StateVector>() {
                            private LongCounter counter;
    
                            @Override
                            public void open(Configuration parameters) {
                                this.counter = getRuntimeContext().getLongCounter(
                                    "records-processed"
                                );
                            }
    
                            @Override
                            public StateVector map(StateVector value) {
                                counter.add(1);
                                return value;
                            }
                        }
                    )
                    .name("Record Counter");
            }
    
            // Build the density pipeline
            DataStream<DensityEvent> densityStream = sourceStream
                .map(ReducedState::new)
                .name("Map -> ReducedState")
                .filter(s -> s.latitude != null && s.longitude != null)
                .name("Filter Null Coordinates")
                .keyBy(
                    new KeySelector<ReducedState, String>() {
                        @Override
                        public String getKey(ReducedState value) {
                            return value.icao24;
                        }
                    }
                )
                .process(
                    new DetectGridTransitions(
                        config.gridResolution,
                        config.ttlSeconds,
                        config.keepLanded
                    )
                )
                .name("Detect Grid Transitions")
                .keyBy(
                    new KeySelector<DensityEvent, GridCell>() {
                        @Override
                        public GridCell getKey(DensityEvent value) {
                            return value.cell;
                        }
                    }
                )
                .process(new DensityAggregator(
                    config.measureLatencies ? config.latencySampleRate : 0.0,
                    config.measureLatencies ? config.latencyOutputDir : null
                ))
                .name("Density Aggregator");
    
            // Create sink based on configuration
            if (!config.noopSink) {
                StreamingFileSink<DensityEvent> fileSink =
                    StreamingFileSink.forRowFormat(
                        new Path(config.outputPath),
                        new SimpleStringEncoder<DensityEvent>("UTF-8")
                    ).build();
                densityStream.addSink(fileSink).name("File Sink");
            } else {
                densityStream
                    .addSink(
                        new DiscardingSink<DensityEvent>()
                    )
                    .name("No-op Sink");
            }
    
            // Execute and optionally measure runtime
            JobExecutionResult result;
            long startTime = System.currentTimeMillis();
            result = env.execute("SkyFlow Flight Density Analysis");
            long endTime = System.currentTimeMillis();
            System.out.println(
                "[" + java.time.Instant.now() + "] Finished Flink execution."
            );
            if (config.measureThroughput) {
                // Get metrics
                long netRuntime = result.getNetRuntime();
                Long recordsProcessed = result.getAccumulatorResult(
                    "records-processed"
                );
    
                // Print detailed metrics
                System.out.println("\n=== Detailed Performance Metrics ===");
                System.out.println("Job ID: " + result.getJobID());
                System.out.println("Records Processed: " + recordsProcessed);
                System.out.println("Flink Net Runtime: " + netRuntime + " ms");
                System.out.println(
                    "Total Runtime: " + (endTime - startTime) + " ms"
                );
    
                if (recordsProcessed != null && netRuntime > 0) {
                    double throughput = (recordsProcessed * 1000.0) / netRuntime;
                    System.out.println(
                        "Throughput: " +
                            String.format("%.2f", throughput) +
                            " records/sec"
                    );
                }
    
                System.out.println("===========================\n");
            } else {
                System.out.println("\n=== Performance Metrics ===");
                System.out.println(
                    "Flink Net Runtime: " + result.getNetRuntime() + " ms"
                );
                System.out.println(
                    "Total Runtime: " + (endTime - startTime) + " ms"
                );
            }
        }
    }
}