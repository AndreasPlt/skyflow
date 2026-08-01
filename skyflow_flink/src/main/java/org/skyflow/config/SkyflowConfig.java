package org.skyflow.config;

import picocli.CommandLine;
import picocli.CommandLine.*;

/**
 * Configuration for SkyFlow Flink application.
 * Uses picocli for command-line argument parsing with validation.
 */
@Command(name = "skyflow-flink", version = "0.1.0",
         description = "Apache Flink implementation of SkyFlow flight data analytics",
         mixinStandardHelpOptions = true)
public class SkyflowConfig {

    // Core config
    @Option(names = {"--n-repeat"}, defaultValue = "6",
            description = "Number of times to repeat the job (default: ${DEFAULT-VALUE})")
    public int nRepeat;

    @Option(names = {"--grid-resolution"}, defaultValue = "0.1",
            description = "Spatial grid resolution in degrees (default: ${DEFAULT-VALUE})")
    public float gridResolution;

    @Option(names = {"--ttl"}, defaultValue = "20",
            description = "Time-to-live in seconds for aircraft state (default: ${DEFAULT-VALUE})")
    public long ttlSeconds;

    @Option(names = {"--output-path"}, defaultValue = "output",
            description = "Output directory path (default: ${DEFAULT-VALUE})")
    public String outputPath;

    @Option(names = {"--sink-noop"}, defaultValue = "false",
            description = "Disable output for benchmarking (default: ${DEFAULT-VALUE})")
    public boolean noopSink;

    @Option(names = {"--measure-throughput"}, defaultValue = "false",
            description = "Enable detailed performance metrics (default: ${DEFAULT-VALUE})")
    public boolean measureThroughput;

    @Option(names = {"--measure-latencies"}, defaultValue = "false",
            description = "Enable latency measurement with probabilistic sampling (default: ${DEFAULT-VALUE})")
    public boolean measureLatencies;

    @Option(names = {"--latency-sample-rate"}, defaultValue = "0.001",
            description = "Latency sampling probability (0.0 to 1.0) (default: ${DEFAULT-VALUE})")
    public double latencySampleRate;

    @Option(names = {"--latency-output-dir"}, defaultValue = "output/latencies",
            description = "Directory for latency output files (default: ${DEFAULT-VALUE})")
    public String latencyOutputDir;

    @Option(names = {"-p", "--parallelism"}, defaultValue = "0",
            description = "Parallelism level, 0 = auto/CPU cores (default: ${DEFAULT-VALUE})")
    public int parallelism;

    @Option(names = {"--keep-landed"}, defaultValue = "false",
            description = "Keep landed flights in grid instead of removing them (default: ${DEFAULT-VALUE})")
    public boolean keepLanded;

    // Mutually exclusive source config

    @ArgGroup(exclusive = true, multiplicity = "1",
              heading = "%nSource Configuration (choose one):%n")
    public SourceGroup source;

    public static class SourceGroup {
        @ArgGroup(exclusive = false,
                  heading = "%nFile Source:%n")
        public FileSource fileSource;

        @ArgGroup(exclusive = false,
                  heading = "%nHTTP Source:%n")
        public HttpSource httpSource;
    }

    public static class FileSource {
        @Option(names = {"--file-path"}, required = true,
                description = "Path to Arrow file for ingestion")
        public String filePath;

        @Option(names = {"--parallel-source"}, defaultValue = "false",
                description = "Use parallel file source (batch-level partitioning across workers)")
        public boolean parallelSource;
    }

    public static class HttpSource {
        @Option(names = {"--http-url"}, required = true,
                description = "HTTP URL for streaming data ingestion")
        public String httpUrl;

        @Option(names = {"--speed"}, defaultValue = "1.0",
                description = "Replay speed multiplier (1.0 = real-time) (default: ${DEFAULT-VALUE})")
        public double speed;

        @Option(names = {"--poll-frequency"}, defaultValue = "1.0",
                description = "HTTP polling frequency in Hz (default: ${DEFAULT-VALUE})")
        public double pollFrequency;

        @Option(names = {"--client-type"}, defaultValue = "STREAMING",
                description = "HTTP client type: ${COMPLETION-CANDIDATES} (default: ${DEFAULT-VALUE})")
        public HttpClientType clientType;
    }

    public enum HttpClientType {
        POLLING,
        STREAMING
    }

    // Helper methods

    /**
     * Check if file source is configured.
     */
    public boolean isFileSource() {
        return source != null && source.fileSource != null;
    }

    /**
     * Check if HTTP source is configured.
     */
    public boolean isHttpSource() {
        return source != null && source.httpSource != null;
    }

    /**
     * Get file path (only valid if isFileSource() returns true).
     */
    public String getFilePath() {
        if (!isFileSource()) {
            throw new IllegalStateException("File source not configured");
        }
        return source.fileSource.filePath;
    }

    /**
     * Check if parallel file source is enabled.
     */
    public boolean isParallelSource() {
        return isFileSource() && source.fileSource.parallelSource;
    }

    /**
     * Get HTTP source configuration (only valid if isHttpSource() returns true).
     */
    public HttpSource getHttpSource() {
        if (!isHttpSource()) {
            throw new IllegalStateException("HTTP source not configured");
        }
        return source.httpSource;
    }

    /**
     * Parse command-line arguments and return validated configuration.
     *
     * @param args Command-line arguments
     * @return Validated configuration object, or null if help/version was requested
     * @throws ParameterException if arguments are invalid
     */
    public static SkyflowConfig parse(String[] args) {
        SkyflowConfig config = new SkyflowConfig();
        CommandLine cmd = new CommandLine(config);

        try {
            CommandLine.ParseResult parseResult = cmd.parseArgs(args);

            // Check if help or version was requested
            if (cmd.isUsageHelpRequested()) {
                cmd.usage(cmd.getOut());
                return null;
            }
            if (cmd.isVersionHelpRequested()) {
                cmd.printVersionHelp(cmd.getOut());
                return null;
            }

            // Additional validation
            if (config.nRepeat <= 0) {
                throw new ParameterException(cmd,
                    "Invalid value for --n-repeat: must be positive");
            }
            
            if (config.gridResolution <= 0) {
                throw new ParameterException(cmd,
                    "Invalid value for --grid-resolution: must be positive");
            }
            if (config.ttlSeconds <= 0) {
                throw new ParameterException(cmd,
                    "Invalid value for --ttl: must be positive");
            }
            if (config.parallelism < 0) {
                throw new ParameterException(cmd,
                    "Invalid value for --parallelism: must be non-negative");
            }

            return config;

        } catch (ParameterException e) {
            cmd.getErr().println(e.getMessage());
            cmd.usage(cmd.getOut());
            throw e;
        }
    }

    /**
     * Print configuration summary to console.
     */
    public void printSummary() {
        System.out.println("=== SkyFlow Flink Configuration ===");
        System.out.println("Number of Repeats: " + nRepeat);
        System.out.println("Grid Resolution: " + gridResolution + " degrees");
        System.out.println("TTL: " + ttlSeconds + " seconds");
        System.out.println("Output Path: " + outputPath);
        System.out.println("No-op Sink: " + noopSink);
        System.out.println("Measure Throughput: " + measureThroughput);
        System.out.println("Parallelism: " + (parallelism == 0 ? "auto" : parallelism));
        System.out.println("Keep Landed: " + keepLanded);

        if (measureLatencies) {
            System.out.println("Measure Latencies: " + measureLatencies);
            System.out.println("  Sample Rate: " + latencySampleRate);
            System.out.println("  Output Dir: " + latencyOutputDir);
        }

        if (isFileSource()) {
            System.out.println("Source Type: FILE" + (isParallelSource() ? " (parallel)" : ""));
            System.out.println("  File Path: " + source.fileSource.filePath);
        } else if (isHttpSource()) {
            System.out.println("Source Type: HTTP");
            System.out.println("  HTTP URL: " + source.httpSource.httpUrl);
            System.out.println("  Speed: " + source.httpSource.speed + "x");
            System.out.println("  Poll Frequency: " + source.httpSource.pollFrequency + " Hz");
            System.out.println("  Client Type: " + source.httpSource.clientType);
        }
        System.out.println("===================================");
    }
}
