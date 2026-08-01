package org.skyflow.operators;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.core.io.InputStatus;
import org.skyflow.types.States;
import org.skyflow.types.StateVector;

import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

/**
 * SourceReader that runs the HTTP client in a background thread
 * and provides non-blocking pollNext() for Flink's scheduler.
 */
public class HttpStreamingSourceReader implements SourceReader<StateVector, HttpStreamingSplit> {

    private static final int QUEUE_CAPACITY = 1024;

    private final SourceReaderContext context;
    private final BlockingQueue<States> queue;
    private final AtomicReference<Exception> httpThreadException;

    private volatile boolean isRunning = true;
    private volatile boolean noMoreSplits = false;
    private volatile boolean finished = false; // Flag to signal completion
    private Thread httpThread;
    private HttpStreamingSplit currentSplit;
    private InputStream currentStream;
    private CompletableFuture<Void> availabilityFuture;

    public HttpStreamingSourceReader(SourceReaderContext context) {
        this.context = context;
        this.queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
        this.httpThreadException = new AtomicReference<>();
        this.availabilityFuture = new CompletableFuture<>();
    }

    @Override
    public void start() {
        // Nothing to do here; we start when we receive a split
    }

    @Override
    public InputStatus pollNext(ReaderOutput<StateVector> output) throws Exception {
        // Check if HTTP thread failed
        Exception ex = httpThreadException.get();
        if (ex != null) {
            throw ex;
        }

        if (finished) {
            return InputStatus.END_OF_INPUT;
        }

        // Poll from queue (non-blocking)
        States states = queue.poll();
        if (states != null && states.states != null) {
            for (StateVector vector : states.states) {
                if (vector != null) {
                    if (vector.ingestTime == null) {
                        vector.ingestTime = System.nanoTime();
                    }
                    output.collect(vector, states.time);
                }
            }
            return InputStatus.MORE_AVAILABLE;
        }

        return InputStatus.NOTHING_AVAILABLE;
    }

    @Override
    public CompletableFuture<Void> isAvailable() {
        // If data is in the queue, we are immediately available.
        if (!queue.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }

        // If the queue is empty, check the definitive termination condition.
        final boolean httpFetcherDone = httpThread != null && !httpThread.isAlive();
        if (noMoreSplits && httpFetcherDone) {
            // Set the flag and return a completed future to trigger the final pollNext.
            finished = true;
            return CompletableFuture.completedFuture(null);
        }

        // Otherwise, return the future that the fetcher thread will complete.
        return availabilityFuture;
    }

    @Override
    public void addSplits(List<HttpStreamingSplit> splits) {
        if (splits.isEmpty()) {
            return;
        }

        // We only support one split
        if (currentSplit != null) {
            throw new IllegalStateException("HttpStreamingSourceReader only supports one split");
        }

        currentSplit = splits.get(0);
        startHttpThread(currentSplit);
    }

    @Override
    public void notifyNoMoreSplits() {
        noMoreSplits = true;
        // Wake up reader to check end condition
        availabilityFuture.complete(null);
    }

    @Override
    public List<HttpStreamingSplit> snapshotState(long checkpointId) {
        // Return current split as state
        List<HttpStreamingSplit> state = new ArrayList<>();
        if (currentSplit != null) {
            state.add(currentSplit);
        }
        return state;
    }

    @Override
    public void close() throws Exception {
        isRunning = false;

        if (currentStream != null) {
            try {
                currentStream.close();
            } catch (Exception e) {
                // ignore
            }
        }

        if (httpThread != null) {
            httpThread.interrupt();
            httpThread.join(5000);
        }
    }

    private void startHttpThread(HttpStreamingSplit split) {
        httpThread = new Thread(() -> {
            try {
                runHttpClient(split);
            } catch (Exception e) {
                if (isRunning) {
                    httpThreadException.set(e);
                    availabilityFuture.complete(null); // Wake up reader to see error
                }
            }
        }, "http-streaming-client");
        httpThread.start();
    }

    private void runHttpClient(HttpStreamingSplit split) throws Exception {
        HttpClient client = HttpClient.newHttpClient();

        String query = String.format("speed=%.2f&frequency=%.2f", split.getSpeed(), split.getPollFrequency());
        String fullUrl = split.getUrl() + (split.getUrl().contains("?") ? "&" : "?") + query;

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(fullUrl))
                .GET()
                .build();

        System.out.println("[HTTP Thread] Connecting to: " + fullUrl);

        HttpResponse<InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());

        if (response.statusCode() != 200) {
            throw new RuntimeException("Failed to connect. HTTP Status: " + response.statusCode());
        }

        currentStream = response.body();
        BufferedReader reader = new BufferedReader(new InputStreamReader(currentStream, StandardCharsets.UTF_8));
        ObjectMapper mapper = new ObjectMapper();
        mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

        String line;
        while (isRunning && (line = reader.readLine()) != null) {
            if (line.trim().isEmpty()) {
                continue;
            }
            try {
                States states = mapper.readValue(line, States.class);
                if (states != null && states.states != null) {
                    queue.put(states);
                    availabilityFuture.complete(null);
                }
            } catch (Exception e) {
                System.err.println("[HTTP Thread] Error parsing record: " + e.getMessage());
            }
        }

        System.out.println("[HTTP Thread] Stream ended");
        availabilityFuture.complete(null);
    }
}
