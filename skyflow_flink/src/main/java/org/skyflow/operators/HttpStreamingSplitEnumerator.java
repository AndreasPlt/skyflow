package org.skyflow.operators;

import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.List;

/**
 * Split enumerator for HTTP streaming source.
 * Since we have a single HTTP stream, this simply assigns one split to subtask 0.
 */
public class HttpStreamingSplitEnumerator implements SplitEnumerator<HttpStreamingSplit, HttpStreamingSourceEnumeratorState> {

    private final SplitEnumeratorContext<HttpStreamingSplit> context;
    private final String url;
    private final double speed;
    private final double pollFrequency;

    private boolean splitAssigned = false;

    public HttpStreamingSplitEnumerator(
            SplitEnumeratorContext<HttpStreamingSplit> context,
            String url,
            double speed,
            double pollFrequency,
            HttpStreamingSourceEnumeratorState checkpoint) {
        this.context = context;
        this.url = url;
        this.speed = speed;
        this.pollFrequency = pollFrequency;

        if (checkpoint != null) {
            this.splitAssigned = checkpoint.isSplitAssigned();
        }
    }

    @Override
    public void start() {
        // Nothing to do
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        // We use push-based split assignment, so this shouldn't be called
    }

    @Override
    public void addSplitsBack(List<HttpStreamingSplit> splits, int subtaskId) {
        // If a reader fails and returns its split, we mark it as unassigned
        if (!splits.isEmpty()) {
            splitAssigned = false;
        }
    }

    @Override
    public void addReader(int subtaskId) {
        // Assign split to subtask 0 only (single stream)
        if (subtaskId == 0 && !splitAssigned) {
            HttpStreamingSplit split = new HttpStreamingSplit(url, speed, pollFrequency);
            context.assignSplit(split, subtaskId);
            splitAssigned = true;
            System.out.println("[Enumerator] Assigned split to subtask " + subtaskId);
            // After assigning the single split, we must signal that there are no more.
            context.signalNoMoreSplits(subtaskId);
        } else if (subtaskId != 0) {
            // For any other reader that might connect, signal that there's no work for them.
            context.signalNoMoreSplits(subtaskId);
        }
    }

    @Override
    public HttpStreamingSourceEnumeratorState snapshotState(long checkpointId) throws Exception {
        return new HttpStreamingSourceEnumeratorState(splitAssigned);
    }

    @Override
    public void close() throws IOException {
        // Nothing to clean up
    }
}
