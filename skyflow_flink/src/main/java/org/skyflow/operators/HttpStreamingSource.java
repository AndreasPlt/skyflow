package org.skyflow.operators;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.skyflow.types.StateVector;

import java.io.*;

/**
 * FLIP-27 Source implementation for HTTP streaming.
 * Runs the HTTP client in a background thread with non-blocking pollNext().
 */
public class HttpStreamingSource implements Source<StateVector, HttpStreamingSplit, HttpStreamingSourceEnumeratorState> {

    private final String url;
    private final double speed;
    private final double pollFrequency;

    public HttpStreamingSource(String url, double speed, double pollFrequency) {
        this.url = url;
        this.speed = speed;
        this.pollFrequency = pollFrequency;
    }

    @Override
    public Boundedness getBoundedness() {
        // The mock API stream is finite, so the source is bounded.
        return Boundedness.BOUNDED;
    }

    @Override
    public SplitEnumerator<HttpStreamingSplit, HttpStreamingSourceEnumeratorState> createEnumerator(
            SplitEnumeratorContext<HttpStreamingSplit> context) {
        return new HttpStreamingSplitEnumerator(context, url, speed, pollFrequency, null);
    }

    @Override
    public SplitEnumerator<HttpStreamingSplit, HttpStreamingSourceEnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<HttpStreamingSplit> context,
            HttpStreamingSourceEnumeratorState checkpoint) {
        return new HttpStreamingSplitEnumerator(context, url, speed, pollFrequency, checkpoint);
    }

    @Override
    public SimpleVersionedSerializer<HttpStreamingSplit> getSplitSerializer() {
        return new HttpStreamingSplitSerializer();
    }

    @Override
    public SimpleVersionedSerializer<HttpStreamingSourceEnumeratorState> getEnumeratorCheckpointSerializer() {
        return new HttpStreamingEnumeratorStateSerializer();
    }

    @Override
    public SourceReader<StateVector, HttpStreamingSplit> createReader(SourceReaderContext context) {
        return new HttpStreamingSourceReader(context);
    }

    // --- Serializers ---

    private static class HttpStreamingSplitSerializer implements SimpleVersionedSerializer<HttpStreamingSplit> {

        private static final int VERSION = 1;

        @Override
        public int getVersion() {
            return VERSION;
        }

        @Override
        public byte[] serialize(HttpStreamingSplit split) throws IOException {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(baos);
            out.writeUTF(split.getUrl());
            out.writeDouble(split.getSpeed());
            out.writeDouble(split.getPollFrequency());
            out.flush();
            return baos.toByteArray();
        }

        @Override
        public HttpStreamingSplit deserialize(int version, byte[] serialized) throws IOException {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(serialized));
            String url = in.readUTF();
            double speed = in.readDouble();
            double pollFrequency = in.readDouble();
            return new HttpStreamingSplit(url, speed, pollFrequency);
        }
    }

    private static class HttpStreamingEnumeratorStateSerializer
            implements SimpleVersionedSerializer<HttpStreamingSourceEnumeratorState> {

        private static final int VERSION = 1;

        @Override
        public int getVersion() {
            return VERSION;
        }

        @Override
        public byte[] serialize(HttpStreamingSourceEnumeratorState state) throws IOException {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(baos);
            out.writeBoolean(state.isSplitAssigned());
            out.flush();
            return baos.toByteArray();
        }

        @Override
        public HttpStreamingSourceEnumeratorState deserialize(int version, byte[] serialized) throws IOException {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(serialized));
            boolean splitAssigned = in.readBoolean();
            return new HttpStreamingSourceEnumeratorState(splitAssigned);
        }
    }
}
