package org.skyflow.operators;

import org.apache.flink.api.connector.source.SourceSplit;

/**
 * Represents a single HTTP streaming split (work unit).
 * Since we have a single HTTP stream, there's only ever one split.
 */
public class HttpStreamingSplit implements SourceSplit {

    private final String url;
    private final double speed;
    private final double pollFrequency;

    public HttpStreamingSplit(String url, double speed, double pollFrequency) {
        this.url = url;
        this.speed = speed;
        this.pollFrequency = pollFrequency;
    }

    @Override
    public String splitId() {
        return "http-stream-0";
    }

    public String getUrl() {
        return url;
    }

    public double getSpeed() {
        return speed;
    }

    public double getPollFrequency() {
        return pollFrequency;
    }
}
