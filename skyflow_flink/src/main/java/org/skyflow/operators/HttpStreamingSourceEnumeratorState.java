package org.skyflow.operators;

import java.io.Serializable;

/**
 * Checkpoint state for the HttpStreamingSplitEnumerator.
 */
public class HttpStreamingSourceEnumeratorState implements Serializable {

    private static final long serialVersionUID = 1L;

    private final boolean splitAssigned;

    public HttpStreamingSourceEnumeratorState(boolean splitAssigned) {
        this.splitAssigned = splitAssigned;
    }

    public boolean isSplitAssigned() {
        return splitAssigned;
    }
}
