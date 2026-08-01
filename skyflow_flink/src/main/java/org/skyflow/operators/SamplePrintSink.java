package org.skyflow.operators;

import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.skyflow.operators.DetectGridTransitions.DensityEvent;

public class SamplePrintSink extends RichSinkFunction<DensityEvent> {

    private final int sampleSize;
    private long count = 0;

    public SamplePrintSink(int sampleSize) {
        this.sampleSize = sampleSize;
    }

    @Override
    public void invoke(DensityEvent value, Context context) throws Exception {
        if (count < sampleSize) {
            System.out.println("Sample Output: " + value.cell + " -> " + value.delta);
            count++;
        }
    }
}
