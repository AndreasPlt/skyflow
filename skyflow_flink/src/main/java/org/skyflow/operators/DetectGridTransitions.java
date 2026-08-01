package org.skyflow.operators;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.skyflow.types.GridCell;
import org.skyflow.types.ReducedState;

public class DetectGridTransitions extends KeyedProcessFunction<String, ReducedState, DetectGridTransitions.DensityEvent> {

    // Store State and its Arrival Time (ingestion time)
    private transient ValueState<StateWithTime> lastState;
    private final float gridResolution;
    private final long ttlSeconds;
    private final boolean keepLanded;

    public static class DensityEvent {
        public GridCell cell;
        public int delta;
        public long timestamp;
        public Long ingestTime;

        public DensityEvent() {}
        public DensityEvent(GridCell cell, int delta, long timestamp, Long ingestTime) {
            this.cell = cell;
            this.delta = delta;
            this.timestamp = timestamp;
            this.ingestTime = ingestTime;
        }
        
        @Override
        public String toString() {
            return timestamp + "," + cell.row + "," + cell.col + "," + delta;
        }
    }

    // Internal wrapper for state + time
    public static class StateWithTime {
        public ReducedState state;
        public long arrivalTime;
        
        public StateWithTime() {}
        public StateWithTime(ReducedState state, long arrivalTime) {
            this.state = state;
            this.arrivalTime = arrivalTime;
        }
    }

    public DetectGridTransitions(float gridResolution, long ttlSeconds, boolean keepLanded) {
        this.gridResolution = gridResolution;
        this.ttlSeconds = ttlSeconds;
        this.keepLanded = keepLanded;
    }

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<StateWithTime> descriptor = new ValueStateDescriptor<>(
                "lastState", StateWithTime.class);
        lastState = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(ReducedState newState, Context ctx, Collector<DensityEvent> out) throws Exception {
        StateWithTime oldStateWrapper = lastState.value();
        ReducedState oldState = (oldStateWrapper != null) ? oldStateWrapper.state : null;
        long currentTimestamp = ctx.timestamp();
        
        // Airborne ONLY if (!on_ground AND vel > 70); on_ground can be false negative
        boolean isOnGround = true;
        if (!newState.on_ground && newState.velocity != null && newState.velocity > 70.0) {
            isOnGround = false;
        }

        GridCell newGrid = getGrid(newState);

        if (oldState == null) {
            if (!isOnGround || keepLanded) {  // Airspace Entry (or ground entry if keepLanded)
                out.collect(new DensityEvent(newGrid, 1, currentTimestamp, newState.ingestTime));
                updateState(newState, currentTimestamp, ctx);
            }
        } else {
            // If new time is null, we treat it as older/invalid compared to existing
            if (oldState.time_position != null && (newState.time_position == null || newState.time_position <= oldState.time_position)) {
                return;
            }

            if (isOnGround && !keepLanded) {  // Landing (only remove if not keeping landed)
                GridCell oldGrid = getGrid(oldState);
                out.collect(new DensityEvent(oldGrid, -1, currentTimestamp, newState.ingestTime));
                lastState.clear();
            } else {  // Transition (or landed but tracking continues)
                GridCell oldGrid = getGrid(oldState);
                if (!oldGrid.equals(newGrid)) {
                    out.collect(new DensityEvent(oldGrid, -1, currentTimestamp, null));
                    out.collect(new DensityEvent(newGrid, 1, currentTimestamp, newState.ingestTime));
                }
                updateState(newState, currentTimestamp, ctx);
            }
        }
    }

    private void updateState(ReducedState state, long timestamp, Context ctx) throws java.io.IOException {
        lastState.update(new StateWithTime(state, timestamp));
        // Register timer for expiry using STREAM timestamp
        ctx.timerService().registerEventTimeTimer(timestamp + ttlSeconds);
    }
    
    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<DensityEvent> out) throws Exception {
        StateWithTime wrapper = lastState.value();
        if (wrapper != null) {
            long expectedExpiry = wrapper.arrivalTime + ttlSeconds;
            // check if the timer corresponds to the expected expiry
            if (timestamp >= expectedExpiry) {
                GridCell grid = getGrid(wrapper.state);
                out.collect(new DensityEvent(grid, -1, timestamp, null));
                lastState.clear();
            }
        }
    }

    private GridCell getGrid(ReducedState s) {
        // Handle potential nulls safely (though filters upstream should catch them, better safe)
        float lat = s.latitude != null ? s.latitude : 0f;
        float lon = s.longitude != null ? s.longitude : 0f;
        int row = (int) Math.floor(lat / gridResolution);
        int col = (int) Math.floor(lon / gridResolution);
        return new GridCell(row, col);
    }
}

