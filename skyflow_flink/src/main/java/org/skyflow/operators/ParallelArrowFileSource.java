package org.skyflow.operators;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.skyflow.types.StateVector;

/**
 * Parallel Arrow file source that shares loaded data across subtasks.
 * Each subtask processes batches at indices: subtaskIndex, subtaskIndex + numSubtasks, ...
 * Data is loaded once and stored in a static holder to avoid memory duplication.
 */
public class ParallelArrowFileSource extends RichParallelSourceFunction<StateVector> {

    private final String filePath;
    private volatile boolean isRunning = true;

    // Static shared data holder - shared across all subtasks in the same JVM
    private static final Object LOCK = new Object();
    private static volatile List<SharedBatch> sharedBatches = null;
    private static volatile String loadedFilePath = null;
    private static final AtomicBoolean loadingInProgress = new AtomicBoolean(false);
    private static volatile CountDownLatch loadingLatch = null;

    private static class SharedBatch {
        final long timestamp;
        final List<StateVector> vectors;

        SharedBatch(long timestamp, List<StateVector> vectors) {
            this.timestamp = timestamp;
            this.vectors = vectors;
        }
    }

    public ParallelArrowFileSource(String filePath) {
        this.filePath = filePath;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        super.open(parameters);
        ensureDataLoaded();
    }

    /**
     * Ensures data is loaded exactly once across all subtasks.
     * Uses double-checked locking with a CountDownLatch for coordination.
     */
    private void ensureDataLoaded() throws Exception {
        // Fast path: data already loaded for this file
        if (sharedBatches != null && filePath.equals(loadedFilePath)) {
            return;
        }

        synchronized (LOCK) {
            // Double-check after acquiring lock
            if (sharedBatches != null && filePath.equals(loadedFilePath)) {
                return;
            }

            // If different file, reset state
            if (loadedFilePath != null && !filePath.equals(loadedFilePath)) {
                sharedBatches = null;
                loadedFilePath = null;
            }

            // First thread to get here starts loading
            if (loadingInProgress.compareAndSet(false, true)) {
                loadingLatch = new CountDownLatch(1);
                try {
                    loadArrowFile();
                    loadedFilePath = filePath;
                } finally {
                    loadingLatch.countDown();
                }
            }
        }

        // Wait for loading to complete if another thread is loading
        if (loadingLatch != null) {
            loadingLatch.await();
        }
    }

    private void loadArrowFile() throws Exception {
        List<SharedBatch> batches = new ArrayList<>();
        File arrowFile = new File(filePath);
        if (!arrowFile.exists()) {
            throw new RuntimeException("Arrow file not found: " + filePath);
        }

        int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();
        try (
            RootAllocator allocator = new RootAllocator();
            FileInputStream fileInputStream = new FileInputStream(arrowFile);
            ArrowStreamReader reader = new ArrowStreamReader(fileInputStream, allocator)
        ) {
            System.out.println("[" + java.time.Instant.now()
                + "] Subtask " + subtaskIndex + " loading Arrow file: " + filePath);

            while (reader.loadNextBatch()) {
                VectorSchemaRoot root = reader.getVectorSchemaRoot();
                int rowCount = root.getRowCount();
                if (rowCount == 0) continue;

                List<StateVector> batchVectors = new ArrayList<>(rowCount);

                FieldVector icaoCol = root.getVector("icao24");
                FieldVector callsignCol = root.getVector("callsign");
                FieldVector squawkCol = root.getVector("squawk");
                FieldVector latCol = root.getVector("lat");
                FieldVector lonCol = root.getVector("lon");
                FieldVector velocityCol = root.getVector("velocity");
                FieldVector headingCol = root.getVector("heading");
                FieldVector vertrateCol = root.getVector("vertrate");
                FieldVector baroCol = root.getVector("baroaltitude");
                FieldVector geoCol = root.getVector("geoaltitude");
                FieldVector lastposCol = root.getVector("lastposupdate");
                FieldVector lastcontactCol = root.getVector("lastcontact");
                FieldVector timeCol = root.getVector("time");
                FieldVector ongroundCol = root.getVector("onground");
                FieldVector spiCol = root.getVector("spi");

                long batchTime = 0;
                if (timeCol != null && rowCount > 0) {
                    int lastIndex = rowCount - 1;
                    if (timeCol instanceof BigIntVector) {
                        batchTime = ((BigIntVector) timeCol).get(lastIndex);
                    } else if (timeCol instanceof Float8Vector) {
                        batchTime = (long) ((Float8Vector) timeCol).get(lastIndex);
                    }
                }

                for (int i = 0; i < rowCount; i++) {
                    StateVector sv = new StateVector();
                    sv.icao24 = getString(icaoCol, i);
                    sv.callsign = getString(callsignCol, i);
                    sv.squawk = getString(squawkCol, i);
                    sv.latitude = getFloat(latCol, i);
                    sv.longitude = getFloat(lonCol, i);
                    sv.velocity = getFloat(velocityCol, i);
                    sv.true_track = getFloat(headingCol, i);
                    sv.vertical_rate = getFloat(vertrateCol, i);
                    sv.baro_altitude = getFloat(baroCol, i);
                    sv.geo_altitude = getFloat(geoCol, i);
                    sv.time_position = getLong(lastposCol, i);
                    Long lastContact = getLong(lastcontactCol, i);
                    sv.last_contact = lastContact != null ? lastContact : 0;
                    Boolean og = getBool(ongroundCol, i);
                    sv.on_ground = og != null ? og : false;
                    Boolean spi = getBool(spiCol, i);
                    sv.spi = spi != null ? spi : false;
                    sv.origin_country = "Unknown";
                    sv.position_source = 0;
                    batchVectors.add(sv);
                }

                batches.add(new SharedBatch(batchTime, batchVectors));
                root.clear();
            }

            System.out.println("[" + java.time.Instant.now()
                + "] Loaded " + batches.size() + " batches into shared memory.");
        } catch (IOException e) {
            throw new RuntimeException("Failed to read Arrow file", e);
        }

        sharedBatches = batches;
    }

    @Override
    public void run(SourceContext<StateVector> ctx) throws Exception {
        if (sharedBatches == null || sharedBatches.isEmpty()) {
            return;
        }

        int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();
        int numSubtasks = getRuntimeContext().getNumberOfParallelSubtasks();

        // Each subtask processes batches at indices: subtaskIndex, subtaskIndex + numSubtasks, ...
        int batchIdx = subtaskIndex;
        int totalBatches = sharedBatches.size();
        int processedBatches = 0;

        while (isRunning && batchIdx < totalBatches) {
            SharedBatch batch = sharedBatches.get(batchIdx);
            long ts = batch.timestamp;

            for (StateVector sv : batch.vectors) {
                // Clone to allow per-record mutation (ingestTime)
                StateVector clone = sv.clone();
                clone.ingestTime = System.nanoTime();
                ctx.collectWithTimestamp(clone, ts);
            }

            processedBatches++;
            batchIdx += numSubtasks;
        }

        System.out.println("[" + java.time.Instant.now()
            + "] Subtask " + subtaskIndex + "/" + numSubtasks
            + " processed " + processedBatches + " batches.");
    }

    @Override
    public void cancel() {
        isRunning = false;
    }

    // Static reset for testing or reloading different files
    public static void resetSharedData() {
        synchronized (LOCK) {
            sharedBatches = null;
            loadedFilePath = null;
            loadingInProgress.set(false);
            loadingLatch = null;
        }
    }

    private String getString(FieldVector vector, int index) {
        if (vector == null || vector.isNull(index)) return null;
        if (vector instanceof LargeVarCharVector) {
            byte[] bytes = ((LargeVarCharVector) vector).get(index);
            return new String(bytes, StandardCharsets.UTF_8);
        } else if (vector instanceof VarCharVector) {
            byte[] bytes = ((VarCharVector) vector).get(index);
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return vector.getObject(index).toString();
    }

    private Float getFloat(FieldVector vector, int index) {
        if (vector == null || vector.isNull(index)) return null;
        if (vector instanceof Float8Vector) {
            return (float) ((Float8Vector) vector).get(index);
        } else if (vector instanceof Float4Vector) {
            return ((Float4Vector) vector).get(index);
        }
        Number n = (Number) vector.getObject(index);
        return n.floatValue();
    }

    private Long getLong(FieldVector vector, int index) {
        if (vector == null || vector.isNull(index)) return null;
        if (vector instanceof BigIntVector) {
            return ((BigIntVector) vector).get(index);
        } else if (vector instanceof Float8Vector) {
            return (long) ((Float8Vector) vector).get(index);
        }
        Number n = (Number) vector.getObject(index);
        return n.longValue();
    }

    private Boolean getBool(FieldVector vector, int index) {
        if (vector == null || vector.isNull(index)) return null;
        if (vector instanceof BitVector) {
            return ((BitVector) vector).get(index) == 1;
        }
        return Boolean.parseBoolean(vector.getObject(index).toString());
    }
}
