package org.skyflow.operators;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.*;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.skyflow.types.StateVector;

public class ArrowFileSource extends RichParallelSourceFunction<StateVector> {

    private final String filePath;
    private volatile boolean isRunning = true;

    // Internal buffer: List of states batches, each batch has a timestamp and a list of vectors
    private transient List<States> loadedBatches;

    private static class States {

        long timestamp;
        List<StateVector> vectors;

        States(long timestamp, List<StateVector> vectors) {
            this.timestamp = timestamp;
            this.vectors = vectors;
        }
    }

    public ArrowFileSource(String filePath) {
        this.filePath = filePath;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters)
        throws Exception {
        super.open(parameters);

        if (getRuntimeContext().getIndexOfThisSubtask() != 0) {
            loadedBatches = new ArrayList<>();
            return;
        }

        loadedBatches = new ArrayList<>();
        File arrowFile = new File(filePath);
        if (!arrowFile.exists()) {
            throw new RuntimeException("Arrow file not found: " + filePath);
        }

        try (
            RootAllocator allocator = new RootAllocator();
            FileInputStream fileInputStream = new FileInputStream(arrowFile);
            ArrowStreamReader reader = new ArrowStreamReader(
                fileInputStream,
                allocator
            )
        ) {
            System.out.println("[" + java.time.Instant.now() 
                + "] Loading Arrow stream file: " + filePath
            );

            // Read all batches
            while (reader.loadNextBatch()) {
                VectorSchemaRoot root = reader.getVectorSchemaRoot();
                int rowCount = root.getRowCount();
                if (rowCount == 0) continue;

                List<StateVector> batchVectors = new ArrayList<>(rowCount);

                // get columns by name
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
                FieldVector timeCol = root.getVector("time"); // states timestamp

                FieldVector ongroundCol = root.getVector("onground");
                FieldVector spiCol = root.getVector("spi");

                long batchTime = 0;
                if (timeCol != null && rowCount > 0) {
                    int lastIndex = rowCount - 1;
                    if (timeCol instanceof BigIntVector) {
                        batchTime = ((BigIntVector) timeCol).get(lastIndex);
                    } else if (timeCol instanceof Float8Vector) {
                        batchTime = (long) ((Float8Vector) timeCol).get(
                            lastIndex
                        );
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
                    sv.position_source = 0; // ADSB

                    batchVectors.add(sv);
                }

                loadedBatches.add(new States(batchTime, batchVectors));
                root.clear();
            }
            System.out.println(
                "[" +
                    java.time.Instant.now() +
                    "] Loaded " +
                    loadedBatches.size() +
                    " batches."
            );
        } catch (IOException e) {
            throw new RuntimeException("Failed to read Arrow file", e);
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

    @Override
    public void run(SourceContext<StateVector> ctx) throws Exception {
        if (loadedBatches == null || loadedBatches.isEmpty()) {
            return; // Subtasks other than 0 or empty file
        }

        // Only one subtask will load and emit to avoid duplication (if multiple workers)
        if (getRuntimeContext().getIndexOfThisSubtask() != 0) {
            while (isRunning) {
                // Keep alive but don't emit
                Thread.sleep(10);
            }
            return;
        }

        // Replay
        for (States batch : loadedBatches) {
            if (!isRunning) break;
            long ts = batch.timestamp;
            for (StateVector sv : batch.vectors) {
                sv.ingestTime = System.nanoTime();
                ctx.collectWithTimestamp(sv, ts); // Using seconds
            }
        }
        // After emitting all data, stop the source
        isRunning = false;
    }

    @Override
    public void cancel() {
        isRunning = false;
    }
}
