package org.skyflow.types;

import java.io.Serializable;

public class ReducedState implements Serializable {
    public Long ingestTime;
    public String icao24;
    public Long time_position;
    public boolean on_ground;
    public Float latitude;
    public Float longitude;
    public Float baro_altitude;
    public Float geo_altitude;
    public Float velocity;
    public Float true_track;
    public Float vertical_rate;

    public ReducedState() {}

    public ReducedState(StateVector sv) {
        this.ingestTime = sv.ingestTime;
        this.icao24 = sv.icao24;
        this.time_position = sv.time_position;
        this.on_ground = sv.on_ground;
        this.latitude = sv.latitude;
        this.longitude = sv.longitude;
        this.baro_altitude = sv.baro_altitude;
        this.geo_altitude = sv.geo_altitude;
        this.velocity = sv.velocity;
        this.true_track = sv.true_track;
        this.vertical_rate = sv.vertical_rate;
    }
}
