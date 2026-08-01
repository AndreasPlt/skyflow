package org.skyflow.types;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;

import java.io.Serializable;
import java.util.List;

@JsonFormat(shape = JsonFormat.Shape.ARRAY)
@JsonPropertyOrder({
    "icao24", "callsign", "origin_country", "time_position", "last_contact",
    "longitude", "latitude", "baro_altitude", "on_ground", "velocity",
    "true_track", "vertical_rate", "sensors", "geo_altitude", "squawk",
    "spi", "position_source", "category"
})
public class StateVector implements Serializable, Cloneable {
    public Long ingestTime;
    public String icao24;
    public String callsign;
    public String origin_country;
    public Long time_position;
    public long last_contact;
    public Float longitude;
    public Float latitude;
    public Float baro_altitude;
    public boolean on_ground;
    public Float velocity;
    public Float true_track;
    public Float vertical_rate;
    public List<Long> sensors;
    public Float geo_altitude;
    public String squawk;
    public boolean spi;
    public int position_source;
    public int category;

    public StateVector() {}

    @Override
    public StateVector clone() {
        try {
            StateVector copy = (StateVector) super.clone();
            // sensors list is shallow-copied; deep copy if needed
            if (this.sensors != null) {
                copy.sensors = new java.util.ArrayList<>(this.sensors);
            }
            return copy;
        } catch (CloneNotSupportedException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public String toString() {
        return "StateVector{"
                + "icao24='" + icao24 + "'\''" +
                ", time=" + time_position +
                ", lat=" + latitude +
                ", lon=" + longitude +
                '}';
    }
}
