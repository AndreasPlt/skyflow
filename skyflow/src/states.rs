//! [taken and modified from https://docs.rs/opensky-network/latest/opensky_network/]

use std::fmt::Display;

use arrow::{
    array::{Array, AsArray},
    datatypes::{Float64Type, Int64Type},
    record_batch::RecordBatch,
};
use bytemuck::{Pod, Zeroable};
use heapless::String as HString;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value, from_value};

use crate::{error::BatchError, grid::GridCell};

fn deserialize_hex<'de, D>(deserializer: D) -> Result<u32, D::Error>
where
    D: Deserializer<'de>,
{
    let s: String = Deserialize::deserialize(deserializer)?;

    u32::from_str_radix(&s, 16)
        .map_err(|_| serde::de::Error::custom("expected valid hexadecimal number (0-9, a-f, A-F)"))
}

fn serialize_hex<S>(value: &u32, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    const HEX_CHARS: &[u8; 16] = b"0123456789ABCDEF";

    let mut buf = [0u8; 6];
    let val = *value;

    buf[0] = HEX_CHARS[((val >> 20) & 0xF) as usize];
    buf[1] = HEX_CHARS[((val >> 16) & 0xF) as usize];
    buf[2] = HEX_CHARS[((val >> 12) & 0xF) as usize];
    buf[3] = HEX_CHARS[((val >> 8) & 0xF) as usize];
    buf[4] = HEX_CHARS[((val >> 4) & 0xF) as usize];
    buf[5] = HEX_CHARS[(val & 0xF) as usize];

    let hex_str = unsafe { str::from_utf8_unchecked(&buf) };

    serializer.serialize_str(hex_str)
}

#[derive(Deserialize, Serialize, PartialEq, Eq, Hash, Clone, Copy, Debug, Pod, Zeroable)]
#[repr(C)]
pub struct IcaoAddr(
    #[serde(deserialize_with = "deserialize_hex", serialize_with = "serialize_hex")] u32,
);

impl From<u32> for IcaoAddr {
    fn from(value: u32) -> Self {
        Self(value)
    }
}

impl Display for IcaoAddr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:X}", self.0)
    }
}

// Represents something that has geo-spatial information (longitude, latitude)
pub trait Trackable {
    fn icao24(&self) -> IcaoAddr;
    fn lat(&self) -> Option<f32>;
    fn lon(&self) -> Option<f32>;
    fn baro_alt(&self) -> Option<f32>;
    fn geo_alt(&self) -> Option<f32>;
    fn on_ground(&self) -> bool;
    fn velocity(&self) -> Option<f32>;
    fn true_track(&self) -> Option<f32>;
    fn vert_rate(&self) -> Option<f32>;
    fn time_position(&self) -> Option<u64>;
    fn ingest_time_nanos(&self) -> Option<u64> {
        None // Default: no latency measurement
    }

    fn is_on_ground(&self) -> Option<bool> {
        // on_ground has no false-positives, but can have false-negatives
        if self.on_ground() {
            return Some(true);
        }

        // range-check: on ground if < 25m/s (~90km/h), airborne if > 70m/s (~250km/h)
        if let Some(vel) = self.velocity() {
            if vel < 25.0 {
                return Some(true);
            } else if vel > 70.0 {
                return Some(false);
            }
        }

        None
    }

    fn get_grid_cell_index(&self, resolution: f32) -> Option<GridCell> {
        Some(GridCell::from_coords(self.lat()?, self.lon()?, resolution))
    }

    fn get_grid_cell_center(&self, resolution: f32) -> Option<(f32, f32)> {
        Some(self.get_grid_cell_index(resolution)?.get_center(resolution))
    }
}

#[derive(Debug, Serialize, Clone)]
/// Represents a collection of state vectors returned by the OpenSky API.
pub struct States {
    pub time: f64,
    pub states: Vec<StateVector>,
}

impl<'de> Deserialize<'de> for States {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let obj: Value = Deserialize::deserialize(deserializer)?;

        let time: f64 = match obj
            .get("time")
            .ok_or_else(|| serde::de::Error::missing_field("time"))?
        {
            Value::Number(t) => {
                if let Some(ti) = t.as_u64() {
                    ti as f64
                } else if let Some(tf) = t.as_f64() {
                    tf
                } else {
                    return Err(serde::de::Error::custom("expected a positive timestamp"));
                }
            }
            _ => return Err(serde::de::Error::custom("expected a number")),
        };
        let states = obj.get("states").unwrap();
        let states: Vec<StateVector> = match states {
            Value::Null => Vec::new(),
            Value::Array(_) => {
                Deserialize::deserialize(states).map_err(serde::de::Error::custom)?
            }
            _ => return Err(serde::de::Error::custom("expected an array")),
        };

        Ok(States { time, states })
    }
}

impl TryFrom<RecordBatch> for States {
    type Error = BatchError;

    fn try_from(batch: RecordBatch) -> Result<Self, Self::Error> {
        let rows = batch.num_rows();
        let mut results = Vec::with_capacity(rows);

        // Extract and cast columns

        // Strings (LargeString = i64 offset)
        let icao24_col = batch
            .column_by_name("icao24")
            .ok_or(BatchError::MissingColumn("icao24".into()))?
            .as_string::<i64>();
        let callsign_col = batch
            .column_by_name("callsign")
            .ok_or(BatchError::MissingColumn("callsign".into()))?
            .as_string::<i64>();
        let squawk_col = batch
            .column_by_name("squawk")
            .ok_or(BatchError::MissingColumn("squawk".into()))?
            .as_string::<i64>();

        // Floats (saved as Float64/Double)
        let lat_col = batch
            .column_by_name("lat")
            .ok_or(BatchError::MissingColumn("lat".into()))?
            .as_primitive::<Float64Type>();
        let lon_col = batch
            .column_by_name("lon")
            .ok_or(BatchError::MissingColumn("lon".into()))?
            .as_primitive::<Float64Type>();
        let velocity_col = batch
            .column_by_name("velocity")
            .ok_or(BatchError::MissingColumn("velocity".into()))?
            .as_primitive::<Float64Type>();
        let heading_col = batch
            .column_by_name("heading")
            .ok_or(BatchError::MissingColumn("heading".into()))?
            .as_primitive::<Float64Type>();
        let vertrate_col = batch
            .column_by_name("vertrate")
            .ok_or(BatchError::MissingColumn("vertrate".into()))?
            .as_primitive::<Float64Type>();
        let baro_col = batch
            .column_by_name("baroaltitude")
            .ok_or(BatchError::MissingColumn("baroaltitude".into()))?
            .as_primitive::<Float64Type>();
        let geo_col = batch
            .column_by_name("geoaltitude")
            .ok_or(BatchError::MissingColumn("geoaltitude".into()))?
            .as_primitive::<Float64Type>();

        // Timestamps (saved as Float64, Double)
        let lastpos_col = batch
            .column_by_name("lastposupdate")
            .ok_or(BatchError::MissingColumn("lastposupdate".into()))?
            .as_primitive::<Float64Type>();
        let lastcontact_col = batch
            .column_by_name("lastcontact")
            .ok_or(BatchError::MissingColumn("lastcontact".into()))?
            .as_primitive::<Float64Type>();

        // Time value
        // Time value (requires explicit handling since .value() is not an array conversion)
        let time_col = batch
            .column_by_name("time")
            .ok_or(BatchError::MissingColumn("time".into()))?
            .as_primitive::<Int64Type>();
        // Access value safely after column extraction
        let time = time_col.value(rows - 1);

        // Booleans
        let onground_col = batch
            .column_by_name("onground")
            .ok_or(BatchError::MissingColumn("onground".into()))?
            .as_boolean();

        let spi_col = batch
            .column_by_name("spi")
            .ok_or(BatchError::MissingColumn("spi".into()))?
            .as_boolean();

        // Lists (large_list<item: int64>)
        let sensors_col = batch.column_by_name("serials").map(|c| c.as_list::<i64>()); // large_list uses i64 offsets

        // 2. Iteration (Hot Loop)
        for i in 0..rows {
            // --- Parsing ICAO (Hex String -> u32) ---
            // "346115" -> u32
            let icao_str = icao24_col.value(i);
            let icao_val =
                u32::from_str_radix(icao_str, 16).map_err(|x| BatchError::Parse(x.to_string()))?;

            // --- Parsing Sensors (List) ---
            let sensors_vec = if let Some(list_array) = sensors_col {
                if list_array.is_null(i) {
                    None
                } else {
                    let val = list_array.value(i);
                    // The inner array is Int64
                    let inner = val.as_primitive::<Int64Type>();
                    // Convert Arrow Int64 -> Rust u64
                    Some(inner.values().iter().map(|&x| x as u64).collect())
                }
            } else {
                None
            };

            // --- Construct StateVector ---
            results.push(StateVector {
                icao24: icao_val.into(),

                callsign: if callsign_col.is_null(i) {
                    None
                } else {
                    HString::try_from(callsign_col.value(i)).ok()
                },

                // Defaulted Fields (Not in Arrow Schema)
                origin_country: "Unknown".to_string(),

                // Time Casting (f64 -> u64)
                time_position: if lastpos_col.is_null(i) {
                    None
                } else {
                    Some(lastpos_col.value(i) as u64)
                },
                last_contact: lastcontact_col.value(i) as u64,

                // Geometry (f64 -> f32)
                longitude: if lon_col.is_null(i) {
                    None
                } else {
                    Some(lon_col.value(i) as f32)
                },
                latitude: if lat_col.is_null(i) {
                    None
                } else {
                    Some(lat_col.value(i) as f32)
                },
                baro_altitude: if baro_col.is_null(i) {
                    None
                } else {
                    Some(baro_col.value(i) as f32)
                },

                on_ground: onground_col.value(i),

                velocity: if velocity_col.is_null(i) {
                    None
                } else {
                    Some(velocity_col.value(i) as f32)
                },
                true_track: if heading_col.is_null(i) {
                    None
                } else {
                    Some(heading_col.value(i) as f32)
                },
                vertical_rate: if vertrate_col.is_null(i) {
                    None
                } else {
                    Some(vertrate_col.value(i) as f32)
                },

                sensors: sensors_vec,

                geo_altitude: if geo_col.is_null(i) {
                    None
                } else {
                    Some(geo_col.value(i) as f32)
                },
                squawk: if squawk_col.is_null(i) {
                    None
                } else {
                    Some(squawk_col.value(i).to_string())
                },

                spi: spi_col.value(i),

                // Defaults
                position_source: PositionSource::ADSB,
                category: None,
                ingest_time_nanos: None,
            });
        }
        Ok(States {
            time: time as f64,
            states: results,
        })
    }
}

#[derive(Debug, Serialize, Clone)]
/// Represents a state vector of an aircraft.
pub struct StateVector {
    /// Unique ICAO 24-bit address of the transponder in hex string
    /// representation.
    pub icao24: IcaoAddr,
    /// Callsign of the vehicle (8 chars). Can be None if no callsign has been
    /// received.
    pub callsign: Option<HString<8>>,
    /// Country name inferred from the ICAO 24-bit address.
    pub origin_country: String,
    /// Unix timestamp (seconds) for the last position update. Can be None if no
    /// position report was received by OpenSky within the past 15s.
    pub time_position: Option<u64>,
    /// Unix timestamp (seconds) for the last update in general. This field is
    /// updated for any new, valid message received from the transponder.
    pub last_contact: u64,
    /// WGS-84 longitude in decimal degrees.
    pub longitude: Option<f32>,
    /// WGS-84 latitude in decimal degrees.
    pub latitude: Option<f32>,
    /// Barometric altitude in meters.
    pub baro_altitude: Option<f32>,
    /// Boolean value which indicates if the position was retrieved from a
    /// surface position report.
    pub on_ground: bool,
    /// Velocity over ground in m/s.
    pub velocity: Option<f32>,
    /// True track in decimal degrees clockwise from north (north=0°). Can be
    /// None.
    pub true_track: Option<f32>,
    /// Vertical rate in m/s. A positive value indicates that the airplane is
    /// climbing, a negative value indicates that it descends.
    pub vertical_rate: Option<f32>,
    /// IDs of the receivers which contributed to this state vector. Is None if
    /// no filtering for sensor was used in the request.
    pub sensors: Option<Vec<u64>>,
    /// Geometric altitude in meters.
    pub geo_altitude: Option<f32>,
    /// The transponder code aka Squawk.
    pub squawk: Option<String>,
    /// Whether flight status indicates special purpose indicator.
    pub spi: bool,
    /// Origin of this state’s position.
    pub position_source: PositionSource,
    /// Aircraft category.
    pub category: Option<AirCraftCategory>,
    /// Ingestion time
    pub ingest_time_nanos: Option<u64>,
}

impl<'de> Deserialize<'de> for StateVector {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let all: Value = Deserialize::deserialize(deserializer)?;
        match all {
            Value::Array(arr) => Ok(StateVector::from(arr)),
            Value::Object(obj) => Ok(StateVector::from(obj)),
            _ => Err(serde::de::Error::custom("expected an array")),
        }
    }
}

impl From<Vec<Value>> for StateVector {
    fn from(value: Vec<Value>) -> Self {
        StateVector {
            icao24: from_value(value[0].clone()).unwrap(),
            callsign: from_value(value[1].clone()).unwrap(),
            origin_country: from_value(value[2].clone()).unwrap(),
            time_position: from_value(value[3].clone()).unwrap(),
            last_contact: from_value(value[4].clone()).unwrap(),
            longitude: from_value(value[5].clone()).unwrap(),
            latitude: from_value(value[6].clone()).unwrap(),
            baro_altitude: from_value(value[7].clone()).unwrap(),
            on_ground: from_value(value[8].clone()).unwrap(),
            velocity: from_value(value[9].clone()).unwrap(),
            true_track: from_value(value[10].clone()).unwrap(),
            vertical_rate: from_value(value[11].clone()).unwrap(),
            sensors: from_value(value[12].clone()).unwrap(),
            geo_altitude: from_value(value[13].clone()).unwrap(),
            squawk: from_value(value[14].clone()).unwrap(),
            spi: from_value(value[15].clone()).unwrap(),
            position_source: from_value(value[16].clone()).unwrap(),
            category: if value.len() == 18 {
                from_value(value[17].clone()).unwrap()
            } else {
                None
            },
            ingest_time_nanos: None,
        }
    }
}

impl From<Map<String, Value>> for StateVector {
    fn from(map: Map<String, Value>) -> Self {
        StateVector {
            icao24: from_value(map.get("icao24").unwrap().clone()).unwrap(),
            callsign: from_value(map.get("callsign").unwrap().clone()).unwrap(),
            origin_country: from_value(map.get("origin_country").unwrap().clone()).unwrap(),
            time_position: from_value(map.get("time_position").unwrap().clone()).unwrap(),
            last_contact: from_value(map.get("last_contact").unwrap().clone()).unwrap(),
            longitude: from_value(map.get("longitude").unwrap().clone()).unwrap(),
            latitude: from_value(map.get("latitude").unwrap().clone()).unwrap(),
            baro_altitude: from_value(map.get("baro_altitude").unwrap().clone()).unwrap(),
            on_ground: from_value(map.get("on_ground").unwrap().clone()).unwrap(),
            velocity: from_value(map.get("velocity").unwrap().clone()).unwrap(),
            true_track: from_value(map.get("true_track").unwrap().clone()).unwrap(),
            vertical_rate: from_value(map.get("vertical_rate").unwrap().clone()).unwrap(),
            sensors: from_value(map.get("sensors").unwrap().clone()).unwrap(),
            geo_altitude: from_value(map.get("geo_altitude").unwrap().clone()).unwrap(),
            squawk: from_value(map.get("squawk").unwrap().clone()).unwrap(),
            spi: from_value(map.get("spi").unwrap().clone()).unwrap(),
            position_source: from_value(map.get("position_source").unwrap().clone()).unwrap(),
            category: from_value(map.get("category").unwrap().clone()).unwrap(),
            ingest_time_nanos: None,
        }
    }
}

impl Trackable for StateVector {
    fn icao24(&self) -> IcaoAddr {
        self.icao24
    }
    fn lat(&self) -> Option<f32> {
        self.latitude
    }
    fn lon(&self) -> Option<f32> {
        self.longitude
    }
    fn baro_alt(&self) -> Option<f32> {
        self.baro_altitude
    }
    fn geo_alt(&self) -> Option<f32> {
        self.geo_altitude
    }
    fn on_ground(&self) -> bool {
        self.on_ground
    }
    fn velocity(&self) -> Option<f32> {
        self.velocity
    }
    fn true_track(&self) -> Option<f32> {
        self.true_track
    }
    fn vert_rate(&self) -> Option<f32> {
        self.vertical_rate
    }
    fn time_position(&self) -> Option<u64> {
        self.time_position
    }
    fn ingest_time_nanos(&self) -> Option<u64> {
        self.ingest_time_nanos
    }
}

// Represents a reduced state vector of an aircraft
#[derive(Debug, Serialize, Deserialize, Clone, Copy)]
pub struct ReducedState {
    // general information
    pub icao24: IcaoAddr,
    pub time_position: Option<u64>,
    pub on_ground: bool,
    // spatial information
    pub latitude: Option<f32>,
    pub longitude: Option<f32>,
    pub baro_altitude: Option<f32>,
    pub geo_altitude: Option<f32>,
    // rate-of-change information
    pub velocity: Option<f32>,
    pub true_track: Option<f32>,
    pub vertical_rate: Option<f32>,
    // latency measurement (nanoseconds since arbitrary epoch)
    pub ingest_time_nanos: Option<u64>,
}

impl Trackable for ReducedState {
    fn icao24(&self) -> IcaoAddr {
        self.icao24
    }
    fn lat(&self) -> Option<f32> {
        self.latitude
    }
    fn lon(&self) -> Option<f32> {
        self.longitude
    }
    fn baro_alt(&self) -> Option<f32> {
        self.baro_altitude
    }
    fn geo_alt(&self) -> Option<f32> {
        self.geo_altitude
    }
    fn on_ground(&self) -> bool {
        self.on_ground
    }
    fn velocity(&self) -> Option<f32> {
        self.velocity
    }
    fn true_track(&self) -> Option<f32> {
        self.true_track
    }
    fn vert_rate(&self) -> Option<f32> {
        self.vertical_rate
    }
    fn time_position(&self) -> Option<u64> {
        self.time_position
    }
    fn ingest_time_nanos(&self) -> Option<u64> {
        self.ingest_time_nanos
    }
}

impl From<StateVector> for ReducedState {
    fn from(state: StateVector) -> Self {
        Self {
            icao24: state.icao24,
            time_position: state.time_position,
            on_ground: state.on_ground,
            latitude: state.latitude,
            longitude: state.longitude,
            baro_altitude: state.baro_altitude,
            geo_altitude: state.geo_altitude,
            velocity: state.velocity,
            true_track: state.true_track,
            vertical_rate: state.vertical_rate,
            ingest_time_nanos: state.ingest_time_nanos,
        }
    }
}

#[derive(Debug, Serialize, Clone)]
pub enum PositionSource {
    ADSB,
    ASTERIX,
    MLAT,
    FLARM,
}

impl<'de> Deserialize<'de> for PositionSource {
    fn deserialize<D>(deserializer: D) -> Result<PositionSource, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        match Deserialize::deserialize(deserializer)? {
            Value::Number(num) => Ok(PositionSource::from(num.as_u64().unwrap() as u8)),
            Value::String(s) => Ok(PositionSource::from(s.as_str())),
            _ => Err(serde::de::Error::custom("expected a number")),
        }
    }
}

impl From<u8> for PositionSource {
    fn from(value: u8) -> Self {
        match value {
            0 => PositionSource::ADSB,
            1 => PositionSource::ASTERIX,
            2 => PositionSource::MLAT,
            3 => PositionSource::FLARM,
            _ => {
                eprintln!("unknown position source: {}", value);
                PositionSource::ADSB
            }
        }
    }
}

impl From<&str> for PositionSource {
    fn from(value: &str) -> Self {
        match value {
            "ADSB" => PositionSource::ADSB,
            "ASTERIX" => PositionSource::ASTERIX,
            "MLAT" => PositionSource::MLAT,
            "FLARM" => PositionSource::FLARM,
            _ => {
                eprintln!("unknown position source: {}", value);
                PositionSource::ADSB
            }
        }
    }
}

#[derive(Debug, Serialize, Clone, Default)]
pub enum AirCraftCategory {
    /// No information at all
    #[default]
    NoInformation,
    /// No ADS-B Emitter Category Information
    NoADSB,
    /// Light (< 15500 lbs)
    Light,
    /// Small (15500 to 75000 lbs)
    Small,
    /// Large (75000 to 300000 lbs)
    Large,
    /// High Vortex Large (aircraft such as B-757)
    HighVortexLarge,
    /// Heavy (> 300000 lbs)
    Heavy,
    /// High Performance (> 5g acceleration and 400 kts)
    HighPerformance,
    /// Rotorcraft
    Rotorcraft,
    /// Glider / sailplane
    Glider,
    /// Lighter-than-air
    LighterThanAir,
    /// Parachutist / Skydiver
    Parachutist,
    /// Ultralight / hang-glider / paraglider
    Ultralight,
    /// Reserved
    Reserved,
    /// Unmanned Aerial Vehicle
    UAV,
    /// Space / Trans-atmospheric vehicle
    Space,
    /// Surface Vehicle – Emergency Vehicle
    SurfaceEmergency,
    /// Surface Vehicle – Service Vehicle
    SurfaceService,
    /// Point Obstacle (includes tethered balloons)
    PointObstacle,
    /// Cluster Obstacle
    ClusterObstacle,
    /// Line Obstacle
    LineObstacle,
}

impl<'de> Deserialize<'de> for AirCraftCategory {
    fn deserialize<D>(deserializer: D) -> Result<AirCraftCategory, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        match Deserialize::deserialize(deserializer)? {
            Value::Number(num) => Ok(AirCraftCategory::from(num.as_u64().unwrap() as u8)),
            Value::String(s) => Ok(AirCraftCategory::from(s.as_str())),
            _ => Err(serde::de::Error::custom("expected a number")),
        }
    }
}

impl From<u8> for AirCraftCategory {
    fn from(value: u8) -> Self {
        match value {
            0 => AirCraftCategory::NoInformation,
            1 => AirCraftCategory::NoADSB,
            2 => AirCraftCategory::Light,
            3 => AirCraftCategory::Small,
            4 => AirCraftCategory::Large,
            5 => AirCraftCategory::HighVortexLarge,
            6 => AirCraftCategory::Heavy,
            7 => AirCraftCategory::HighPerformance,
            8 => AirCraftCategory::Rotorcraft,
            9 => AirCraftCategory::Glider,
            10 => AirCraftCategory::LighterThanAir,
            11 => AirCraftCategory::Parachutist,
            12 => AirCraftCategory::Ultralight,
            13 => AirCraftCategory::Reserved,
            14 => AirCraftCategory::UAV,
            15 => AirCraftCategory::Space,
            16 => AirCraftCategory::SurfaceEmergency,
            17 => AirCraftCategory::SurfaceService,
            18 => AirCraftCategory::PointObstacle,
            19 => AirCraftCategory::ClusterObstacle,
            20 => AirCraftCategory::LineObstacle,
            _ => AirCraftCategory::NoInformation,
        }
    }
}

impl From<&str> for AirCraftCategory {
    fn from(value: &str) -> Self {
        match value {
            "NoInformation" => AirCraftCategory::NoInformation,
            "NoADSB" => AirCraftCategory::NoADSB,
            "Light" => AirCraftCategory::Light,
            "Small" => AirCraftCategory::Small,
            "Large" => AirCraftCategory::Large,
            "HighVortexLarge" => AirCraftCategory::HighVortexLarge,
            "Heavy" => AirCraftCategory::Heavy,
            "HighPerformance" => AirCraftCategory::HighPerformance,
            "Rotorcraft" => AirCraftCategory::Rotorcraft,
            "Glider" => AirCraftCategory::Glider,
            "LighterThanAir" => AirCraftCategory::LighterThanAir,
            "Parachutist" => AirCraftCategory::Parachutist,
            "Ultralight" => AirCraftCategory::Ultralight,
            "Reserved" => AirCraftCategory::Reserved,
            "UAV" => AirCraftCategory::UAV,
            "Space" => AirCraftCategory::Space,
            "SurfaceEmergency" => AirCraftCategory::SurfaceEmergency,
            "SurfaceService" => AirCraftCategory::SurfaceService,
            "PointObstacle" => AirCraftCategory::PointObstacle,
            "ClusterObstacle" => AirCraftCategory::ClusterObstacle,
            "LineObstacle" => AirCraftCategory::LineObstacle,
            _ => {
                eprintln!("unknown aircraft category: {}", value);
                AirCraftCategory::NoInformation
            }
        }
    }
}
