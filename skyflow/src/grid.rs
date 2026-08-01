use std::fmt::Display;

use bytemuck::{Pod, Zeroable, bytes_of};
use serde::{Deserialize, Serialize};

#[derive(
    Debug, Deserialize, Serialize, Clone, Copy, Pod, Zeroable, PartialEq, PartialOrd, Eq, Hash,
)]
#[repr(C)]
pub struct GridCell(i32, i32);

impl GridCell {
    pub fn from_coords(x: f32, y: f32, resolution: f32) -> Self {
        Self(
            (x / resolution).floor() as i32,
            (y / resolution).floor() as i32,
        )
    }

    pub fn from_idx(x: i32, y: i32) -> Self {
        Self(x, y)
    }

    pub fn get_center(&self, resolution: f32) -> (f32, f32) {
        let x = (self.0 as f32) * resolution;
        let y = (self.1 as f32) * resolution;

        (x + resolution / 2.0, y + resolution / 2.0)
    }

    pub fn to_bytes(&self) -> &[u8] {
        bytes_of(self)
    }

    pub fn as_wkt_polygon(&self, resolution: f32) -> String {
        let lat_min = self.0 as f32 * resolution;
        let lat_max = lat_min + resolution;
        let lon_min = self.1 as f32 * resolution;
        let lon_max = lon_min + resolution;

        // WKT uses "LON LAT" order, not "LAT LON"
        format!(
            "POLYGON (({:.4} {:.4}, {:.4} {:.4}, {:.4} {:.4}, {:.4} {:.4}, {:.4} {:.4}))",
            lon_min,
            lat_min, // Bottom-Left
            lon_max,
            lat_min, // Bottom-Right
            lon_max,
            lat_max, // Top-Right
            lon_min,
            lat_max, // Top-Left
            lon_min,
            lat_min // must close loop
        )
    }
}

impl Display for GridCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{},{}", self.0, self.1)
    }
}
