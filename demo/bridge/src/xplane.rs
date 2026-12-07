use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::time::Duration;

pub const DEFAULT_ADDR: &str = "127.0.0.1:49000";

/// Ordered dataref subscriptions used by the flight bridge.
pub const TELEMETRY_DATAREFS: &[&str] = &[
    "sim/flightmodel/position/phi",                      // 0: roll (deg, + right)
    "sim/flightmodel/position/theta",                    // 1: pitch (deg, + up)
    "sim/flightmodel/position/psi",                      // 2: true heading (deg)
    "sim/flightmodel/position/P",                        // 3: roll rate (deg/s)
    "sim/flightmodel/position/Q",                        // 4: pitch rate (deg/s)
    "sim/flightmodel/position/R",                        // 5: yaw rate (deg/s)
    "sim/flightmodel/position/indicated_airspeed",       // 6: IAS (knots)
    "sim/flightmodel/position/elevation",                // 7: altitude MSL (meters)
    "sim/flightmodel/position/vh_ind_fpm",               // 8: vertical speed (fpm)
    "sim/time/paused",                                   // 9: 1.0 when paused
    "sim/cockpit2/controls/yoke_roll_ratio",             // 10: roll yoke (-1..1)
    "sim/cockpit2/controls/yoke_pitch_ratio",            // 11: pitch yoke (-1..1)
    "sim/cockpit2/controls/yoke_heading_ratio",          // 12: rudder (-1..1)
    "sim/cockpit2/engine/actuators/throttle_ratio_all",  // 13: throttle (0..1)
];

#[derive(Clone, Copy, Debug, Default)]
pub struct FlightState {
    pub roll_deg: f32,
    pub pitch_deg: f32,
    pub heading_deg: f32,
    pub roll_rate_dps: f32,
    pub pitch_rate_dps: f32,
    pub yaw_rate_dps: f32,
    pub ias_kt: f32,
    pub alt_m: f32,
    pub vsi_fpm: f32,
    pub paused: bool,
    pub yoke_roll: f32,
    pub yoke_pitch: f32,
    pub yoke_yaw: f32,
    pub throttle: f32,
    pub seen_mask: u32,
}

impl FlightState {
    pub fn alt_ft(&self) -> f32 {
        self.alt_m * 3.280_84
    }

    pub fn apply(&mut self, index: i32, value: f32) {
        if !(0..TELEMETRY_DATAREFS.len() as i32).contains(&index) {
            return;
        }
        self.seen_mask |= 1u32 << (index as u32);
        match index {
            0 => self.roll_deg = value,
            1 => self.pitch_deg = value,
            2 => self.heading_deg = value,
            3 => self.roll_rate_dps = value,
            4 => self.pitch_rate_dps = value,
            5 => self.yaw_rate_dps = value,
            6 => self.ias_kt = value,
            7 => self.alt_m = value,
            8 => self.vsi_fpm = value,
            9 => self.paused = value != 0.0,
            10 => self.yoke_roll = value,
            11 => self.yoke_pitch = value,
            12 => self.yoke_yaw = value,
            13 => self.throttle = value,
            _ => {}
        }
    }
}

pub struct XPlaneUdp {
    socket: UdpSocket,
    target: SocketAddr,
}

impl XPlaneUdp {
    pub fn connect(addr: &str) -> io::Result<Self> {
        let target: SocketAddr = addr
            .parse()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let socket = UdpSocket::bind("127.0.0.1:0")?;
        socket.set_read_timeout(Some(Duration::from_millis(200)))?;
        Ok(Self { socket, target })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    /// Subscribe (freq > 0) or unsubscribe (freq == 0) a single dataref via RREF.
    pub fn send_rref(&self, index: i32, freq_hz: i32, dataref: &str) -> io::Result<()> {
        let mut buf = [0u8; 413];
        buf[0..5].copy_from_slice(b"RREF\0");
        buf[5..9].copy_from_slice(&freq_hz.to_le_bytes());
        buf[9..13].copy_from_slice(&index.to_le_bytes());
        let bytes = dataref.as_bytes();
        let len = bytes.len().min(399);
        buf[13..13 + len].copy_from_slice(&bytes[..len]);
        self.socket.send_to(&buf, self.target)?;
        Ok(())
    }

    pub fn subscribe_telemetry(&self, freq_hz: i32) -> io::Result<()> {
        for (i, dref) in TELEMETRY_DATAREFS.iter().enumerate() {
            self.send_rref(i as i32, freq_hz, dref)?;
        }
        Ok(())
    }

    pub fn unsubscribe_telemetry(&self) -> io::Result<()> {
        self.subscribe_telemetry(0)
    }

    /// Write a float value to a writable dataref via DREF.
    pub fn send_dref(&self, dataref: &str, value: f32) -> io::Result<()> {
        let mut buf = [0u8; 509];
        buf[0..5].copy_from_slice(b"DREF\0");
        buf[5..9].copy_from_slice(&value.to_le_bytes());
        let bytes = dataref.as_bytes();
        let len = bytes.len().min(499);
        buf[9..9 + len].copy_from_slice(&bytes[..len]);
        self.socket.send_to(&buf, self.target)?;
        Ok(())
    }

    pub fn set_joystick_override(&self, enabled: bool) -> io::Result<()> {
        self.send_dref(
            "sim/operation/override/override_joystick",
            if enabled { 1.0 } else { 0.0 },
        )
    }

    pub fn set_yoke(&self, roll: f32, pitch: f32, yaw: f32) -> io::Result<()> {
        self.send_dref("sim/joystick/yoke_roll_ratio", roll.clamp(-1.0, 1.0))?;
        self.send_dref("sim/joystick/yoke_pitch_ratio", pitch.clamp(-1.0, 1.0))?;
        self.send_dref("sim/joystick/yoke_heading_ratio", yaw.clamp(-1.0, 1.0))?;
        Ok(())
    }

    pub fn set_throttle(&self, throttle: f32) -> io::Result<()> {
        self.send_dref(
            "sim/cockpit2/engine/actuators/throttle_ratio_all",
            throttle.clamp(0.0, 1.0),
        )
    }

    /// Read one RREF reply packet and update `state`. Returns how many fields were decoded.
    pub fn recv_into(&self, state: &mut FlightState) -> io::Result<usize> {
        let mut buf = [0u8; 4096];
        let (n, _) = self.socket.recv_from(&mut buf)?;
        if n < 5 || &buf[0..4] != b"RREF" {
            return Ok(0);
        }
        let mut count = 0;
        let mut offset = 5;
        while offset + 8 <= n {
            let index = i32::from_le_bytes(buf[offset..offset + 4].try_into().unwrap());
            let value = f32::from_le_bytes(buf[offset + 4..offset + 8].try_into().unwrap());
            state.apply(index, value);
            offset += 8;
            count += 1;
        }
        Ok(count)
    }
}
