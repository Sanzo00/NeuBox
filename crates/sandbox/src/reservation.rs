use std::collections::HashMap;

use crate::error::SandboxError;
use crate::policy::{DeviceId, ReservationKey};

fn device_text(device: &DeviceId) -> String {
    format!("{}:{}", device.major, device.minor)
}

/// Validate the canonical multi-owner reservation ledger:
/// every membership has value 1, every count is positive, and each device's
/// count equals its number of membership entries.
pub fn validate_reservation_state(
    memberships: &[(ReservationKey, u8)],
    counts: &[(DeviceId, u32)],
) -> Result<(), SandboxError> {
    let mut observed: HashMap<DeviceId, u32> = HashMap::new();
    for (key, value) in memberships {
        if *value != 1 {
            return Err(SandboxError::runtime(format!(
                "reserved_devices 成员值必须为 1: {} cgroup {} 实际 {}",
                device_text(&key.device),
                key.cgroup_id,
                value
            )));
        }
        let entry = observed.entry(key.device).or_insert(0);
        *entry = entry.checked_add(1).ok_or_else(|| {
            SandboxError::runtime(format!(
                "reserved_devices 成员计数溢出: {}",
                device_text(&key.device)
            ))
        })?;
    }
    for (device, count) in counts {
        if *count == 0 {
            return Err(SandboxError::runtime(format!(
                "reserved_device_counts 计数必须大于 0: {}",
                device_text(device)
            )));
        }
        match observed.remove(device) {
            Some(actual) if actual == *count => {}
            Some(actual) => {
                return Err(SandboxError::runtime(format!(
                    "reserved_device_counts 与 reserved_devices 不一致: {} 计数 {} 实际成员 {}",
                    device_text(device),
                    count,
                    actual
                )));
            }
            None => {
                return Err(SandboxError::runtime(format!(
                    "reserved_device_counts 含无成员设备: {} 计数 {}",
                    device_text(device),
                    count
                )));
            }
        }
    }
    if let Some((device, actual)) = observed.into_iter().next() {
        return Err(SandboxError::runtime(format!(
            "reserved_devices 缺少计数字段: {} 实际成员 {}",
            device_text(&device),
            actual
        )));
    }
    Ok(())
}
