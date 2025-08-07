use std::process::Command;
use std::fmt;
use serde::{Deserialize, Serialize};

#[derive(Debug)]
pub struct BlockDeviceError {
    message: String,
}

impl fmt::Display for BlockDeviceError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for BlockDeviceError {}

#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct BlockDevice {
    pub name: String,
    #[serde(rename = "maj:min")]
    pub maj_min: String,
    pub rm: bool,
    pub size: String,
    pub ro: bool,
    #[serde(rename = "type")]
    pub dtype: String,
    pub mountpoints: Vec<Option<String>>,
    #[serde(default)]
    pub children: Vec<BlockDevice>,
}

//Helper struct to match the top-level structure of 'lsblk -j'
#[derive(Deserialize, Serialize)]
struct LsblkOutput {
    blockdevices: Vec<BlockDevice>,
}

pub async fn get_block_devices() -> Result<Vec<BlockDevice>, BlockDeviceError> {
    let output = Command::new("lsblk")
        .arg("-J")
        .output()
        .map_err(|e| BlockDeviceError {
            message: format!("Failed to execute lsblk: {}", e),
        })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(BlockDeviceError{
            message: format!("lsblk failed with status {}: {}", output.status, stderr),
        });
    }
    
    // Deserialize the stdout into lsblkOutput
    let lsblk_data: LsblkOutput = serde_json::from_slice(&output.stdout)
        .map_err(|e| BlockDeviceError {
            message: format!("Failed to deserialize lsblk output: {}", e),
        })?;

    // Remove zram0 & nvme0n1
    let filtered_devices = lsblk_data.blockdevices.into_iter().filter(|device| {
        !device.name.starts_with("nvme") && !device.name.starts_with("zram") && !device.size.eq("0B")
    }).collect();


    Ok(filtered_devices)
}

pub async fn mount_block_device(device_path: &str, mount_point: &str) -> Result<(), BlockDeviceError> {
    let output = Command::new("mount")
        .arg(device_path)
        .arg(mount_point)
        .output()
        .map_err(|e| BlockDeviceError {
            message: format!("Failed to execute mount command: {}", e),
        })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(BlockDeviceError {
            message: format!("Mount failed with status {}: {}", output.status, stderr),
        });
    }

    Ok(())
}

pub async fn unmount_block_device(mount_point: &str) -> Result<(), BlockDeviceError> {
    let output = Command::new("umount")
        .arg(mount_point)
        .output()
        .map_err(|e| BlockDeviceError {
            message: format!("Failed to execute umount command: {}", e),
        })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(BlockDeviceError {
            message: format!("Unmount failed with status {}: {}", output.status, stderr),
        });
    }
    Ok(())
}

