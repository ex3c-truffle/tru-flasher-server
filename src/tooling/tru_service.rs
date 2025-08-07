use std::process::Stdio;
use tokio::process::Command;
use tokio::io::{BufReader, AsyncBufReadExt};
use std::path::Path;
use tonic::{Request, Response, Status};
use tokio::sync::RwLock;
use tokio::time::{self, Duration};
use tokio_stream::wrappers::ReceiverStream;
use std::sync::Arc;
use std::collections::HashSet;
use std::fs;
use tru::{
    tru_server::Tru,
    FlashRequest, FlashResponse, ConfigureRequest, ConfigureResponse,
    flash_response::FlashStatus,
    configure_response::ConfigureStatus,
    BlockDeviceInfo, Empty,
    MountStatus,
};
use super::block_device::{get_block_devices, BlockDevice};

pub mod tru {
    tonic::include_proto!("tru");
}

#[derive(Debug)]
pub struct TruService {
    devices: Arc<RwLock<Vec<BlockDevice>>>,
    flashing_devices: Arc<RwLock<HashSet<String>>>,
}

impl TruService {
    pub async fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let devices = Arc::new(RwLock::new(get_block_devices().await?));
        let flashing_devices = Arc::new(RwLock::new(HashSet::new()));
        
        let devices_clone = devices.clone();
        let flashing_devices_clone = flashing_devices.clone();
        
        tokio::spawn(async move {
            let mut interval = time::interval(Duration::from_secs(5));
            loop {
                interval.tick().await;
                if let Ok(new_devices) = get_block_devices().await {
                    let mut devices_write = devices_clone.write().await;
                    let flashing_devices_read = flashing_devices_clone.read().await;
                    
                    devices_write.retain(|device| flashing_devices_read.contains(&device.name));
                    devices_write.extend(
                        new_devices.into_iter()
                            .filter(|device| !flashing_devices_read.contains(&device.name))
                    );
                }
            }
        });

        Ok(TruService { devices, flashing_devices })
    }
}

#[tonic::async_trait]
impl Tru for TruService {
    type GetBlockDevicesStream = ReceiverStream<Result<BlockDeviceInfo, Status>>;
    type FlashStream = ReceiverStream<Result<FlashResponse, Status>>;

    async fn get_block_devices(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::GetBlockDevicesStream>, Status> {
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let devices = self.devices.clone();

        tokio::spawn(async move {
            let devices_read = devices.read().await;
            for device in devices_read.iter() {
                let block_device_info = BlockDeviceInfo {
                    name: device.name.clone(),
                    maj_min: device.maj_min.clone(),
                    removable: device.rm,
                    size: device.size.clone(),
                    readonly: device.ro,
                    device_type: device.dtype.clone(),
                    mountstatus: MountStatus::Unmounted as i32,
                    mountpoints: device.mountpoints.iter()
                        .filter_map(|m| m.clone())
                        .collect(),
                    children: Vec::new(),
                };

                if tx.send(Ok(block_device_info)).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn flash(
        &self,
        request: Request<FlashRequest>,
    ) -> Result<Response<Self::FlashStream>, Status> {
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let r = request.into_inner();
        let device_path = format!("/dev/{}", r.device);
        let image_path = r.image;

        // Validate input paths
        if !Path::new(&image_path).exists() {
            tx.send(Ok(FlashResponse {
                status: FlashStatus::Failure as i32,
                message: "Image file does not exist".to_string(),
                progress: 0.0,
            })).await.map_err(|e| Status::internal(e.to_string()))?;
            return Ok(Response::new(ReceiverStream::new(rx)));
        }

        // Lock device for flashing
        {
            let devices_read = self.devices.read().await;
            let mut flashing_devices = self.flashing_devices.write().await;
            
            if !devices_read.iter().any(|d| d.name == r.device) {
                tx.send(Ok(FlashResponse {
                    status: FlashStatus::Failure as i32,
                    message: "Device not found".to_string(),
                    progress: 0.0,
                })).await.map_err(|e| Status::internal(e.to_string()))?;
                return Ok(Response::new(ReceiverStream::new(rx)));
            }
            
            if flashing_devices.contains(&r.device) {
                tx.send(Ok(FlashResponse {
                    status: FlashStatus::Failure as i32,
                    message: "Device is already being flashed".to_string(),
                    progress: 0.0,
                })).await.map_err(|e| Status::internal(e.to_string()))?;
                return Ok(Response::new(ReceiverStream::new(rx)));
            }
            
            flashing_devices.insert(r.device.clone());
        }

        // Get total bytes for progress calculation
        let total_bytes = fs::metadata(&image_path)
            .map_err(|e| Status::internal(format!("Failed to get image file size: {}", e)))?
            .len() as f64;

        let device = r.device.clone();
        let flashing_devices = self.flashing_devices.clone();

        // Spawn the flashing task
        tokio::spawn(async move {
            // Send initial progress
            let _ = tx.send(Ok(FlashResponse {
                status: FlashStatus::InProgress as i32,
                message: "Starting flash process".to_string(),
                progress: 0.0,
            })).await;

            // Start dd command
            let mut cmd = match Command::new("sh")
                .arg("-c")
                .arg(format!("pv -n '{}' | dd of='{}' bs=1M oflag=sync", image_path, device_path))
                //.args([
                //    &format!("if={}", image_path),
                //    &format!("of={}", device_path),
                //    "bs=4M",
                //    "status=progress",
                //    "conv=sync"
                //])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn() {
                Ok(cmd) => cmd,
                Err(e) => {
                    let _ = tx.send(Ok(FlashResponse {
                        status: FlashStatus::Failure as i32,
                        message: format!("Failed to start dd: {}", e),
                        progress: 0.0,
                    })).await;
                    flashing_devices.write().await.remove(&device);
                    return;
                }
            };

            let stderr = cmd.stderr.take().unwrap();
            let stderr_reader = BufReader::new(tokio::process::ChildStderr::from(stderr));
            let mut lines = stderr_reader.lines();

            // Monitor dd progress
            while let Ok(Some(line)) = lines.next_line().await {
                println!("DD output: {}", line);
                if let Some(percentage) = parse_dd_progress(&line) {
                    let _ = tx.send(Ok(FlashResponse {
                        status: FlashStatus::InProgress as i32,
                        message: format!("Progress: {:.2}%", percentage),
                        progress: percentage,
                    })).await;
                }
            }

            // Wait for dd to complete
            match cmd.wait().await {
                Ok(status) if status.success() => {
                    let _ = tx.send(Ok(FlashResponse {
                        status: FlashStatus::Success as i32,
                        message: "Flash completed successfully".to_string(),
                        progress: 100.0,
                    })).await;
                }
                Ok(_) => {
                    let _ = tx.send(Ok(FlashResponse {
                        status: FlashStatus::Failure as i32,
                        message: "Flash process failed".to_string(),
                        progress: 0.0,
                    })).await;
                }
                Err(e) => {
                    let _ = tx.send(Ok(FlashResponse {
                        status: FlashStatus::Failure as i32,
                        message: format!("Flash process error: {}", e),
                        progress: 0.0,
                    })).await;
                }
            }

            // Clean up
            flashing_devices.write().await.remove(&device);
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
    
    async fn configure(&self, request: Request<ConfigureRequest>) -> Result<Response<ConfigureResponse>, Status> {
        let r = request.into_inner();
        println!("Configuring TRU with number: {}", r.tru_no);
        
        Ok(Response::new(ConfigureResponse {
            status: ConfigureStatus::Success as i32
        }))
    }
}

// Helper function to parse dd output
fn parse_dd_progress(line: &str) -> Option<f64> {
    /*
    // Handle both bytes and human-readable formats
    let re = regex::Regex::new(r"(\d+)(?:\s+bytes|\s+[0-9.]+\s*[A-Za-z]+)?\s+(?:\([0-9.]+\s*[A-Za-z]+\)\s+)?(?:copied|written)").ok()?;
    let captures = re.captures(line)?;
    let bytes_copied: f64 = captures.get(1)?.as_str().parse().ok()?;
    Some(bytes_copied)
     */
    line.trim().parse::<f64>().ok()
}