mod buffer_manager;
mod aggregation;
mod storage;

use buffer_manager::SensorBufferManager;
use aggregation::AggregationEngine;
use storage::DataStorage;
use dashboard::APP;
use sensor_sim::{
    accelerometer::Accelerometer,
    force_sensor::ForceSensor,
    thermometer::Thermometer,
    traits::Sensor,
};
use std::sync::Arc;
use std::time::Duration;

fn main() -> std::io::Result<()> {
    println!("=== Starting Sensor Data Collection System ===\n");
    
    let mut manager = SensorBufferManager::new(10000);
    
    println!("Creating and starting sensors...");
    
    let mut thermo_1 = Thermometer::new("thermo-1".to_string(), 10);
    let mut thermo_2 = Thermometer::new("thermo-2".to_string(), 10);
    let mut accel_1 = Accelerometer::new("accel-1".to_string(), 20);
    let mut accel_2 = Accelerometer::new("accel-2".to_string(), 20);
    let mut force_1 = ForceSensor::new("force-1".to_string(), 15);

    thermo_1.start();
    thermo_2.start();
    accel_1.start();
    accel_2.start();
    force_1.start();
    
    println!("Registering sensors to buffer manager...");
    manager.register_thermometer(thermo_1);
    manager.register_thermometer(thermo_2);
    manager.register_accelerometer(accel_1);
    manager.register_accelerometer(accel_2);
    manager.register_force_sensor(force_1);
    
    let manager = Arc::new(manager);
    
    let storage = DataStorage::new("./data")?;
    let storage = Arc::new(storage);
    
    let mut aggregation_engine = AggregationEngine::new(5, 3.0); // 5秒窗口，3倍标准差阈值
    let manager_clone = manager.clone();
    let aggregation_handle = aggregation_engine.start(manager_clone);
    
    let _dashboard_handle = std::thread::spawn(move || {
        println!("[Dashboard] Starting web server...");
        APP.clone().run();
    });
    
    let manager_status = manager.clone();
    let monitor_handle = std::thread::spawn(move || {
        for i in 0..60 {
            std::thread::sleep(Duration::from_secs(1));
            let buffer_size = manager_status.len();
            println!("[Monitor] {}s: Buffer size = {} readings", i + 1, buffer_size);
        }
    });
    
    println!("\nSystem running for 60 seconds...\n");
    
    let _ = monitor_handle.join();
    
    println!("\n=== Shutting down aggregation engine ===");
    aggregation_engine.stop();
    
    println!("Waiting for aggregation to complete...");
    let frames = match aggregation_handle.join() {
        Ok(f) => f,
        Err(e) => {
            println!("Aggregation thread error: {:?}", e);
            Vec::new()
        }
    };
    
    println!("\n=== Saving data to disk ===");
    storage.write_frames(&frames)?;
    
    println!("\n=== Summary ===");
    println!("Total frames generated: {}", frames.len());
    let total_readings: usize = frames.iter()
        .flat_map(|f| f.stats.values())
        .map(|s| s.count as usize)
        .sum();
    println!("Total readings processed: {}", total_readings);
    
    if let Some(last_frame) = frames.last() {
        println!("\nLast frame statistics:");
        for (id, stats) in &last_frame.stats {
            println!("  {}: mean={:.2}, std={:.2}, min={:.2}, max={:.2}",
                     id, stats.mean, stats.stddev(), stats.min, stats.max);
        }
    }
    
    println!("\n=== Program completed ===");
    
    
    Ok(())
}