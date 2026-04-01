use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use crate::buffer_manager::{UnifiedReading, SensorBufferManager};

#[derive(Debug, Clone)]
pub struct SensorStats {
    pub sensor_id: String,
    pub count: u32,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    pub mean: f64,
    pub variance: f64,
}

impl SensorStats {
    pub fn new(sensor_id: String) -> Self {
        SensorStats {
            sensor_id,
            count: 0,
            sum: 0.0,
            min: f64::MAX,
            max: f64::MIN,
            mean: 0.0,
            variance: 0.0,
        }
    }
    
    pub fn update(&mut self, value: f64) {
        self.count += 1;
        self.sum += value;
        
        if value < self.min { self.min = value; }
        if value > self.max { self.max = value; }
        
        let delta = value - self.mean;
        self.mean += delta / self.count as f64;
        let delta2 = value - self.mean;
        self.variance += delta * delta2;
    }
    
    pub fn stddev(&self) -> f64 {
        if self.count <= 1 {
            0.0
        } else {
            (self.variance / (self.count - 1) as f64).sqrt()
        }
    }
}

#[derive(Debug, Clone)]
pub struct AggregatedFrame {
    pub frame_id: u64,
    pub window_start: Instant,
    pub window_end: Instant,
    pub stats: HashMap<String, SensorStats>,
    pub anomalies: Vec<Anomaly>,
}

#[derive(Debug, Clone)]
pub struct Anomaly {
    pub sensor_id: String,
    pub value: f64,
    pub mean: f64,
    pub stddev: f64,
    pub severity: f64,
}

pub struct AggregationEngine {
    window_duration: Duration,
    anomaly_threshold: f64,
    running: Arc<Mutex<bool>>,
}

impl AggregationEngine {
    pub fn new(window_seconds: u64, anomaly_threshold: f64) -> Self {
        AggregationEngine {
            window_duration: Duration::from_secs(window_seconds),
            anomaly_threshold,
            running: Arc::new(Mutex::new(true)),
        }
    }
    
    pub fn start(&mut self, buffer_manager: Arc<SensorBufferManager>) -> std::thread::JoinHandle<Vec<AggregatedFrame>> {
        let window_duration = self.window_duration;
        let anomaly_threshold = self.anomaly_threshold;
        let running = self.running.clone();
        
        std::thread::spawn(move || {
            let mut frames = Vec::new();
            let mut current_window_start = Instant::now();
            let mut current_stats: HashMap<String, SensorStats> = HashMap::new();
            let mut frame_id = 0;
            
            println!("[Aggregation] Engine started with {}s windows", window_duration.as_secs());
            
            while *running.lock().unwrap() {
                if current_window_start.elapsed() >= window_duration {
                    if !current_stats.is_empty() {
                        let frame = AggregatedFrame {
                            frame_id,
                            window_start: current_window_start,
                            window_end: Instant::now(),
                            stats: current_stats.clone(),
                            anomalies: Vec::new(),
                        };
                        
                        println!("\n[Aggregation] Frame {}:", frame_id);
                        for (id, stats) in &frame.stats {
                            println!("  {}: count={}, mean={:.2}, min={:.2}, max={:.2}, std={:.2}",
                                     id, stats.count, stats.mean, stats.min, stats.max, stats.stddev());
                        }
                        
                        frames.push(frame);
                        frame_id += 1;
                        current_window_start = Instant::now();
                        current_stats.clear();
                    }
                }
                
                while let Some(reading) = buffer_manager.pop() {
                    let (sensor_id, value) = extract_value(reading);
                    let stats = current_stats
                        .entry(sensor_id.clone())
                        .or_insert_with(|| SensorStats::new(sensor_id));
                    stats.update(value);
                    
                    if stats.count > 10 {
                        let stddev = stats.stddev();
                        if stddev > 0.0 {
                            let deviation = (value - stats.mean).abs() / stddev;
                            if deviation > anomaly_threshold {
                                let _anomaly = Anomaly {
                                    sensor_id: stats.sensor_id.clone(),
                                    value,
                                    mean: stats.mean,
                                    stddev,
                                    severity: deviation,
                                };
                                println!("[Anomaly] {}: value={:.2}, deviation={:.1}σ", 
                                         stats.sensor_id, value, deviation);
                            }
                        }
                    }
                }
                
                std::thread::sleep(std::time::Duration::from_micros(500));
            }
            
            println!("[Aggregation] Engine stopped, processed {} frames", frames.len());
            frames
        })
    }
    
    pub fn stop(&mut self) {
        let mut running = self.running.lock().unwrap();
        *running = false;
    }
}

fn extract_value(reading: UnifiedReading) -> (String, f64) {
    match reading {
        UnifiedReading::Thermometer(r) => {
            ("thermo".to_string(), r.temperature_celsius as f64)
        }
        UnifiedReading::Accelerometer(r) => {
            let magnitude = (r.acceleration_x * r.acceleration_x + 
                            r.acceleration_y * r.acceleration_y + 
                            r.acceleration_z * r.acceleration_z).sqrt();
            ("accel".to_string(), magnitude as f64)
        }
        UnifiedReading::ForceSensor(r) => {
            let magnitude = (r.force_x * r.force_x + 
                            r.force_y * r.force_y + 
                            r.force_z * r.force_z).sqrt();
            ("force".to_string(), magnitude as f64)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_sensor_stats_update() {
        let mut stats = SensorStats::new("test".to_string());
        stats.update(10.0);
        stats.update(20.0);
        stats.update(30.0);
        
        assert_eq!(stats.count, 3);
        assert_eq!(stats.mean, 20.0);
        assert_eq!(stats.min, 10.0);
        assert_eq!(stats.max, 30.0);
    }
    
    #[test]
    fn test_stddev_calculation() {
        let mut stats = SensorStats::new("test".to_string());
        stats.update(10.0);
        stats.update(20.0);
        stats.update(30.0);
        
        let stddev = stats.stddev();
        assert!(stddev > 9.5 && stddev < 10.5);
    }
}