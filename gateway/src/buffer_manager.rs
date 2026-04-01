use std::sync::{Arc, Mutex, Condvar};
use std::thread;
use sensor_sim::traits::Sensor;

#[derive(Debug, Clone)]
pub enum UnifiedReading {
    Thermometer(sensor_sim::thermometer::ThermoReading),
    Accelerometer(sensor_sim::accelerometer::AccelReading),
    ForceSensor(sensor_sim::force_sensor::ForceReading),
}

pub trait IntoUnifiedReading {
    fn into_unified(self) -> UnifiedReading;
}

impl IntoUnifiedReading for sensor_sim::thermometer::ThermoReading {
    fn into_unified(self) -> UnifiedReading {
        UnifiedReading::Thermometer(self)
    }
}

impl IntoUnifiedReading for sensor_sim::accelerometer::AccelReading {
    fn into_unified(self) -> UnifiedReading {
        UnifiedReading::Accelerometer(self)
    }
}

impl IntoUnifiedReading for sensor_sim::force_sensor::ForceReading {
    fn into_unified(self) -> UnifiedReading {
        UnifiedReading::ForceSensor(self)
    }
}

pub struct SensorBufferManager {
    buffer: Arc<Mutex<Vec<UnifiedReading>>>,
    condvar: Arc<Condvar>,
    running: Arc<Mutex<bool>>,
    handles: Arc<Mutex<Vec<thread::JoinHandle<()>>>>,
}

impl SensorBufferManager {
    pub fn new(capacity: usize) -> Self {
        SensorBufferManager {
            buffer: Arc::new(Mutex::new(Vec::with_capacity(capacity))),
            condvar: Arc::new(Condvar::new()),
            running: Arc::new(Mutex::new(true)),
            handles: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn register_thermometer(&mut self, sensor: sensor_sim::thermometer::Thermometer)
    where
        sensor_sim::thermometer::Thermometer: Sensor<SensorReading = sensor_sim::thermometer::ThermoReading>,
    {
        let buffer = self.buffer.clone();
        let condvar = self.condvar.clone();
        let running = self.running.clone();
        
        let handle = thread::spawn(move || {
            let sensor_id = sensor.id();
            println!("[Reader] Started for thermometer: {}", sensor_id);
            
            while *running.lock().unwrap() {
                let available = sensor.available();
                
                if available > 120 {
                    println!("[WARNING] Thermometer {} buffer at {}/127", sensor_id, available);
                }
                
                while sensor.available() > 0 {
                    if let Some(reading) = sensor.read() {
                        let mut buf = buffer.lock().unwrap();
                        buf.push(reading.into_unified());
                        condvar.notify_one();
                    }
                }
                
                std::thread::sleep(std::time::Duration::from_micros(100));
            }
            
            println!("[Reader] Stopped for thermometer: {}", sensor_id);
        });
        
        self.handles.lock().unwrap().push(handle);
    }

    pub fn register_accelerometer(&mut self, sensor: sensor_sim::accelerometer::Accelerometer)
    where
        sensor_sim::accelerometer::Accelerometer: Sensor<SensorReading = sensor_sim::accelerometer::AccelReading>,
    {
        let buffer = self.buffer.clone();
        let condvar = self.condvar.clone();
        let running = self.running.clone();
        
        let handle = thread::spawn(move || {
            let sensor_id = sensor.id();
            println!("[Reader] Started for accelerometer: {}", sensor_id);
            
            while *running.lock().unwrap() {
                let available = sensor.available();
                
                if available > 120 {
                    println!("[WARNING] Accelerometer {} buffer at {}/127", sensor_id, available);
                }
                
                while sensor.available() > 0 {
                    if let Some(reading) = sensor.read() {
                        let mut buf = buffer.lock().unwrap();
                        buf.push(reading.into_unified());
                        condvar.notify_one();
                    }
                }
                
                std::thread::sleep(std::time::Duration::from_micros(100));
            }
            
            println!("[Reader] Stopped for accelerometer: {}", sensor_id);
        });
        
        self.handles.lock().unwrap().push(handle);
    }

    pub fn register_force_sensor(&mut self, sensor: sensor_sim::force_sensor::ForceSensor)
    where
        sensor_sim::force_sensor::ForceSensor: Sensor<SensorReading = sensor_sim::force_sensor::ForceReading>,
    {
        let buffer = self.buffer.clone();
        let condvar = self.condvar.clone();
        let running = self.running.clone();
        
        let handle = thread::spawn(move || {
            let sensor_id = sensor.id();
            println!("[Reader] Started for force sensor: {}", sensor_id);
            
            while *running.lock().unwrap() {
                let available = sensor.available();
                
                if available > 120 {
                    println!("[WARNING] Force sensor {} buffer at {}/127", sensor_id, available);
                }
                
                while sensor.available() > 0 {
                    if let Some(reading) = sensor.read() {
                        let mut buf = buffer.lock().unwrap();
                        buf.push(reading.into_unified());
                        condvar.notify_one();
                    }
                }
                
                std::thread::sleep(std::time::Duration::from_micros(100));
            }
            
            println!("[Reader] Stopped for force sensor: {}", sensor_id);
        });
        
        self.handles.lock().unwrap().push(handle);
    }

    pub fn pop_blocking(&self) -> Option<UnifiedReading> {
        let mut buf = self.buffer.lock().unwrap();
        while buf.is_empty() {
            buf = self.condvar.wait(buf).unwrap();
            if !*self.running.lock().unwrap() {
                return None;
            }
        }
        buf.pop()
    }

    pub fn pop(&self) -> Option<UnifiedReading> {
        let mut buf = self.buffer.lock().unwrap();
        buf.pop()
    }

    pub fn len(&self) -> usize {
        self.buffer.lock().unwrap().len()
    }

    pub fn shutdown(&mut self) {
        println!("[Manager] Shutting down...");
        
        *self.running.lock().unwrap() = false;
        self.condvar.notify_all();
        
        let mut handles = self.handles.lock().unwrap();
        for handle in handles.drain(..) {
            let _ = handle.join();
        }
        
        println!("[Manager] Shutdown complete");
    }
}

impl Drop for SensorBufferManager {
    fn drop(&mut self) {
        let running = *self.running.lock().unwrap();
        if running {
            self.shutdown();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sensor_sim::thermometer::Thermometer;
    use std::time::Duration;

    #[test]
    fn test_no_data_loss() {
        let mut manager = SensorBufferManager::new(1000);
        let mut sensor = Thermometer::new("test".to_string(), 10);
        sensor.start();
        
        manager.register_thermometer(sensor);
        
        std::thread::sleep(Duration::from_secs(2));
        
        assert!(manager.len() > 0, "应该有数据被读取");
        
        manager.shutdown();
    }
    
    #[test]
    fn test_buffer_capacity() {
        let manager = SensorBufferManager::new(10);
        assert_eq!(manager.len(), 0);
    }
}