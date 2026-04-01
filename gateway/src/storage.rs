use std::fs::{File, OpenOptions};
use std::io::{Write, BufWriter};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use crate::aggregation::AggregatedFrame;

pub struct DataStorage {
    data_dir: PathBuf,
    writer: Arc<Mutex<BufWriter<File>>>,
}

impl DataStorage {
    pub fn new(data_dir: &str) -> std::io::Result<Self> {
        let path = PathBuf::from(data_dir);
        
        if !path.exists() {
            std::fs::create_dir_all(&path)?;
        }
        
        let timestamp = chrono::Local::now().format("%Y%m%d_%H%M%S");
        let filename = path.join(format!("sensor_data_{}.csv", timestamp));
        
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .append(true)
            .open(&filename)?;
        
        let writer = BufWriter::new(file);
        
        Ok(DataStorage {
            data_dir: path,
            writer: Arc::new(Mutex::new(writer)),
        })
    }
    
    pub fn write_frame(&self, frame: &AggregatedFrame) -> std::io::Result<()> {
        let mut writer = self.writer.lock().unwrap();
        
        
        for (sensor_id, stats) in &frame.stats {
            let line = format!(
                "{},{},{},{:.2},{:.2},{:.2},{:.2},{}\n",
                frame.frame_id,
                sensor_id,
                stats.count,
                stats.mean,
                stats.min,
                stats.max,
                stats.stddev(),
                chrono::Local::now().timestamp()
            );
            writer.write_all(line.as_bytes())?;
        }
        
        writer.flush()?;
        Ok(())
    }
    
    pub fn write_frames(&self, frames: &[AggregatedFrame]) -> std::io::Result<()> {
        for frame in frames {
            self.write_frame(frame)?;
        }
        println!("[Storage] Wrote {} frames to disk", frames.len());
        Ok(())
    }
    
    pub fn get_data_dir(&self) -> &PathBuf {
        &self.data_dir
    }
}

impl Drop for DataStorage {
    fn drop(&mut self) {
        if let Ok(mut writer) = self.writer.lock() {
            let _ = writer.flush();
        }
    }
}