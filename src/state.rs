// 复制 AppState 结构体和所有 impl AppState 方法
// src/state.rs
use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::queue::Queue;
use crate::models::QueueSpec;
use crate::metrics::*;

// 作用：应用程序的全局状态管理
// 比喻：快递站的总管理办公室
#[derive(Clone)]
pub struct AppState {
    pub queues: Arc<RwLock<HashMap<String, Queue>>>,
    pub storage_path: PathBuf,
}

impl AppState {
    pub fn new(storage_path: PathBuf) -> Self {
        // Initialize metrics registry
        crate::metrics::initialize_metrics();
        
        fs::create_dir_all(&storage_path).ok();
        let state = Self {
            queues: Arc::new(RwLock::new(HashMap::new())),
            storage_path,
        };
        
        // Load existing queue specs
        if let Ok(entries) = fs::read_dir(&state.storage_path) {
            for entry in entries.flatten() {
                if let Some(ext) = entry.path().extension() {
                    if ext == "json" {
                        if let Ok(content) = fs::read_to_string(entry.path()) {
                            if let Ok(spec) = serde_json::from_str::<QueueSpec>(&content) {
                                let queue = Queue {
                                    spec: spec.clone(),
                                    messages: VecDeque::new(),
                                    in_flight: HashMap::new(),
                                    dedup_hashes: HashMap::new(),
                                };
                                
                                // For tests, just insert directly without spawning
                                #[cfg(test)]
                                {
                                    use std::sync::Arc;
                                    let queues = Arc::clone(&state.queues);
                                    let name = spec.name.clone();
                                    tokio::task::block_in_place(move || {
                                        tokio::runtime::Handle::current().block_on(async move {
                                            let mut queues = queues.write().await;
                                            queues.insert(name, queue);
                                            ACTIVE_QUEUES.inc();
                                        });
                                    });
                                }
                                
                                #[cfg(not(test))]
                                {
                                    tokio::spawn({
                                        let queues = state.queues.clone();
                                        let name = spec.name.clone();
                                        async move {
                                            let mut queues = queues.write().await;
                                            queues.insert(name, queue);
                                            ACTIVE_QUEUES.inc();
                                        }
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }
        
        state
    }
    
    pub async fn update_global_metrics(&self) {
        let queues = self.queues.read().await;
        let mut total_pending = 0;
        let mut total_in_flight = 0;
        
        for queue in queues.values() {
            total_pending += queue.messages.len();
            total_in_flight += queue.in_flight.len();
        }
        
        ACTIVE_QUEUES.set(queues.len() as i64);
        TOTAL_MESSAGES_PENDING.set(total_pending as i64);
        TOTAL_MESSAGES_IN_FLIGHT.set(total_in_flight as i64);
    }

    pub async fn save_queue_spec(&self, spec: &QueueSpec) -> Result<(), std::io::Error> {
        let path = self.storage_path.join(format!("{}.json", spec.name));
        let content = serde_json::to_string_pretty(spec)?;
        fs::write(path, content)?;
        Ok(())
    }

    pub async fn delete_queue_spec(&self, name: &str) -> Result<(), std::io::Error> {
        let path = self.storage_path.join(format!("{}.json", name));
        fs::remove_file(path)?;
        Ok(())
    }
}