// 复制 Queue 结构体和所有 impl Queue 方法


// src/queue.rs
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use chrono::{DateTime, Duration, Utc};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, VecDeque};
use uuid::Uuid;

use crate::models::{Message, QueueSpec};
use crate::metrics::*;

// 作用：消息队列的核心数据结构
// 比喻：快递站的一个邮箱
#[derive(Debug)]
pub struct Queue {
    pub spec: QueueSpec,
    pub messages: VecDeque<Message>,
    pub in_flight: HashMap<Uuid, Message>, // receipt_handle -> Message
    pub dedup_hashes: HashMap<String, DateTime<Utc>>, // content_hash -> expiry time
}

// 队列的业务逻辑实现
impl Queue {
    pub fn new(name: String, visibility_timeout_seconds: u64, enable_deduplication: bool, deduplication_window_seconds: u64) -> Self {
        Self {
            spec: QueueSpec {
                name,
                created_at: Utc::now(),
                visibility_timeout_seconds,
                enable_deduplication,
                deduplication_window_seconds,
            },
            messages: VecDeque::new(),
            in_flight: HashMap::new(),
            dedup_hashes: HashMap::new(),
        }
    }

    pub fn compute_content_hash(content: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(content.as_bytes());
        let hash = hasher.finalize();
        BASE64.encode(hash)
    }

    fn clean_expired_dedup_hashes(&mut self) {
        let now = Utc::now();
        self.dedup_hashes.retain(|_, expiry| *expiry > now);
    }

    pub fn enqueue(&mut self, content: String) -> Result<Uuid, String> {
        let _timer = OPERATION_DURATION.start_timer();
        let content_hash = Self::compute_content_hash(&content);
        
        // Check for deduplication if enabled
        if self.spec.enable_deduplication {
            self.clean_expired_dedup_hashes();
            
            if self.dedup_hashes.contains_key(&content_hash) {
                DUPLICATE_MESSAGES_REJECTED_TOTAL.inc();
                return Err(format!("Duplicate message detected (hash: {})", &content_hash[..8]));
            }
            
            // Add hash with expiry time
            let expiry = Utc::now() + Duration::seconds(self.spec.deduplication_window_seconds as i64);
            self.dedup_hashes.insert(content_hash.clone(), expiry);
        }
        
        let message = Message {
            id: Uuid::new_v4(),
            content,
            content_hash,
            created_at: Utc::now(),
            receipt_handle: None,
            visible_after: None,
        };
        let id = message.id;
        self.messages.push_back(message);
        MESSAGES_ENQUEUED_TOTAL.inc();
        Ok(id)
    }

    pub fn enqueue_batch(&mut self, contents: Vec<String>) -> Vec<Result<Uuid, String>> {
        contents.into_iter()
            .map(|content| self.enqueue(content))
            .collect()
    }

    pub fn dequeue(&mut self, count: usize) -> Vec<Message> {
        let _timer = OPERATION_DURATION.start_timer();
        let now = Utc::now();
        let visibility_timeout = Duration::seconds(self.spec.visibility_timeout_seconds as i64);
        
        // Clean expired dedup hashes periodically
        if self.spec.enable_deduplication {
            self.clean_expired_dedup_hashes();
        }
        
        // Atomically handle expired messages and dequeue new ones in a single operation
        // This ensures no other thread can interfere between checking expired and dequeuing
        
        // Step 1: Process expired messages atomically
        let mut expired_messages = Vec::new();
        let expired_handles: Vec<Uuid> = self
            .in_flight
            .iter()
            .filter_map(|(handle, msg)| {
                if msg.visible_after.map(|va| va <= now).unwrap_or(false) {
                    Some(*handle)
                } else {
                    None
                }
            })
            .collect();

        for handle in expired_handles {
            if let Some(mut msg) = self.in_flight.remove(&handle) {
                msg.receipt_handle = None;
                msg.visible_after = None;
                expired_messages.push(msg);
                MESSAGES_EXPIRED_TOTAL.inc();
            }
        }
        
        // Add expired messages back to the queue
        for msg in expired_messages {
            self.messages.push_back(msg);
        }

        // Step 2: Dequeue requested messages atomically
        let mut result = Vec::new();
        let mut messages_to_flight = Vec::new();
        
        for _ in 0..count {
            if let Some(mut msg) = self.messages.pop_front() {
                let receipt_handle = Uuid::new_v4();
                msg.receipt_handle = Some(receipt_handle);
                msg.visible_after = Some(now + visibility_timeout);
                messages_to_flight.push((receipt_handle, msg.clone()));
                result.push(msg);
                MESSAGES_DEQUEUED_TOTAL.inc();
            } else {
                break;
            }
        }
        
        // Add all messages to in_flight in one atomic batch
        for (handle, msg) in messages_to_flight {
            self.in_flight.insert(handle, msg);
        }
        
        result
    }

    pub fn delete_message(&mut self, receipt_handle: Uuid) -> bool {
        // When deleting a message, we keep its hash in dedup cache if dedup is enabled
        // This prevents the same message from being re-added during the dedup window
        let deleted = self.in_flight.remove(&receipt_handle).is_some();
        if deleted {
            MESSAGES_DELETED_TOTAL.inc();
        }
        deleted
    }

    pub fn purge(&mut self) {
        self.messages.clear();
        self.in_flight.clear();
        // Keep dedup hashes to prevent re-adding recently purged messages
    }

    pub fn size(&self) -> usize {
        self.messages.len() + self.in_flight.len()
    }
    
    // Thread-safe visibility check for monitoring
    pub fn get_visible_count(&self) -> usize {
        let now = Utc::now();
        let expired_count = self.in_flight.values()
            .filter(|msg| msg.visible_after.map(|va| va <= now).unwrap_or(false))
            .count();
        
        self.messages.len() + expired_count
    }

    pub fn get_dedup_cache_size(&self) -> usize {
        self.dedup_hashes.len()
    }
}

