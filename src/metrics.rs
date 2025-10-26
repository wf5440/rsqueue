// src/metrics.rs
#![allow(dead_code)]
#![allow(unused_imports)]
use prometheus::{Histogram, IntCounter, IntGauge, Registry};

lazy_static::lazy_static! {
    pub static ref REGISTRY: Registry = Registry::new();
    
    // Queue operation metrics
    pub static ref MESSAGES_ENQUEUED_TOTAL: IntCounter = IntCounter::new(
        "rsqueue_messages_enqueued_total", 
        "Total number of messages enqueued"
    ).unwrap();
    
    pub static ref MESSAGES_DEQUEUED_TOTAL: IntCounter = IntCounter::new(
        "rsqueue_messages_dequeued_total", 
        "Total number of messages dequeued"
    ).unwrap();
    
    pub static ref MESSAGES_DELETED_TOTAL: IntCounter = IntCounter::new(
        "rsqueue_messages_deleted_total", 
        "Total number of messages deleted"
    ).unwrap();
    
    pub static ref DUPLICATE_MESSAGES_REJECTED_TOTAL: IntCounter = IntCounter::new(
        "rsqueue_duplicate_messages_rejected_total", 
        "Total number of duplicate messages rejected"
    ).unwrap();
    
    pub static ref MESSAGES_EXPIRED_TOTAL: IntCounter = IntCounter::new(
        "rsqueue_messages_expired_total", 
        "Total number of messages that expired and returned to queue"
    ).unwrap();
    
    // Queue management metrics
    pub static ref QUEUES_CREATED_TOTAL: IntCounter = IntCounter::new(
        "rsqueue_queues_created_total", 
        "Total number of queues created"
    ).unwrap();
    
    pub static ref QUEUES_DELETED_TOTAL: IntCounter = IntCounter::new(
        "rsqueue_queues_deleted_total", 
        "Total number of queues deleted"
    ).unwrap();
    
    pub static ref QUEUES_PURGED_TOTAL: IntCounter = IntCounter::new(
        "rsqueue_queues_purged_total", 
        "Total number of queues purged"
    ).unwrap();
    
    // Current state metrics
    pub static ref ACTIVE_QUEUES: IntGauge = IntGauge::new(
        "rsqueue_active_queues", 
        "Number of active queues"
    ).unwrap();
    
    pub static ref TOTAL_MESSAGES_PENDING: IntGauge = IntGauge::new(
        "rsqueue_total_messages_pending", 
        "Total number of pending messages across all queues"
    ).unwrap();
    
    pub static ref TOTAL_MESSAGES_IN_FLIGHT: IntGauge = IntGauge::new(
        "rsqueue_total_messages_in_flight", 
        "Total number of in-flight messages across all queues"
    ).unwrap();
    
    // Performance metrics
    pub static ref OPERATION_DURATION: Histogram = Histogram::with_opts(
        prometheus::HistogramOpts::new(
            "rsqueue_operation_duration_seconds",
            "Duration of queue operations in seconds"
        ).buckets(vec![0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0])
    ).unwrap();
    
    // HTTP metrics
    pub static ref HTTP_REQUESTS_TOTAL: IntCounter = IntCounter::new(
        "rsqueue_http_requests_total", 
        "Total number of HTTP requests"
    ).unwrap();
    
    pub static ref HTTP_REQUEST_DURATION: Histogram = Histogram::with_opts(
        prometheus::HistogramOpts::new(
            "rsqueue_http_request_duration_seconds",
            "Duration of HTTP requests in seconds"
        ).buckets(vec![0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0])
    ).unwrap();
}

// Metrics accessor functions
pub fn get_metrics_registry() -> &'static Registry {
    &REGISTRY
}

pub fn get_messages_enqueued_total() -> u64 {
    MESSAGES_ENQUEUED_TOTAL.get()
}

pub fn get_messages_dequeued_total() -> u64 {
    MESSAGES_DEQUEUED_TOTAL.get()
}

pub fn get_messages_deleted_total() -> u64 {
    MESSAGES_DELETED_TOTAL.get()
}

pub fn get_duplicate_messages_rejected_total() -> u64 {
    DUPLICATE_MESSAGES_REJECTED_TOTAL.get()
}

pub fn get_messages_expired_total() -> u64 {
    MESSAGES_EXPIRED_TOTAL.get()
}

pub fn get_queues_created_total() -> u64 {
    QUEUES_CREATED_TOTAL.get()
}

pub fn get_queues_deleted_total() -> u64 {
    QUEUES_DELETED_TOTAL.get()
}

pub fn get_queues_purged_total() -> u64 {
    QUEUES_PURGED_TOTAL.get()
}

pub fn get_active_queues() -> i64 {
    ACTIVE_QUEUES.get()
}

pub fn get_total_messages_pending() -> i64 {
    TOTAL_MESSAGES_PENDING.get()
}

pub fn get_total_messages_in_flight() -> i64 {
    TOTAL_MESSAGES_IN_FLIGHT.get()
}

pub fn get_http_requests_total() -> u64 {
    HTTP_REQUESTS_TOTAL.get()
}

pub fn initialize_metrics() {
    // Register all metrics with the global registry, ignoring AlreadyReg errors
    let _ = REGISTRY.register(Box::new(MESSAGES_ENQUEUED_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(MESSAGES_DEQUEUED_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(MESSAGES_DELETED_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(DUPLICATE_MESSAGES_REJECTED_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(MESSAGES_EXPIRED_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(QUEUES_CREATED_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(QUEUES_DELETED_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(QUEUES_PURGED_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(ACTIVE_QUEUES.clone()));
    let _ = REGISTRY.register(Box::new(TOTAL_MESSAGES_PENDING.clone()));
    let _ = REGISTRY.register(Box::new(TOTAL_MESSAGES_IN_FLIGHT.clone()));
    let _ = REGISTRY.register(Box::new(OPERATION_DURATION.clone()));
    let _ = REGISTRY.register(Box::new(HTTP_REQUESTS_TOTAL.clone()));
    let _ = REGISTRY.register(Box::new(HTTP_REQUEST_DURATION.clone()));
}