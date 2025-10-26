// 复制所有 pub async fn 处理函数
// src/handlers.rs
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::Json,
};

use tracing::{error, info, warn};
use uuid::Uuid;

use crate::{
    AppState, QueueSpec, CreateQueueRequest, EnqueueRequest, BatchEnqueueRequest, 
    EnqueueResponse, BatchEnqueueResponse, GetMessagesRequest, QueueInfo, Message, Queue
};
use crate::metrics::*;

// 作用：创建一个新的消息队列
// 比喻：在汽车导航系统中创建一条新的路线
pub async fn create_queue(
    State(state): State<AppState>,
    Json(req): Json<CreateQueueRequest>,
) -> Result<Json<QueueSpec>, StatusCode> {
    let _timer = HTTP_REQUEST_DURATION.start_timer();
    HTTP_REQUESTS_TOTAL.inc();
    
    let mut queues = state.queues.write().await;
    
    if queues.contains_key(&req.name) {
        return Err(StatusCode::CONFLICT);
    }
    
    let queue = Queue::new(
        req.name.clone(), 
        req.visibility_timeout_seconds,
        req.enable_deduplication,
        req.deduplication_window_seconds
    );
    let spec = queue.spec.clone();
    
    if let Err(e) = state.save_queue_spec(&spec).await {
        error!("Failed to save queue spec: {}", e);
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    
    queues.insert(req.name, queue);
    QUEUES_CREATED_TOTAL.inc();
    ACTIVE_QUEUES.inc();
    info!("Created queue: {} (dedup: {})", spec.name, spec.enable_deduplication);
    
    Ok(Json(spec))
}

// 作用：列出所有现有的消息队列及其信息
// 比喻：在汽车导航系统中显示所有已保存的路线列表
pub async fn list_queues(State(state): State<AppState>) -> Json<Vec<QueueInfo>> {
    let _timer = HTTP_REQUEST_DURATION.start_timer();
    HTTP_REQUESTS_TOTAL.inc();
    
    let queues = state.queues.read().await;
    let info: Vec<QueueInfo> = queues
        .iter()
        .map(|(name, queue)| QueueInfo {
            name: name.clone(),
            size: queue.size(),
            created_at: queue.spec.created_at,
            visibility_timeout_seconds: queue.spec.visibility_timeout_seconds,
            enable_deduplication: queue.spec.enable_deduplication,
            deduplication_window_seconds: queue.spec.deduplication_window_seconds,
            dedup_cache_size: queue.get_dedup_cache_size(),
        })
        .collect();
    
    Json(info)
}

// 作用：删除指定的消息队列
// 比喻：在汽车导航系统中删除一条不再需要的路线
pub async fn delete_queue(
    State(state): State<AppState>,
    Path(queue_name): Path<String>,
) -> StatusCode {
    let _timer = HTTP_REQUEST_DURATION.start_timer();
    HTTP_REQUESTS_TOTAL.inc();
    
    let mut queues = state.queues.write().await;
    
    if queues.remove(&queue_name).is_some() {
        if let Err(e) = state.delete_queue_spec(&queue_name).await {
            error!("Failed to delete queue spec file: {}", e);
        }
        QUEUES_DELETED_TOTAL.inc();
        ACTIVE_QUEUES.dec();
        info!("Deleted queue: {}", queue_name);
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

// 作用：将单条消息添加到指定的队列中
// 比喻：在汽车导航系统中添加一个新的导航指令
pub async fn enqueue_message(
    State(state): State<AppState>,
    Path(queue_name): Path<String>,
    Json(req): Json<EnqueueRequest>,
) -> Result<Json<EnqueueResponse>, StatusCode> {
    let _timer = HTTP_REQUEST_DURATION.start_timer();
    HTTP_REQUESTS_TOTAL.inc();
    
    let mut queues = state.queues.write().await;
    
    if let Some(queue) = queues.get_mut(&queue_name) {
        match queue.enqueue(req.content) {
            Ok(id) => Ok(Json(EnqueueResponse { id, error: None })),
            Err(e) => {
                warn!("Failed to enqueue message: {}", e);
                Ok(Json(EnqueueResponse { 
                    id: Uuid::nil(), 
                    error: Some(e) 
                }))
            }
        }
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

// 作用：将多条消息批量添加到指定的队列中
// 比喻：在汽车导航系统中批量添加多个导航指令
pub async fn enqueue_batch(
    State(state): State<AppState>,
    Path(queue_name): Path<String>,
    Json(req): Json<BatchEnqueueRequest>,
) -> Result<Json<BatchEnqueueResponse>, StatusCode> {
    let _timer = HTTP_REQUEST_DURATION.start_timer();
    HTTP_REQUESTS_TOTAL.inc();
    
    let mut queues = state.queues.write().await;
    
    if let Some(queue) = queues.get_mut(&queue_name) {
        let results: Vec<EnqueueResponse> = queue
            .enqueue_batch(req.messages)
            .into_iter()
            .map(|result| match result {
                Ok(id) => EnqueueResponse { id, error: None },
                Err(e) => EnqueueResponse { 
                    id: Uuid::nil(), 
                    error: Some(e) 
                }
            })
            .collect();
        
        let successful = results.iter().filter(|r| r.error.is_none()).count();
        let failed = results.len() - successful;
        
        Ok(Json(BatchEnqueueResponse { 
            results, 
            successful, 
            failed 
        }))
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

// 作用：从指定的队列中获取消息
// 比喻：在汽车导航系统中获取当前的导航指令列表
pub async fn get_messages(
    State(state): State<AppState>,
    Path(queue_name): Path<String>,
    Json(req): Json<GetMessagesRequest>,
) -> Result<Json<Vec<Message>>, StatusCode> {
    let _timer = HTTP_REQUEST_DURATION.start_timer();
    HTTP_REQUESTS_TOTAL.inc();
    
    // Use a single write lock for the entire operation to ensure atomicity
    let mut queues = state.queues.write().await;
    
    if let Some(queue) = queues.get_mut(&queue_name) {
        // The dequeue operation is now fully atomic under the write lock
        let messages = queue.dequeue(req.count);
        Ok(Json(messages))
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}

// 作用：删除指定队列中的消息
// 比喻：在汽车导航系统中删除已完成的导航指令
pub async fn delete_message(
    State(state): State<AppState>,
    Path((queue_name, receipt_handle)): Path<(String, Uuid)>,
) -> StatusCode {
    let _timer = HTTP_REQUEST_DURATION.start_timer();
    HTTP_REQUESTS_TOTAL.inc();
    
    let mut queues = state.queues.write().await;
    
    if let Some(queue) = queues.get_mut(&queue_name) {
        if queue.delete_message(receipt_handle) {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::NOT_FOUND
        }
    } else {
        StatusCode::NOT_FOUND
    }
}

// 作用：清空指定的消息队列
// 比喻：在汽车导航系统中清除所有当前的导航指令
pub async fn purge_queue(
    State(state): State<AppState>,
    Path(queue_name): Path<String>,
) -> StatusCode {
    let _timer = HTTP_REQUEST_DURATION.start_timer();
    HTTP_REQUESTS_TOTAL.inc();
    
    let mut queues = state.queues.write().await;
    
    if let Some(queue) = queues.get_mut(&queue_name) {
        queue.purge();
        QUEUES_PURGED_TOTAL.inc();
        info!("Purged queue: {}", queue_name);
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}