
// Web 框架 - 用于构建 HTTP 服务器和 API 路由
use axum::{
    response::{Json, Response},// JSON 响应和通用响应类型
    routing::{delete, get, post}, // HTTP 方法路由：删除、获取、提交
    Router,// 路由器 - 将 URL 路径映射到处理函数
};

// 请求数据提取器 - 从 HTTP 请求中提取参数
use axum::extract::{Path, State};
// Path - 从 URL 路径中提取参数，如 /queues/{name}
// State - 从应用程序状态中提取共享数据

// HTTP 状态码 - 表示请求结果（200成功、404未找到等）
use axum::http::StatusCode;

// 日期时间处理 - 用于时间戳和时长计算
use chrono::{DateTime, Utc};
// DateTime - 日期时间类型
// Utc - 世界统一时间

// 监控指标系统 - 用于收集和暴露性能指标
use prometheus::{TextEncoder, Encoder};
// TextEncoder - 将指标编码为文本格式（Prometheus 格式）
// Encoder - 编码器 trait

// 本项目的主要业务逻辑 - 队列管理的核心实现
use rsqueue::*;

// JSON 序列化 - 自动将 Rust 结构体转换为 JSON
use serde::Serialize;


// 标准库工具
use std::{path::PathBuf, time::SystemTime};
// PathBuf - 文件路径操作
// SystemTime - 系统时间（用于计算运行时长）


// CORS 跨域支持 - 允许网页从不同域名访问此 API
use tower_http::cors::CorsLayer;

// 日志系统 - 用于输出运行日志和信息
use tracing::info;

#[derive(Serialize)]// 自动生成"转成JSON"的能力
struct HealthStatus {
    status: String, // 🟢 营业状态："健康" / "故障"
    timestamp: DateTime<Utc>, // 🕒 检查时间：2024-01-15 10:30:00
    uptime_seconds: u64,// ⏱️ 持续营业：3600秒（开业1小时）
    version: String, // 📦 软件版本："v1.0.0"
    active_queues: usize, // 📮 活跃邮箱数：3个
    total_messages: usize,// ✉️ 总信件数：150封
}

#[derive(Serialize)]// 自动生成JSON转换能力
struct MetricsSummary {// 定义业务统计汇总报告
    timestamp: DateTime<Utc>,      // 🕒 统计时间
    messages_enqueued_total: u64,  // 📥 累计收信总数
    messages_dequeued_total: u64,    // 📤 累计取信总数
    messages_deleted_total: u64,    // 🗑️ 累计删除总数
    duplicate_messages_rejected_total: u64, // ❌ 累计拒收重复信
    messages_expired_total: u64,// ⏰ 累计超时信数
    queues_created_total: u64, // 📮 累计创建邮箱数
    queues_deleted_total: u64,// 🗑️ 累计删除邮箱数
    queues_purged_total: u64, // 🧹 累计清空邮箱数
    active_queues: i64, // 📋 当前活跃邮箱数
    total_messages_pending: i64, // ⏳ 当前待处理信数
    total_messages_in_flight: i64, // 🚚 当前运送中信数
    http_requests_total: u64, // 🌐 累计API请求数
}


#[derive(Serialize)]// 自动生成JSON转换能力
struct QueueMetrics { // 定义单个邮箱的详细状态报告
    name: String,// 📛 邮箱名称
    messages_pending: usize,// ⏳ 待处理信件数
    messages_in_flight: usize, // 🚚 运送中信件数  
    total_size: usize, // 📊 信件总数
    visible_messages: usize, // 👀 可见信件数
    dedup_cache_size: usize, // 🔍 去重缓存大小
    created_at: DateTime<Utc>, // 🎂 创建时间
    visibility_timeout_seconds: u64, // ⏰ 隐藏超时时长
    enable_deduplication: bool,// 🚫 是否开启去重
}


static START_TIME: std::sync::OnceLock<SystemTime> = std::sync::OnceLock::new();

async fn health_check(State(state): State<AppState>) -> Json<HealthStatus> {
    // 📊 步骤1：更新全局统计数据
    // 问：现在有多少生意？更新一下数字

    state.update_global_metrics().await;
    // ⏰ 步骤2：计算开业了多久
    // 如果还没记录开业时间，就记下现在的时间（程序第一次启动时）
    let start_time = START_TIME.get_or_init(|| SystemTime::now());
    // 计算从开业到现在经过了多少秒
    let uptime = start_time.elapsed().unwrap_or_default();
    // 📦 步骤3：统计当前的业务量
    // 拿到所有邮箱的名单（只读，不影响其他人操作）
    let queues = state.queues.read().await;
    // 数一数所有邮箱里总共有多少封信
    let total_messages: usize = queues.values()
        .map(|q| q.size())// 问每个邮箱：你有多少信？
        .sum(); // 把数字加起来
    // 📄 步骤4：生成健康报告（JSON格式）
    Json(HealthStatus {
        status: "healthy".to_string(), // 🟢 营业状态：健康
        timestamp: Utc::now(), // 🕒 检查时间：现在
        uptime_seconds: uptime.as_secs(), // ⏱️ 开业时长：多少秒
        version: env!("CARGO_PKG_VERSION").to_string(),// 📦 软件版本
        active_queues: queues.len(),// 📮 活跃邮箱数
        total_messages, // ✉️ 总信件数
    })
}

async fn get_metrics() -> Response {
    // 🖨️ 步骤1：准备报表打印机
    // 专门打印 Prometheus 格式的打印机
    let encoder = TextEncoder::new();
    // 📈 步骤2：收集所有业务统计数据
    // 从全局统计中心拿到所有生意数据
    let metric_families = get_metrics_registry().gather();
    // 📄 步骤3：准备打印纸（空的内存空间）
    let mut buffer = Vec::new();


    // 🖨️ 步骤4：用打印机把数据打印到纸上
    if encoder.encode(&metric_families, &mut buffer).is_ok() {


        // ✅ 打印成功！
        // 把打印好的数据转成字符串（机器能读的文本）
        let body_string = String::from_utf8_lossy(&buffer).to_string();
        // 📦 步骤5：打包成HTTP响应返回
        Response::builder()
            .header("Content-Type", "text/plain; version=0.0.4")// 告诉浏览器这是纯文本

            .body(body_string.into())// 把报表数据放进响应体
            .unwrap()// 确定打包成功
    } else {

        // ❌ 打印失败！

        // 返回错误响应：服务器内部错误（500）

        Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)// 设置错误码：500

            .body("Failed to encode metrics".into())// 错误信息：生成报表失败

            .unwrap()
    }
}

async fn get_metrics_summary() -> Json<MetricsSummary> {
    Json(MetricsSummary {
        timestamp: Utc::now(), 
        // 报告时间：现在

        messages_enqueued_total: get_messages_enqueued_total(),
        // 总收入：收了多少信

        messages_dequeued_total: get_messages_dequeued_total(),
        // 总支出：取了多少信

        messages_deleted_total: get_messages_deleted_total(),
        // 完成订单：成功送达的信

        duplicate_messages_rejected_total: get_duplicate_messages_rejected_total(),
        // 拒绝订单：拒收的重复信

        messages_expired_total: get_messages_expired_total(),
        // 超时订单：超时未送达的信

        queues_created_total: get_queues_created_total(),
        // 开店总数：开过多少邮箱

        queues_deleted_total: get_queues_deleted_total(),
        // 关店总数：删掉多少邮箱

        queues_purged_total: get_queues_purged_total(),
         // 清仓次数：清空邮箱次数

        active_queues: get_active_queues(),
        // 现有店铺：当前活跃邮箱数

        total_messages_pending: get_total_messages_pending(),
        // 待处理订单：当前待处理信数

        total_messages_in_flight: get_total_messages_in_flight(),
        // 运送中订单：当前运送中信数

        http_requests_total: get_http_requests_total(),
        // 接待客户数：累计API请求数

    })
}

async fn get_queue_metrics(
    State(state): State<AppState>,
    // 整个快递站的资料库

    Path(queue_name): Path<String>,
    // 你要查的邮箱名字

) -> Result<Json<QueueMetrics>, StatusCode> {
    // 1. 打开邮箱名单（只看不修改）
    let queues = state.queues.read().await;

    // 2. 找找有没有这个邮箱
    if let Some(queue) = queues.get(&queue_name) {
         // 找到了！整理它的详细资料
        Ok(Json(QueueMetrics {
            name: queue_name,
            // 名字
            messages_pending: queue.messages.len(),
            // 待处理信件数
            messages_in_flight: queue.in_flight.len(),
            // 运送中信件数
            total_size: queue.size(),
            // 信件总数
            visible_messages: queue.get_visible_count(),
            // 可见信件数
            dedup_cache_size: queue.get_dedup_cache_size(),
            // 去重缓存大小
            created_at: queue.spec.created_at,
            // 创建时间
            visibility_timeout_seconds: queue.spec.visibility_timeout_seconds,
            // 隐藏超时时长
            enable_deduplication: queue.spec.enable_deduplication,
            // 是否开启去重
        }))
    } else {
        Err(StatusCode::NOT_FOUND)
    }
}



#[tokio::main]// 🚀 开启异步模式：让店铺能同时接待多个顾客
async fn main() {

    // 📝 步骤1：挂上营业日志牌
    // 开始记录所有营业活动，方便以后查看
    tracing_subscriber::fmt::init();


    // 📁 步骤2：准备档案室
    // 在 ./queue_specs 文件夹存放所有邮箱的配置文件
    let storage_path = PathBuf::from("./queue_specs");
    
    // 创建快递站的总管理状态（知道所有邮箱和信件）
    let state = AppState::new(storage_path);
    
    // 🏗️ 步骤3：布置服务窗口（设置所有API接口）
    let app = Router::new()
        // 🏥 健康监测区 - 检查店铺运营状况
        .route("/health", get(health_check))// 健康检查：店铺是否正常
        .route("/metrics", get(get_metrics))// 机器报表：给监控系统的数据
        .route("/metrics/summary", get(get_metrics_summary)) // 人工报表：给人看的统计数据
        .route("/queues/:name/metrics", get(get_queue_metrics))// 单个邮箱报告：查看某个邮箱详情
        
        // 📮 邮箱管理区 - 管理各个邮箱
        .route("/queues", post(create_queue))// 开设新邮箱
        .route("/queues", get(list_queues)) // 查看所有邮箱列表
        .route("/queues/:name", delete(delete_queue))// 关闭某个邮箱
        .route("/queues/:name/purge", post(purge_queue))// 清空某个邮箱的所有信
        
        // ✉️ 信件操作区 - 处理信件收发
        .route("/queues/:name/messages", post(enqueue_message))// 往邮箱寄一封信
        .route("/queues/:name/messages/batch", post(enqueue_batch))// 批量寄多封信
        .route("/queues/:name/messages/get", post(get_messages))// 从邮箱取信
        .route("/queues/:name/messages/:receipt_handle", delete(delete_message))// 确认信已送达
        
        // 🌐 步骤3.1：设置跨区域服务许可
        // 允许网页从其他域名访问我们的API（比如从网站调用）
        .layer(CorsLayer::permissive())
        // 📋 步骤3.2：把店铺管理资料交给所有服务窗口
        .with_state(state);
    // 🌐 步骤4：租用营业场地
    // 在 0.0.0.0:3000 地址开店（所有人都能访问的3000端口）
    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000")
        .await
        .unwrap(); // 如果租不到场地，程序就开不了业
    

    // 🎉 步骤5：正式开业！
    // 在日志中记录：快递站已在 http://0.0.0.0:3000 开业
    info!("RSQueue server running on http://0.0.0.0:3000");
   
    axum::serve(listener, app).await.unwrap();
    
}
