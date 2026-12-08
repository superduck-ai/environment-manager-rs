//! HTTP 客户端、会话事件和后端适配器。
//!
//! 模块保持 边界，但使用异步 Reqwest 和 `CancellationToken` 表达 context 取消。
//! 所有 wire DTO 都显式声明 serde 名称，避免 Rust 字段命名影响现有后端协议。

mod ccr_backend;
mod client;
mod get_session_context;
mod noop_backend;
mod retry;
mod session_ingress_backend;
mod session_ingress_client;
mod session_ingress_types;
mod tls;
mod types;
mod work_client;

pub use ccr_backend::CCRBackend;
pub(crate) use client::read_response_body;
pub use client::{ApiError, ClientOptions, HttpClient};
pub use get_session_context::SessionsClient;
pub use noop_backend::NoopBackend;
pub use retry::RetryConfig;
pub use session_ingress_backend::SessionIngressBackend;
pub use session_ingress_client::HttpSessionIngressClient;
pub use session_ingress_types::{
    new_env_manager_log_event, new_env_manager_log_event_data, new_result_event,
    new_synthetic_assistant_message,
};
pub use tls::{build_reqwest_client, build_reqwest_client_builder, resolve_ca_bundle_path};
pub use types::*;
pub use work_client::WorkClient;

#[cfg(test)]
#[path = "client_test.rs"]
mod client_test;
