//! 工具调用结束后的本地 rclone VFS 写回排空。
//!
//! 当沙箱通过 `rclone-filestore` 挂载可写目录（`/mnt/session/outputs`、
//! `/mnt/user-data/outputs`、`/mnt/memory`）并在工具结束后立即 Pause 容器时，
//! 后台异步上传若未完成会被直接冻结。本模块在工具执行完成、结果上报之前，
//! 通过仅宿主管控进程可访问的本地 Unix Domain Socket 调用 rclone RC 接口，
//! 主动加速并等待可写 VFS 写回队列清零，同时跳过只读与非挂盘写入调用。

use bytes::Bytes;
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::net::UnixStream;
use tokio_util::sync::CancellationToken;

/// rclone RC Unix Domain Socket 路径环境变量名。
pub(super) const RCLONE_RC_SOCKET_ENV: &str = "RCLONE_RC_SOCKET";

const FLUSH_TIMEOUT: Duration = Duration::from_secs(30);
const FAILED_ITEM_WAIT_LIMIT: Duration = Duration::from_secs(5);
const RC_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_INITIAL: Duration = Duration::from_millis(15);
const POLL_MAX: Duration = Duration::from_millis(50);
const IMMEDIATE_EXPIRY_SECONDS: f64 = -1_000_000_000.0;

const WRITABLE_MOUNT_PREFIXES: &[&str] = &[
    "/mnt/session/outputs",
    "/mnt/user-data/outputs",
    "/mnt/memory",
];

#[derive(Clone, Debug)]
pub(super) struct RcloneFlusher {
    socket_path: Option<PathBuf>,
    flush_timeout: Duration,
    failed_wait_limit: Duration,
}

#[derive(Deserialize)]
struct VfsListResponse {
    #[serde(default)]
    vfses: Vec<String>,
}

#[derive(Deserialize)]
struct VfsStatsResponse {
    #[serde(rename = "diskCache", default)]
    disk_cache: Option<VfsDiskCacheStats>,
    #[serde(default)]
    opt: Option<VfsOptions>,
}

#[derive(Deserialize, Default)]
struct VfsDiskCacheStats {
    #[serde(rename = "uploadsQueued", default)]
    uploads_queued: u64,
    #[serde(rename = "uploadsInProgress", default)]
    uploads_in_progress: u64,
}

#[derive(Deserialize, Default)]
struct VfsOptions {
    #[serde(rename = "ReadOnly", default)]
    read_only: bool,
}

#[derive(Deserialize)]
struct VfsQueueResponse {
    #[serde(default)]
    queue: Vec<VfsQueueItem>,
}

#[derive(Deserialize)]
struct VfsQueueItem {
    #[serde(default)]
    name: String,
    id: u64,
    #[serde(default)]
    expiry: f64,
    #[serde(default)]
    tries: u64,
    #[serde(default)]
    uploading: bool,
}

impl RcloneFlusher {
    /// 从环境变量 `RCLONE_RC_SOCKET` 读取配置并构造排空器；未配置时自动禁用。
    pub(super) fn from_env() -> Self {
        let socket_path = std::env::var_os(RCLONE_RC_SOCKET_ENV)
            .map(PathBuf::from)
            .filter(|path| !path.as_os_str().is_empty());
        Self::new(socket_path)
    }

    /// 构造一个禁用状态的排空器，用于未启用 RC 的场景或单元测试。
    #[cfg(test)]
    pub(super) fn disabled() -> Self {
        Self::new(None)
    }

    /// 按指定 socket 路径与默认超时构造排空器。
    pub(super) fn new(socket_path: Option<PathBuf>) -> Self {
        Self {
            socket_path,
            flush_timeout: FLUSH_TIMEOUT,
            failed_wait_limit: FAILED_ITEM_WAIT_LIMIT,
        }
    }

    /// 按需在工具调用结束后触发并等待 rclone 可写 VFS 队列排空。
    pub(super) async fn flush_for_call(
        &self,
        tool: &str,
        input: &Value,
        cancel: &CancellationToken,
    ) {
        let Some(socket_path) = self.socket_path.as_deref() else {
            return;
        };
        if cancel.is_cancelled() || !should_flush_call(tool, input).await {
            return;
        }
        if !tokio::fs::try_exists(socket_path).await.unwrap_or(false) {
            return;
        }
        if let Err(error) = self.flush_all(socket_path, cancel).await {
            tracing::warn!(
                socket = %socket_path.display(),
                tool = %tool,
                error = %error,
                "rclone VFS flush did not complete cleanly before tool result report"
            );
        }
    }

    /// 遍历全部可写 VFS，主动触发非临时文件立即上传并轮询直至写回队列清零。
    async fn flush_all(
        &self,
        socket_path: &Path,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        let vfses = self.list_vfs(socket_path, cancel).await?;
        if vfses.is_empty() {
            return Ok(());
        }
        let mut writable = Vec::new();
        for fs in vfses {
            let stats = self.vfs_stats(socket_path, &fs, cancel).await?;
            if stats.opt.as_ref().is_some_and(|opt| opt.read_only) {
                continue;
            }
            if has_pending_uploads(&stats) {
                writable.push(fs);
            }
        }
        if writable.is_empty() {
            return Ok(());
        }

        let started = Instant::now();
        let mut failed_only_since: Option<Instant> = None;
        let mut poll_delay = POLL_INITIAL;

        loop {
            let mut still_pending = Vec::new();
            let mut has_fresh_or_active = false;
            for fs in &writable {
                if cancel.is_cancelled() {
                    return Ok(());
                }
                let stats = self.vfs_stats(socket_path, fs, cancel).await?;
                if !has_pending_uploads(&stats) {
                    continue;
                }
                let queue = self.vfs_queue(socket_path, fs, cancel).await?;
                let mut vfs_has_fresh_or_active = stats
                    .disk_cache
                    .as_ref()
                    .is_some_and(|cache| cache.uploads_in_progress > 0);
                for item in queue {
                    if item.uploading {
                        vfs_has_fresh_or_active = true;
                        continue;
                    }
                    if item.tries == 0 {
                        vfs_has_fresh_or_active = true;
                        if !is_atomic_temp_name(&item.name) && item.expiry > 0.0 {
                            let _ = self
                                .set_queue_expiry(socket_path, fs, item.id, cancel)
                                .await;
                        }
                    }
                }
                if vfs_has_fresh_or_active {
                    has_fresh_or_active = true;
                }
                still_pending.push(fs.clone());
            }

            if still_pending.is_empty() {
                return Ok(());
            }
            if started.elapsed() >= self.flush_timeout {
                return Err(format!(
                    "timed out after {:?} waiting for rclone VFS flush ({} mount(s) still pending)",
                    self.flush_timeout,
                    still_pending.len()
                ));
            }
            if has_fresh_or_active {
                failed_only_since = None;
            } else {
                let since = *failed_only_since.get_or_insert_with(Instant::now);
                if since.elapsed() >= self.failed_wait_limit {
                    return Err(format!(
                        "rclone VFS uploads remained in retry backoff for {:?}",
                        self.failed_wait_limit
                    ));
                }
            }

            writable = still_pending;
            tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                () = tokio::time::sleep(poll_delay) => {}
            }
            poll_delay = (poll_delay + Duration::from_millis(10)).min(POLL_MAX);
        }
    }

    /// 调用 rclone RC `/vfs/list` 获取当前所有活跃 VFS 名称。
    async fn list_vfs(
        &self,
        socket_path: &Path,
        cancel: &CancellationToken,
    ) -> Result<Vec<String>, String> {
        let response: VfsListResponse = self
            .post_json(socket_path, "/vfs/list", &json!({}), cancel)
            .await?;
        Ok(response.vfses)
    }

    /// 调用 rclone RC `/vfs/stats` 查询指定 VFS 的只读属性与待上传计数。
    async fn vfs_stats(
        &self,
        socket_path: &Path,
        fs: &str,
        cancel: &CancellationToken,
    ) -> Result<VfsStatsResponse, String> {
        self.post_json(socket_path, "/vfs/stats", &json!({ "fs": fs }), cancel)
            .await
    }

    /// 调用 rclone RC `/vfs/queue` 查询指定 VFS 当前写回队列条目。
    async fn vfs_queue(
        &self,
        socket_path: &Path,
        fs: &str,
        cancel: &CancellationToken,
    ) -> Result<Vec<VfsQueueItem>, String> {
        let response: VfsQueueResponse = self
            .post_json(socket_path, "/vfs/queue", &json!({ "fs": fs }), cancel)
            .await?;
        Ok(response.queue)
    }

    /// 调用 rclone RC `/vfs/queue-set-expiry` 将队列条目到期时间置为立即上传。
    async fn set_queue_expiry(
        &self,
        socket_path: &Path,
        fs: &str,
        id: u64,
        cancel: &CancellationToken,
    ) -> Result<(), String> {
        let _: Value = self
            .post_json(
                socket_path,
                "/vfs/queue-set-expiry",
                &json!({
                    "fs": fs,
                    "id": id,
                    "expiry": IMMEDIATE_EXPIRY_SECONDS,
                    "relative": false,
                }),
                cancel,
            )
            .await?;
        Ok(())
    }

    /// 通过本地 Unix Domain Socket 发送单次 HTTP/1.1 JSON POST 请求并解码响应。
    async fn post_json<T: for<'de> Deserialize<'de>>(
        &self,
        socket_path: &Path,
        uri_path: &str,
        payload: &Value,
        cancel: &CancellationToken,
    ) -> Result<T, String> {
        let body_bytes =
            serde_json::to_vec(payload).map_err(|error| format!("encode rc payload: {error}"))?;
        let request_future = async {
            let stream = UnixStream::connect(socket_path)
                .await
                .map_err(|error| format!("connect rc socket: {error}"))?;
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(|error| format!("rc http1 handshake: {error}"))?;
            let driver = tokio::spawn(async move {
                let _ = connection.await;
            });
            let request = Request::builder()
                .method(Method::POST)
                .uri(uri_path)
                .header(http::header::HOST, "localhost")
                .header(http::header::CONTENT_TYPE, "application/json")
                .body(Full::new(Bytes::from(body_bytes)))
                .map_err(|error| format!("build rc request: {error}"))?;
            let response = sender
                .send_request(request)
                .await
                .map_err(|error| format!("send rc request {uri_path}: {error}"))?;
            let status = response.status();
            let raw = response
                .into_body()
                .collect()
                .await
                .map_err(|error| format!("read rc response {uri_path}: {error}"))?
                .to_bytes();
            driver.abort();
            if status != StatusCode::OK {
                return Err(format!(
                    "rc {uri_path} returned {status}: {}",
                    String::from_utf8_lossy(&raw)
                ));
            }
            serde_json::from_slice::<T>(&raw)
                .map_err(|error| format!("decode rc response {uri_path}: {error}"))
        };

        tokio::select! {
            () = cancel.cancelled() => Err("flush cancelled".to_owned()),
            result = tokio::time::timeout(RC_REQUEST_TIMEOUT, request_future) => {
                result.map_err(|_| format!("rc request {uri_path} timed out"))?
            }
        }
    }
}

/// 判断一次工具调用是否可能向可写 rclone 挂载目录写入文件。
async fn should_flush_call(tool: &str, input: &Value) -> bool {
    match tool {
        "read" | "file_read" | "grep" | "grep_run" | "glob" | "glob_run" => false,
        "write" | "file_write" | "edit" | "file_edit" => {
            let Some(raw_path) = extract_file_path(input) else {
                return true;
            };
            path_may_target_writable_mount(raw_path).await
        }
        _ => true,
    }
}

/// 从文件工具输入参数中提取目标文件路径（兼容标准名与别名字段）。
fn extract_file_path(input: &Value) -> Option<&str> {
    input
        .get("file_path")
        .or_else(|| input.get("path"))
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
}

/// 判断给定路径（含符号链接解析）是否可能落入可写 rclone 挂载目录。
async fn path_may_target_writable_mount(raw_path: &str) -> bool {
    let path = Path::new(raw_path);
    if !path.is_absolute() {
        return true;
    }
    if path
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return true;
    }
    if matches_writable_mount_prefix(path) {
        return true;
    }
    if let Ok(resolved) = tokio::fs::canonicalize(path).await {
        return matches_writable_mount_prefix(&resolved);
    }
    if let Some(parent) = path.parent()
        && let Ok(resolved_parent) = tokio::fs::canonicalize(parent).await
    {
        return matches_writable_mount_prefix(&resolved_parent);
    }
    false
}

/// 检查路径是否位于任一可写 rclone 挂载前缀之下。
fn matches_writable_mount_prefix(path: &Path) -> bool {
    WRITABLE_MOUNT_PREFIXES
        .iter()
        .any(|prefix| path.starts_with(prefix))
}

/// 判断 VFS 统计信息中是否仍有排队或上传中的脏文件。
fn has_pending_uploads(stats: &VfsStatsResponse) -> bool {
    stats
        .disk_cache
        .as_ref()
        .is_some_and(|cache| cache.uploads_queued > 0 || cache.uploads_in_progress > 0)
}

/// 判断队列条目是否为内置原子写入产生的 `.tmp.*` 临时文件，避免并发场景下抢跑上传。
fn is_atomic_temp_name(name: &str) -> bool {
    Path::new(name)
        .file_name()
        .and_then(|segment| segment.to_str())
        .is_some_and(|segment| segment.starts_with(".tmp."))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, extract::State, routing::post};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::net::UnixListener;
    use tokio::sync::Mutex;

    #[derive(Default)]
    struct MockRcState {
        list_calls: AtomicUsize,
        stats_calls: AtomicUsize,
        expiry_calls: Mutex<Vec<(String, u64, f64, bool)>>,
        queue: Mutex<Vec<MockQueueItem>>,
    }

    #[derive(Clone)]
    struct MockQueueItem {
        name: String,
        id: u64,
        expiry: f64,
        tries: u64,
        uploading: bool,
        complete_on_expiry: bool,
    }

    async fn spawn_mock_rc(state: Arc<MockRcState>) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let socket_path = dir.path().join("rc.sock");
        let listener = UnixListener::bind(&socket_path).unwrap();
        let app = Router::new()
            .route(
                "/vfs/list",
                post(|State(state): State<Arc<MockRcState>>| async move {
                    state.list_calls.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "vfses": ["fs_1_ro:/uploads", "fs_1_rw:/outputs"]
                    }))
                }),
            )
            .route(
                "/vfs/stats",
                post(
                    |State(state): State<Arc<MockRcState>>, Json(body): Json<Value>| async move {
                        state.stats_calls.fetch_add(1, Ordering::SeqCst);
                        let fs = body["fs"].as_str().unwrap_or_default();
                        if fs.contains("_ro:") {
                            return Json(json!({
                                "opt": { "ReadOnly": true },
                                "diskCache": { "uploadsQueued": 0, "uploadsInProgress": 0 }
                            }));
                        }
                        let queue = state.queue.lock().await;
                        let queued = queue.iter().filter(|item| !item.uploading).count();
                        let in_progress = queue.iter().filter(|item| item.uploading).count();
                        Json(json!({
                            "opt": { "ReadOnly": false },
                            "diskCache": {
                                "uploadsQueued": queued,
                                "uploadsInProgress": in_progress
                            }
                        }))
                    },
                ),
            )
            .route(
                "/vfs/queue",
                post(|State(state): State<Arc<MockRcState>>| async move {
                    let queue = state.queue.lock().await;
                    let items: Vec<Value> = queue
                        .iter()
                        .map(|item| {
                            json!({
                                "name": item.name,
                                "id": item.id,
                                "expiry": item.expiry,
                                "tries": item.tries,
                                "uploading": item.uploading
                            })
                        })
                        .collect();
                    Json(json!({ "queue": items }))
                }),
            )
            .route(
                "/vfs/queue-set-expiry",
                post(
                    |State(state): State<Arc<MockRcState>>, Json(body): Json<Value>| async move {
                        let fs = body["fs"].as_str().unwrap_or_default().to_owned();
                        let id = body["id"].as_u64().unwrap_or_default();
                        let expiry = body["expiry"].as_f64().unwrap_or_default();
                        let relative = body["relative"].as_bool().unwrap_or(true);
                        state
                            .expiry_calls
                            .lock()
                            .await
                            .push((fs, id, expiry, relative));
                        let mut queue = state.queue.lock().await;
                        queue.retain(|item| !(item.id == id && item.complete_on_expiry));
                        Json(json!({}))
                    },
                ),
            )
            .with_state(state);

        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (dir, socket_path)
    }

    #[tokio::test]
    async fn skips_read_and_non_mount_write_tools() {
        let state = Arc::new(MockRcState::default());
        let (_dir, socket_path) = spawn_mock_rc(state.clone()).await;
        let flusher = RcloneFlusher::new(Some(socket_path));
        let cancel = CancellationToken::new();

        flusher
            .flush_for_call(
                "read",
                &json!({"file_path": "/mnt/session/outputs/a.txt"}),
                &cancel,
            )
            .await;
        flusher
            .flush_for_call("grep", &json!({"pattern": "foo"}), &cancel)
            .await;
        flusher
            .flush_for_call("glob", &json!({"pattern": "*"}), &cancel)
            .await;
        flusher
            .flush_for_call(
                "write",
                &json!({"file_path": "/home/user/local.txt"}),
                &cancel,
            )
            .await;
        flusher
            .flush_for_call("edit", &json!({"file_path": "/tmp/scratch.txt"}), &cancel)
            .await;

        assert_eq!(state.list_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn triggers_immediate_expiry_and_waits_for_queue_drain() {
        let state = Arc::new(MockRcState::default());
        state.queue.lock().await.push(MockQueueItem {
            name: "report.txt".to_owned(),
            id: 42,
            expiry: 0.2,
            tries: 0,
            uploading: false,
            complete_on_expiry: true,
        });
        let (_dir, socket_path) = spawn_mock_rc(state.clone()).await;
        let flusher = RcloneFlusher::new(Some(socket_path));
        let cancel = CancellationToken::new();

        flusher
            .flush_for_call(
                "write",
                &json!({"file_path": "/mnt/session/outputs/report.txt"}),
                &cancel,
            )
            .await;

        let calls = state.expiry_calls.lock().await.clone();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, "fs_1_rw:/outputs");
        assert_eq!(calls[0].1, 42);
        assert!(calls[0].2 < 0.0);
        assert!(!calls[0].3);
        assert!(state.queue.lock().await.is_empty());
    }

    #[tokio::test]
    async fn does_not_accelerate_atomic_temp_files_from_concurrent_writes() {
        let state = Arc::new(MockRcState::default());
        state.queue.lock().await.push(MockQueueItem {
            name: "subdir/.tmp.other.12345".to_owned(),
            id: 7,
            expiry: 0.2,
            tries: 0,
            uploading: false,
            complete_on_expiry: false,
        });
        let (_dir, socket_path) = spawn_mock_rc(state.clone()).await;
        let flusher = RcloneFlusher {
            socket_path: Some(socket_path),
            flush_timeout: Duration::from_millis(80),
            failed_wait_limit: Duration::from_millis(80),
        };
        let cancel = CancellationToken::new();

        flusher
            .flush_for_call("bash", &json!({"command": "echo hi"}), &cancel)
            .await;

        assert!(state.expiry_calls.lock().await.is_empty());
    }

    #[tokio::test]
    async fn stops_waiting_when_only_retry_backoff_items_remain() {
        let state = Arc::new(MockRcState::default());
        state.queue.lock().await.push(MockQueueItem {
            name: "too_large.bin".to_owned(),
            id: 9,
            expiry: 10.0,
            tries: 2,
            uploading: false,
            complete_on_expiry: false,
        });
        let (_dir, socket_path) = spawn_mock_rc(state.clone()).await;
        let flusher = RcloneFlusher {
            socket_path: Some(socket_path),
            flush_timeout: Duration::from_secs(5),
            failed_wait_limit: Duration::from_millis(60),
        };
        let cancel = CancellationToken::new();
        let started = Instant::now();

        flusher
            .flush_for_call(
                "write",
                &json!({"file_path": "/mnt/memory/user/note.md"}),
                &cancel,
            )
            .await;

        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(state.expiry_calls.lock().await.is_empty());
    }

    #[tokio::test]
    async fn missing_socket_is_ignored_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let flusher = RcloneFlusher::new(Some(dir.path().join("missing.sock")));
        let cancel = CancellationToken::new();

        flusher
            .flush_for_call("bash", &json!({"command": "true"}), &cancel)
            .await;
    }
}
