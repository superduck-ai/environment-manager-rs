//! 后端 Tunnel WebSocket 长连接客户端。
//!
//! 客户端建立带 session/auth header 的 WebSocket，
//! 运行读循环和 ping/pong 存活检查，把 HTTP、WebSocket 与控制 action 请求分派给本地
//! handler，并使用 lowerCamel ProtoJSON 回传结果。Rust 通过拆分读写半部保证单写者约束。

use std::io;
use std::net::IpAddr;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::{SinkExt as _, StreamExt as _};
use http::header::{AUTHORIZATION, HeaderValue};
use rand::Rng as _;
use secrecy::{ExposeSecret as _, SecretString};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::error::Error as WebSocketError;
use tokio_tungstenite::tungstenite::handshake::client::{
    Request as WebSocketRequest, Response as WebSocketResponse,
};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, Message, WebSocketConfig};
use tokio_util::sync::CancellationToken;
use url::{Host, Url};

use crate::internal::util::format_duration;

use super::actions::{ActionError, Registry, ResponseSender};
use super::helpers::encode_protojson;
use super::{
    Client, ClientOption, ClientWsResponseSender, HttpResponseSender, HttpTunnelCancel,
    HttpTunnelRequest, HttpTunnelResponseChunk, HttpTunnelResponseError, HttpTunnelResponseHeaders,
    LocalWebSocket, LocalWebSocketStream, TunnelError, TunnelRequest, TunnelResponse,
    WsResponseSender, WsSenderError, WsTunnelClose, WsTunnelError, WsTunnelMessage, WsTunnelOpen,
    WsTunnelOpened, new_handler, new_ws_handler, tunnel_request, tunnel_response,
};

/// 端口隧道 WebSocket 路径，必须与 oma-server 的 `porttunnel.Path` 一致；放在 `/v2` 下，
/// 只按 `/v1`、`/v2` 前缀转发到 oma-server 的入口也能到达。
const TUNNEL_PATH: &str = "/v2/sandbox/tunnel";
/// 后端 WebSocket 握手超时上限。
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// 首次握手重试的快速超时，兼顾冷缺页启动时间并避免黑洞 SYN/TLS 挂起 10 秒。
const INITIAL_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// 主动取消时发送 close frame 的超时上限。
const GRACEFUL_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
/// 读循环每次等待下一帧的最长时间。
const READ_TIMEOUT: Duration = Duration::from_secs(60);
/// 主连接 ping 间隔。
const PING_INTERVAL: Duration = Duration::from_secs(30);
/// 最近 pong 超过该时长时强制重连。
const PONG_TIMEOUT: Duration = Duration::from_secs(90);
/// 单次响应、ping 或主动 close frame 写入上限。
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// 重连退避上限。
const MAX_RETRY_DELAY: Duration = Duration::from_secs(5);
/// 重连退避起点；快速重试以降低恢复后瞬时网络波动的尾延迟。
const INITIAL_RETRY_DELAY: Duration = Duration::from_millis(100);
/// 连接持续健康运行达到该时长后，首次断开跳过指数退避。
const HEALTHY_CONNECTION_THRESHOLD: Duration = Duration::from_secs(5);
/// 健康连接在非时钟跳变场景断开时叠加的随机重连抖动上限，防止服务端滚动发布惊群。
const HEALTHY_RECONNECT_JITTER: Duration = Duration::from_secs(1);
/// 流控模式下单次写入的超时；未协商流控时用 `WRITE_TIMEOUT`。
/// 写入已不在读循环中，与网关写调用方的 30 秒对称。
const FLOW_CONTROLLED_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
/// 时钟跳变探测的 tick 间隔。
const CLOCK_JUMP_TICK: Duration = Duration::from_millis(200);
/// 相邻 tick 的墙上时钟差超过该值视为时钟跳变（可能是进程冻结、NTP 校时等）。
const CLOCK_JUMP_THRESHOLD: Duration = Duration::from_secs(1);
/// 墙上与单调时钟偏斜（确认经历过暂停恢复或校时）后等待任意入站帧的时限。
const CLOCK_JUMP_PROBE_TIMEOUT: Duration = Duration::from_secs(1);
/// 两个时钟同步前进、仅 tick 迟到时等待任意入站帧的时限；这也可能只是 CPU 争抢或
/// 写入背压，因此放宽，避免误断健康连接。
const CLOCK_STALL_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
/// 代理 CONNECT 响应 header 的最大尺寸，防止错误代理无界占用内存。
const MAX_PROXY_RESPONSE_HEADER: usize = 64 * 1024;
/// `httparse` 需要调用方提供 header 槽位；代理握手不使用这些字段，只需设置合理上限。
const MAX_PROXY_RESPONSE_HEADERS: usize = 128;

/// 第一次使用时捕获的进程级代理配置。
static ENVIRONMENT_PROXY_CONFIG: OnceLock<EnvironmentProxyConfig> = OnceLock::new();

/// WebSocket 代理选择所需的原始环境快照。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct EnvironmentProxyConfig {
    pub(super) http_proxy: String,
    pub(super) https_proxy: String,
    pub(super) no_proxy: String,
    pub(super) cgi: bool,
}

/// 代理选择结果；除解析后的 URL 外保留“显式设置密码”这一位。
///
/// WHATWG `url::Url` 会把 `user:@host` 规范化为 `user@host`，从而丢失“显式空密码”
/// 与“未提供密码”的差别；WebSocket 只对前者发送 Proxy-Authorization，因此不能只
/// 根据解析后 URL 的 `password()` 判断。
#[derive(Debug)]
struct ProxySelection {
    url: Url,
    password_set: bool,
}

impl EnvironmentProxyConfig {
    /// 按大写优先、小写回退的顺序读取进程环境。
    ///
    /// 返回值会由 [`ENVIRONMENT_PROXY_CONFIG`] 缓存，因此运行期修改环境
    /// 不会改变后续连接。
    fn from_process() -> Self {
        Self {
            http_proxy: first_non_empty_environment("HTTP_PROXY", "http_proxy"),
            https_proxy: first_non_empty_environment("HTTPS_PROXY", "https_proxy"),
            no_proxy: first_non_empty_environment("NO_PROXY", "no_proxy"),
            cgi: std::env::var_os("REQUEST_METHOD").is_some_and(|value| !value.is_empty()),
        }
    }
}

///
/// 创建 HTTP/WS handler 并依次应用 option。认证 token 进入 `SecretString`，不会被
/// Debug 或日志意外输出。HTTP client 构造失败时返回错误，不产生半初始化对象。
pub fn new_client(
    session_id: impl Into<String>,
    ws_url: impl Into<String>,
    auth_token: impl Into<String>,
    options: Vec<ClientOption>,
) -> Result<Arc<Client>, TunnelError> {
    let http_handler = Arc::new(new_handler()?);
    let ws_handler = Arc::new(new_ws_handler());
    let now_mono = Instant::now();
    let wall_clock: Arc<dyn Fn() -> SystemTime + Send + Sync> = Arc::new(SystemTime::now);
    let now_wall = (wall_clock)();
    let mut client = Client {
        http_handler: Some(http_handler),
        ws_handler: Some(ws_handler),
        session_id: session_id.into(),
        ws_url: ws_url.into(),
        auth_token: SecretString::from(auth_token.into()),
        action_registry: None,
        writer: tokio::sync::Mutex::new(None),
        run_cancellation: std::sync::Mutex::new(None),
        reader: tokio::sync::Mutex::new(None),
        last_pong_time: std::sync::Mutex::new(now_mono),
        flow_control: super::flow::FlowControl::default(),
        local_ws_queues: std::sync::Mutex::new(std::collections::BTreeMap::new()),
        inbound_frames: std::sync::atomic::AtomicU64::new(0),
        inbound_notify: tokio::sync::Notify::new(),
        skip_reconnect_backoff: std::sync::atomic::AtomicBool::new(false),
        wall_clock,
        last_clock_sample: std::sync::Mutex::new((now_wall, now_mono)),
        connected_at: std::sync::Mutex::new(now_mono),
        clock_jump_tick: CLOCK_JUMP_TICK,
        clock_jump_threshold: CLOCK_JUMP_THRESHOLD,
        clock_jump_probe_timeout: CLOCK_JUMP_PROBE_TIMEOUT,
        clock_stall_probe_timeout: CLOCK_STALL_PROBE_TIMEOUT,
        initial_connect_timeout: INITIAL_CONNECT_TIMEOUT,
        connect_timeout: CONNECT_TIMEOUT,
        initial_retry_delay: INITIAL_RETRY_DELAY,
        healthy_connection_threshold: HEALTHY_CONNECTION_THRESHOLD,
        healthy_reconnect_jitter: HEALTHY_RECONNECT_JITTER,
        flow_controlled_write_timeout: FLOW_CONTROLLED_WRITE_TIMEOUT,
    };
    for option in options {
        option(&mut client);
    }
    client.record_clock_sample((client.wall_clock)(), Instant::now());
    Ok(Arc::new(client))
}

///
/// 把 `/__control/` 请求交给给定 registry；option 只在客户端发布到 `Arc` 前执行。
#[must_use]
pub fn with_action_registry(registry: Arc<Registry>) -> ClientOption {
    Box::new(move |client| client.action_registry = Some(Arc::clone(&registry)))
}

impl Client {
    ///
    /// 构造固定 service endpoint，注入 Bearer 与 `X-Session-ID`，在握手超时内完成建连并
    /// 安装新的读写半部。已有连接会直接丢弃，与替换前关闭旧连接一致。
    pub async fn connect(&self, cancellation: &CancellationToken) -> Result<(), TunnelError> {
        self.connect_with_timeout(cancellation, self.connect_timeout)
            .await
    }

    /// 使用指定握手超时建立后端 WebSocket 连接，并刷新时钟与存活基线。
    async fn connect_with_timeout(
        &self,
        cancellation: &CancellationToken,
        connect_timeout: Duration,
    ) -> Result<(), TunnelError> {
        let started = Instant::now();
        let endpoint = self.tunnel_endpoint();
        let mut request = endpoint
            .into_client_request()
            .map_err(|error| TunnelError::message(format!("connect tunnel websocket: {error}")))?;
        if !self.auth_token.expose_secret().is_empty() {
            let value =
                HeaderValue::from_str(&format!("Bearer {}", self.auth_token.expose_secret()))
                    .map_err(|error| {
                        TunnelError::message(format!("connect tunnel websocket: {error}"))
                    })?;
            request.headers_mut().insert(AUTHORIZATION, value);
        }
        if !self.session_id.is_empty() {
            let value = HeaderValue::from_str(&self.session_id).map_err(|error| {
                TunnelError::message(format!("connect tunnel websocket: {error}"))
            })?;
            request.headers_mut().insert("x-session-id", value);
        }
        request.headers_mut().insert(
            super::flow::CAPABILITIES_HEADER,
            HeaderValue::from_static(super::flow::FLOW_CONTROL_CAPABILITY),
        );

        let connected = tokio::select! {
            () = cancellation.cancelled() => return Err(TunnelError::message("operation cancelled")),
            result = tokio::time::timeout(connect_timeout, connect_websocket(request)) => result,
        };
        let (socket, response) = match connected {
            Ok(Ok(connected)) => connected,
            Ok(Err(error)) => {
                return Err(TunnelError::message(format!(
                    "connect tunnel websocket: {error}"
                )));
            }
            Err(_) => {
                return Err(TunnelError::message(
                    "connect tunnel websocket: websocket: handshake timeout",
                ));
            }
        };

        let (writer, reader) = socket.split();
        self.drop_connection().await;
        let flow_control = super::flow::response_enables_flow_control(response.headers());
        self.flow_control.begin_connection(flow_control);
        *self.writer.lock().await = Some(writer);
        *self.reader.lock().await = Some(reader);
        let now_mono = Instant::now();
        *self
            .last_pong_time
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = now_mono;
        *self
            .connected_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = now_mono;
        self.record_clock_sample((self.wall_clock)(), now_mono);
        tracing::info!(
            "session_id" = ?(self.session_id.clone()),
            "flow_control" = ?(flow_control),
            "connect_ms" = started.elapsed().as_millis(),
            "{}",
            "tunnel_connected"
        );
        Ok(())
    }

    ///
    /// 独占 Connect 安装的 reader，同时运行请求读取、ping 与时钟跳变探测；任一分支结束前
    /// 先释放全部子 future 避免持有 writer 锁造成死锁。传输异常时直接丢弃坏连接，避免向
    /// 黑洞 TCP 写 close frame 阻塞重连；主动取消时发送有界 close frame。
    pub async fn run(
        self: &Arc<Self>,
        cancellation: &CancellationToken,
    ) -> Result<(), TunnelError> {
        if self.writer.lock().await.is_none() {
            return Err(TunnelError::message("not connected"));
        }
        let reader = self
            .reader
            .lock()
            .await
            .take()
            .ok_or_else(|| TunnelError::message("not connected"))?;
        let run_cancellation = cancellation.child_token();
        // 守卫必须存活到连接清理结束：被取消的 handler 还会回写错误响应，若此时令牌已移除，
        // 它们会抢到写锁并向黑洞连接写满 WRITE_TIMEOUT，拖住下方清理。
        let _run_guard = RunCancellationGuard::install(self, run_cancellation.clone());
        let result = {
            let read = self.read_loop(run_cancellation.clone(), reader);
            let ping = self.ping_loop(run_cancellation.clone());
            let clock_jump = self.clock_jump_loop(run_cancellation.clone());
            tokio::pin!(read, ping, clock_jump);

            let result = tokio::select! {
                () = cancellation.cancelled() => Err(TunnelError::message("operation cancelled")),
                result = &mut read => result,
                result = &mut ping => result,
                result = &mut clock_jump => result,
            };
            run_cancellation.cancel();
            result
        };
        if cancellation.is_cancelled() {
            self.close_connection_with_timeout(GRACEFUL_CLOSE_TIMEOUT)
                .await;
        } else {
            self.reset_connection().await;
        }
        result
    }

    ///
    /// 持续建连并运行 Tunnel；检测到时钟跳变或恢复后读循环竞态断开时 0ms 立即重连，
    /// 稳定连接意外断开时加短随机抖动重连，仅在短周期反复抖动时执行指数抖动退避。
    /// 握手失败按快速退避并渐进放宽单次握手超时，直到调用方取消。
    pub async fn connect_and_run(
        self: &Arc<Self>,
        cancellation: &CancellationToken,
    ) -> Result<(), TunnelError> {
        let mut disconnect_delay = self.initial_retry_delay;
        loop {
            self.connect_with_retries(cancellation).await?;
            let result = self.run(cancellation).await;
            if cancellation.is_cancelled() {
                return Err(TunnelError::message("operation cancelled"));
            }
            let plan = self.plan_reconnect_after_run();
            let immediate = matches!(plan, ReconnectPlan::Immediate);
            if let Err(error) = result {
                tracing::warn!(
                    "error" = ?(error.to_string()),
                    "immediate_reconnect" = immediate,
                    "{}",
                    "tunnel_run_failed"
                );
            }
            let wait = match plan {
                ReconnectPlan::Immediate => {
                    disconnect_delay = self.initial_retry_delay;
                    continue;
                }
                ReconnectPlan::HealthyJitter(jitter) => {
                    disconnect_delay = self.initial_retry_delay;
                    if jitter.is_zero() {
                        continue;
                    }
                    jitter
                }
                ReconnectPlan::Backoff => {
                    let wait = add_jitter(disconnect_delay);
                    disconnect_delay = next_retry_delay(disconnect_delay);
                    wait
                }
            };
            tokio::select! {
                () = cancellation.cancelled() => return Err(TunnelError::message("operation cancelled")),
                () = tokio::time::sleep(wait) => {}
            }
        }
    }

    /// 先关闭全部本地 WS tunnel，再关闭后端主连接。
    pub async fn close(&self) -> Result<(), TunnelError> {
        if let Some(handler) = &self.ws_handler {
            handler.close_all().await;
        }
        self.close_web_socket().await
    }

    #[must_use]
    /// 返回当前 API base URL 派生出的 WebSocket tunnel 端点。
    pub fn tunnel_endpoint(&self) -> String {
        format!("{}{}", self.ws_url.trim_end_matches('/'), TUNNEL_PATH)
    }

    /// 按渐进握手超时与快速指数退避持续建连，成功后返回。
    async fn connect_with_retries(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<(), TunnelError> {
        let mut delay = self.initial_retry_delay;
        let mut attempt = 1_u32;
        loop {
            let attempt_timeout = self.connect_attempt_timeout(attempt);
            match self
                .connect_with_timeout(cancellation, attempt_timeout)
                .await
            {
                Ok(()) => return Ok(()),
                Err(error) if cancellation.is_cancelled() => return Err(error),
                Err(error) => {
                    let wait = add_jitter(delay);
                    tracing::warn!(
                        "attempt" = attempt,
                        "timeout_ms" = attempt_timeout.as_millis(),
                        "error" = ?(error.to_string()),
                        "retry_in" = ?(format_duration(wait)),
                        "{}",
                        "tunnel_connect_failed"
                    );
                    tokio::select! {
                        () = cancellation.cancelled() => return Err(TunnelError::message("operation cancelled")),
                        () = tokio::time::sleep(wait) => {}
                    }
                    delay = next_retry_delay(delay);
                    attempt = attempt.saturating_add(1);
                }
            }
        }
    }

    /// 计算第 `attempt` 次握手的超时：首次使用快速超时，之后逐次翻倍并封顶于 `connect_timeout`。
    fn connect_attempt_timeout(&self, attempt: u32) -> Duration {
        let shift = attempt.saturating_sub(1).min(4);
        let multiplier = 1_u32 << shift;
        let candidate = self.initial_connect_timeout.saturating_mul(multiplier);
        std::cmp::min(candidate, self.connect_timeout)
    }

    /// 决定本次连接断开后的重连等待策略：时钟跳变/偏斜或显式跳过标记 0ms 立即重连，
    /// 稳定连接非跳变断开叠加小幅抖动避免服务端重启惊群，短周期抖动执行指数退避。
    fn plan_reconnect_after_run(&self) -> ReconnectPlan {
        let skip_requested = self
            .skip_reconnect_backoff
            .swap(false, std::sync::atomic::Ordering::SeqCst);
        let (previous_wall, previous_mono) = *self
            .last_clock_sample
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now_wall = (self.wall_clock)();
        let mono_elapsed = previous_mono.elapsed();
        let clock_jumped = self
            .detected_clock_jump(previous_wall, now_wall, mono_elapsed)
            .is_some();
        if skip_requested || clock_jumped {
            return ReconnectPlan::Immediate;
        }
        let ran_healthily = self
            .connected_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .elapsed()
            >= self.healthy_connection_threshold;
        if ran_healthily {
            return ReconnectPlan::HealthyJitter(uniform_jitter(self.healthy_reconnect_jitter));
        }
        ReconnectPlan::Backoff
    }

    /// 记录一次入站帧并唤醒正在等待探测结果的重连探测任务。
    fn record_inbound_frame(&self) {
        self.inbound_frames
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inbound_notify.notify_waiters();
    }

    /// 保存最近一次墙上时钟与单调时钟样本。
    fn record_clock_sample(&self, wall: SystemTime, mono: Instant) {
        *self
            .last_clock_sample
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = (wall, mono);
    }

    /// 比较墙上/单调时钟偏斜及墙上时钟绝对跳变，判断是否经历过冻结或时间跳变。
    ///
    /// 偏斜优先于停顿：只有偏斜能确认虚拟机暂停恢复或校时，停顿还可能来自调度延迟。
    pub(super) fn detected_clock_jump(
        &self,
        previous_wall: SystemTime,
        now_wall: SystemTime,
        mono_elapsed: Duration,
    ) -> Option<ClockJump> {
        let skew = match now_wall.duration_since(previous_wall) {
            Ok(elapsed) => elapsed.abs_diff(mono_elapsed),
            Err(error) => error.duration().saturating_add(mono_elapsed),
        };
        let skew_threshold = self.clock_jump_threshold / 2;
        if !skew_threshold.is_zero() && skew > skew_threshold {
            return Some(ClockJump::Skew);
        }
        (wall_clock_delta(previous_wall, now_wall) > self.clock_jump_threshold)
            .then_some(ClockJump::Stall)
    }

    /// 从主 WebSocket 读取、解码并分派 TunnelRequest。
    ///
    /// 每次调用 [`read_tunnel_data_message`] 都使用一个不可重置的绝对 deadline。
    /// 控制帧不能开启新的
    /// 60 秒窗口；只有完整的 text/binary 应用消息返回并分派后，
    /// 下一轮才会重置 deadline。
    async fn read_loop(
        self: &Arc<Self>,
        cancellation: CancellationToken,
        mut reader: LocalWebSocketStream,
    ) -> Result<(), TunnelError> {
        loop {
            let data = read_tunnel_data_message(&cancellation, &mut reader, READ_TIMEOUT, || {
                self.record_inbound_frame();
                *self
                    .last_pong_time
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = Instant::now();
            })
            .await?;
            self.record_inbound_frame();

            let request = match decode_tunnel_request(&data) {
                Ok(request) => request,
                Err(error) => {
                    tracing::error!("error" = ?(error.to_string()), "{}", "tunnel_request_decode_failed");
                    continue;
                }
            };
            if !request.session_id.is_empty()
                && !self.session_id.is_empty()
                && request.session_id != self.session_id
            {
                tracing::warn!("request_session_id" = ?(request.session_id.clone()), "client_session_id" = ?(self.session_id.clone()), "{}", "tunnel_request_session_mismatch");
            }
            self.dispatch_request(cancellation.clone(), request).await;
        }
    }

    /// 每 30 秒发送 ping，并在 90 秒未见 pong 时返回超时。
    async fn ping_loop(&self, cancellation: CancellationToken) -> Result<(), TunnelError> {
        let mut interval = tokio::time::interval(PING_INTERVAL);
        // Tokio interval 的第一次 tick 立即触发，而 ticker 等一个周期；先消费它。
        interval.tick().await;
        loop {
            tokio::select! {
                () = cancellation.cancelled() => return Err(TunnelError::message("operation cancelled")),
                _ = interval.tick() => {}
            }
            let last_pong = *self
                .last_pong_time
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if last_pong.elapsed() > PONG_TIMEOUT {
                return Err(TunnelError::message("tunnel pong timeout"));
            }
            let mut writer = self.writer.lock().await;
            let writer = writer
                .as_mut()
                .ok_or_else(|| TunnelError::message("not connected"))?;
            let write =
                tokio::time::timeout(WRITE_TIMEOUT, writer.send(Message::Ping(Vec::new().into())));
            let result = tokio::select! {
                biased;
                () = cancellation.cancelled() => return Err(TunnelError::message("operation cancelled")),
                result = write => result,
            };
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    return Err(TunnelError::message(format!("write tunnel ping: {error}")));
                }
                Err(_) => return Err(TunnelError::message("write tunnel ping timed out")),
            }
        }
    }

    /// 根据 oneof payload 调度 HTTP、取消、本地 WS 或空请求。
    async fn dispatch_request(
        self: &Arc<Self>,
        cancellation: CancellationToken,
        request: TunnelRequest,
    ) {
        match request.payload {
            Some(tunnel_request::Payload::HttpRequest(request)) => {
                let client = Arc::clone(self);
                tokio::spawn(async move {
                    client.handle_http_request(cancellation, Ok(request)).await;
                });
            }
            Some(tunnel_request::Payload::HttpCancel(cancel)) => {
                self.flow_control.close(&cancel.request_id);
                self.handle_http_cancel(Ok(cancel));
            }
            Some(tunnel_request::Payload::WsOpen(request)) => {
                let client = Arc::clone(self);
                tokio::spawn(async move {
                    client.handle_ws_open(cancellation, Ok(request)).await;
                });
            }
            Some(tunnel_request::Payload::WsMessage(message)) => {
                if self.flow_control.is_enabled() {
                    self.enqueue_local_ws_message(&cancellation, message);
                } else {
                    self.handle_ws_message(&cancellation, Ok(message)).await;
                }
            }
            Some(tunnel_request::Payload::WsClose(message)) => {
                self.flow_control.close(&message.tunnel_id);
                if !self.enqueue_local_ws_close(message.clone()) {
                    self.handle_ws_close(&cancellation, Ok(message)).await;
                }
            }
            Some(tunnel_request::Payload::WindowUpdate(update)) => {
                self.flow_control.grant(&update.stream_id, update.bytes);
            }
            None => {
                tracing::debug!("{}", "tunnel_request_empty_payload");
            }
        }
    }

    ///
    /// 执行一个 HTTP 请求；port 0 的控制路径优先交给 action registry。
    /// `request` 保留一个显式的转换结果边界：生产 Proto oneof 总是传入 `Ok`，
    /// 测试和未来的类型擦除入口仍可传入显式转换错误。
    /// 失败时只记录 `http_tunnel_request_invalid`，不会创建 sender 或产生网络副作用。
    async fn handle_http_request(
        self: &Arc<Self>,
        cancellation: CancellationToken,
        request: Result<HttpTunnelRequest, TunnelError>,
    ) {
        let request = match request {
            Ok(request) => request,
            Err(error) => {
                tracing::error!("error" = ?(error.to_string()), "{}", "http_tunnel_request_invalid");
                return;
            }
        };
        let sender: Arc<dyn ResponseSender> = Arc::new(HttpResponseSender {
            client: Arc::clone(self),
            request_id: request.request_id.clone(),
        });
        self.flow_control.open(&request.request_id);
        let _flow_guard = FlowStreamGuard {
            client: self,
            stream_id: request.request_id.clone(),
        };
        if let Some(registry) = &self.action_registry
            && request.port == 0
            && request.path.starts_with("/__control/")
        {
            registry
                .execute(
                    cancellation,
                    &request.request_id,
                    &request.path,
                    request.body,
                    &self.session_id,
                    sender,
                )
                .await;
            return;
        }
        let Some(handler) = &self.http_handler else {
            let _ = sender
                .send_error(HttpTunnelResponseError {
                    request_id: request.request_id,
                    error_message: "http handler is not configured".to_owned(),
                })
                .await;
            return;
        };
        if let Err(error) = handler
            .handle_request(cancellation, request.clone(), sender)
            .await
        {
            tracing::error!("request_id" = ?(request.request_id), "error" = ?(error.to_string()), "{}", "http_tunnel_request_failed");
        }
    }

    ///
    /// 取消一个正在转发的 HTTP 请求；未知 ID 是幂等 no-op。显式 `Result` 参数
    /// 保留 类型擦除转换失败的日志分支，生产 oneof 分派只传入 `Ok`。
    fn handle_http_cancel(&self, cancel: Result<HttpTunnelCancel, TunnelError>) {
        let cancel = match cancel {
            Ok(cancel) => cancel,
            Err(error) => {
                tracing::error!("error" = ?(error.to_string()), "{}", "http_tunnel_cancel_invalid");
                return;
            }
        };
        if let Some(handler) = &self.http_handler {
            handler.cancel_request(&cancel.request_id);
        }
        tracing::info!("request_id" = ?(cancel.request_id), "{}", "http_tunnel_request_cancelled");
    }

    /// 建立一条后端请求的本地 WebSocket tunnel；转换失败拥有独立的运行时日志事件。
    async fn handle_ws_open(
        self: &Arc<Self>,
        cancellation: CancellationToken,
        request: Result<WsTunnelOpen, TunnelError>,
    ) {
        let request = match request {
            Ok(request) => request,
            Err(error) => {
                tracing::error!("error" = ?(error.to_string()), "{}", "ws_tunnel_open_invalid");
                return;
            }
        };
        let sender: Arc<dyn WsResponseSender> = Arc::new(ClientWsResponseSender {
            client: Arc::clone(self),
            tunnel_id: request.tunnel_id.clone(),
        });
        self.flow_control.open(&request.tunnel_id);
        let Some(handler) = &self.ws_handler else {
            let _ = sender
                .send_error(WsTunnelError {
                    tunnel_id: request.tunnel_id,
                    error_message: "websocket handler is not configured".to_owned(),
                })
                .await;
            return;
        };
        if let Err(error) = handler
            .open_tunnel(cancellation, request.clone(), sender)
            .await
        {
            tracing::error!("tunnel_id" = ?(request.tunnel_id), "error" = ?(error.to_string()), "{}", "ws_tunnel_open_failed");
        }
    }

    ///
    /// 把后端 WS message 写入指定本地 tunnel。这里保留
    /// 转换失败分支，且 缺失 handler 与发送失败分支必须使用两个日志调用点。
    async fn handle_ws_message(
        &self,
        cancellation: &CancellationToken,
        message: Result<WsTunnelMessage, TunnelError>,
    ) {
        let message = match message {
            Ok(message) => message,
            Err(error) => {
                tracing::error!("error" = ?(error.to_string()), "{}", "ws_tunnel_message_invalid");
                return;
            }
        };
        let Some(handler) = &self.ws_handler else {
            // 缺失 handler 分支只有 error 属性；不能与下方真实发送失败合并，
            // 否则会误用不同的 Rust 调用位置，还会凭空增加 tunnel_id。
            tracing::error!("error" = ?("websocket handler is not configured".to_owned()), "{}", "ws_tunnel_message_failed");
            return;
        };
        let tunnel_id = message.tunnel_id.clone();
        if let Err(error) = handler.send_message(cancellation, message).await {
            tracing::error!("tunnel_id" = ?(tunnel_id.clone()), "error" = ?(error.to_string()), "{}", "ws_tunnel_message_failed");
            self.report_local_ws_write_failure(&tunnel_id, &error).await;
        }
    }

    ///
    /// 按后端 close 请求关闭指定本地 tunnel。转换失败、缺失 handler 与真实关闭失败
    /// 三个事件不合并，以保留各分支的 Rust 调用位置。
    async fn handle_ws_close(
        &self,
        cancellation: &CancellationToken,
        message: Result<WsTunnelClose, TunnelError>,
    ) {
        let message = match message {
            Ok(message) => message,
            Err(error) => {
                tracing::error!("error" = ?(error.to_string()), "{}", "ws_tunnel_close_invalid");
                return;
            }
        };
        let Some(handler) = &self.ws_handler else {
            tracing::error!("error" = ?("websocket handler is not configured".to_owned()), "{}", "ws_tunnel_close_failed");
            return;
        };
        let tunnel_id = message.tunnel_id.clone();
        if let Err(error) = handler.close_tunnel(cancellation, message).await {
            tracing::error!("tunnel_id" = ?(tunnel_id), "error" = ?(error.to_string()), "{}", "ws_tunnel_close_failed");
        }
    }

    /// 序列化 lowerCamel ProtoJSON 并写入主 Tunnel text frame；若当前运行循环被取消则立即中止并释放写锁。
    pub(super) async fn send_response(&self, response: TunnelResponse) -> Result<(), TunnelError> {
        let data = encode_protojson(&response)
            .map_err(|error| TunnelError::message(format!("serialize response: {error}")))?;
        let text = String::from_utf8(data)
            .map_err(|error| TunnelError::message(format!("serialize response: {error}")))?;
        let run_cancellation = self
            .run_cancellation
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        let mut writer = match &run_cancellation {
            Some(token) => tokio::select! {
                biased;
                () = token.cancelled() => return Err(TunnelError::message("operation cancelled")),
                guard = self.writer.lock() => guard,
            },
            None => self.writer.lock().await,
        };
        let writer = writer
            .as_mut()
            .ok_or_else(|| TunnelError::message("not connected"))?;
        let write = tokio::time::timeout(WRITE_TIMEOUT, writer.send(Message::Text(text.into())));
        let result = match &run_cancellation {
            Some(token) => tokio::select! {
                biased;
                () = token.cancelled() => return Err(TunnelError::message("operation cancelled")),
                result = write => result,
            },
            None => write.await,
        };
        result
            .map_err(|_| TunnelError::message("write tunnel response timed out"))?
            .map_err(|error| TunnelError::message(format!("write response: {error}")))
    }

    /// 立即丢弃已损坏的主连接并重置流控与本地写队列，不向失效 TCP 发送 close frame。
    async fn reset_connection(&self) {
        self.flow_control.begin_connection(false);
        self.local_ws_queues
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
        self.drop_connection().await;
    }

    /// 在有界超时内发送正常 close frame 并清理连接状态，用于主动取消时的体面关闭。
    async fn close_connection_with_timeout(&self, close_timeout: Duration) {
        self.flow_control.begin_connection(false);
        self.local_ws_queues
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
        let _ = self.close_web_socket_with_timeout(close_timeout).await;
    }

    /// 每 tick 比较墙上时钟变化与墙上/单调时钟偏斜；超过阈值时探测连接是否仍然存活。
    ///
    /// 探测发出 ping 并要求在时限内收到任何入站帧；收不到则置位跳过退避并返回
    /// 错误结束本次运行，收到则继续运行，避免把冻结后仍存活的连接无谓断开。
    async fn clock_jump_loop(&self, cancellation: CancellationToken) -> Result<(), TunnelError> {
        let mut interval = tokio::time::interval(self.clock_jump_tick);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        let (mut previous_wall, mut previous_mono) = *self
            .last_clock_sample
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
            tokio::select! {
                () = cancellation.cancelled() => return Err(TunnelError::message("operation cancelled")),
                _ = interval.tick() => {}
            }
            let now_wall = (self.wall_clock)();
            let now_mono = Instant::now();
            let mono_elapsed = now_mono.saturating_duration_since(previous_mono);
            if let Some(jump) = self.detected_clock_jump(previous_wall, now_wall, mono_elapsed) {
                tracing::info!(
                    "session_id" = ?(self.session_id.clone()),
                    "wall_delta_ms" = wall_clock_delta(previous_wall, now_wall).as_millis(),
                    "mono_delta_ms" = mono_elapsed.as_millis(),
                    "jump" = ?(jump),
                    "{}",
                    "tunnel_clock_jump_detected"
                );
                let probe_timeout = match jump {
                    ClockJump::Skew => self.clock_jump_probe_timeout,
                    ClockJump::Stall => self.clock_stall_probe_timeout,
                };
                self.probe_after_clock_jump(&cancellation, probe_timeout)
                    .await?;
            }
            previous_wall = (self.wall_clock)();
            previous_mono = Instant::now();
            self.record_clock_sample(previous_wall, previous_mono);
        }
    }

    /// 时钟跳变后发 ping，并在时限内通过事件通知等待任意入站帧。
    async fn probe_after_clock_jump(
        &self,
        cancellation: &CancellationToken,
        probe_timeout: Duration,
    ) -> Result<(), TunnelError> {
        let before = self
            .inbound_frames
            .load(std::sync::atomic::Ordering::SeqCst);
        let probe = async {
            {
                let mut writer = self.writer.lock().await;
                let writer = writer
                    .as_mut()
                    .ok_or_else(|| TunnelError::message("not connected"))?;
                writer
                    .send(Message::Ping(Vec::new().into()))
                    .await
                    .map_err(|error| TunnelError::message(format!("write tunnel ping: {error}")))?;
            }
            loop {
                let notified = self.inbound_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self
                    .inbound_frames
                    .load(std::sync::atomic::Ordering::SeqCst)
                    != before
                {
                    return Ok::<(), TunnelError>(());
                }
                notified.await;
            }
        };
        let result = tokio::select! {
            () = cancellation.cancelled() => return Err(TunnelError::message("operation cancelled")),
            result = tokio::time::timeout(probe_timeout, probe) => result,
        };
        let reason = match result {
            Ok(Ok(())) => {
                tracing::info!("session_id" = ?(self.session_id.clone()), "{}", "tunnel_alive_after_clock_jump");
                return Ok(());
            }
            Ok(Err(error)) => error.to_string(),
            Err(_) => "no inbound frame after clock jump".to_owned(),
        };
        self.skip_reconnect_backoff
            .store(true, std::sync::atomic::Ordering::SeqCst);
        Err(TunnelError::message(format!(
            "tunnel connection lost after clock jump (possible process freeze): {reason}"
        )))
    }

    /// 发送正常 close frame 后丢弃主连接读写半部。
    async fn close_web_socket(&self) -> Result<(), TunnelError> {
        self.close_web_socket_with_timeout(WRITE_TIMEOUT).await
    }

    /// 在指定超时内发送正常 close frame 并丢弃主连接读写半部。
    async fn close_web_socket_with_timeout(
        &self,
        close_timeout: Duration,
    ) -> Result<(), TunnelError> {
        let writer = self.writer.lock().await.take();
        self.reader.lock().await.take();
        let Some(mut writer) = writer else {
            return Ok(());
        };
        let close = CloseFrame {
            code: CloseCode::Normal,
            reason: String::new().into(),
        };
        tokio::time::timeout(close_timeout, writer.send(Message::Close(Some(close))))
            .await
            .map_err(|_| TunnelError::message("close tunnel websocket timed out"))?
            .map_err(|error| TunnelError::message(format!("close tunnel websocket: {error}")))
    }

    /// 不发送 close frame，直接丢弃当前读写半部；用于替换和错误清理。
    async fn drop_connection(&self) {
        self.writer.lock().await.take();
        self.reader.lock().await.take();
    }
}

#[async_trait]
impl ResponseSender for HttpResponseSender {
    /// 把 HTTP header 包装进 TunnelResponse；空 request ID 自动回填。
    async fn send_headers(
        &self,
        mut response: HttpTunnelResponseHeaders,
    ) -> Result<(), ActionError> {
        if response.request_id.is_empty() {
            response.request_id.clone_from(&self.request_id);
        }
        self.client
            .send_response(TunnelResponse {
                payload: Some(tunnel_response::Payload::HttpHeaders(response)),
            })
            .await
            .map_err(|error| Box::new(error) as ActionError)
    }

    /// 把 HTTP body chunk 包装进 TunnelResponse；空 request ID 自动回填。
    ///
    /// 流控启用时先等待该请求的发送额度，额度等待可被 `http_cancel` 与断线打断。
    async fn send_chunk(&self, mut chunk: HttpTunnelResponseChunk) -> Result<(), ActionError> {
        if chunk.request_id.is_empty() {
            chunk.request_id.clone_from(&self.request_id);
        }
        self.client
            .flow_control
            .acquire(&chunk.request_id, chunk.data.len())
            .await
            .map_err(|error| Box::new(error) as ActionError)?;
        self.client
            .send_response(TunnelResponse {
                payload: Some(tunnel_response::Payload::HttpChunk(chunk)),
            })
            .await
            .map_err(|error| Box::new(error) as ActionError)
    }

    /// 把 HTTP protocol error 包装进 TunnelResponse；空 request ID 自动回填。
    async fn send_error(&self, mut response: HttpTunnelResponseError) -> Result<(), ActionError> {
        if response.request_id.is_empty() {
            response.request_id.clone_from(&self.request_id);
        }
        self.client
            .send_response(TunnelResponse {
                payload: Some(tunnel_response::Payload::HttpError(response)),
            })
            .await
            .map_err(|error| Box::new(error) as ActionError)
    }
}

#[async_trait]
impl WsResponseSender for ClientWsResponseSender {
    /// 包装本地 WS 握手成功响应并回填空 tunnel ID。
    async fn send_opened(&self, mut response: WsTunnelOpened) -> Result<(), WsSenderError> {
        if response.tunnel_id.is_empty() {
            response.tunnel_id.clone_from(&self.tunnel_id);
        }
        self.client
            .send_response(TunnelResponse {
                payload: Some(tunnel_response::Payload::WsOpened(response)),
            })
            .await
            .map_err(|error| Box::new(error) as WsSenderError)
    }

    /// 包装本地 WS data message 并回填空 tunnel ID；流控启用时先等待发送额度。
    async fn send_message(&self, mut message: WsTunnelMessage) -> Result<(), WsSenderError> {
        if message.tunnel_id.is_empty() {
            message.tunnel_id.clone_from(&self.tunnel_id);
        }
        self.client
            .flow_control
            .acquire(&message.tunnel_id, message.data.len())
            .await
            .map_err(|error| Box::new(error) as WsSenderError)?;
        self.client
            .send_response(TunnelResponse {
                payload: Some(tunnel_response::Payload::WsMessage(message)),
            })
            .await
            .map_err(|error| Box::new(error) as WsSenderError)
    }

    /// 包装本地 WS close message 并回填空 tunnel ID；该流的额度与写队列随之结束。
    async fn send_close(&self, mut message: WsTunnelClose) -> Result<(), WsSenderError> {
        if message.tunnel_id.is_empty() {
            message.tunnel_id.clone_from(&self.tunnel_id);
        }
        self.client.flow_control.close(&message.tunnel_id);
        self.client.remove_local_ws_queue(&message.tunnel_id);
        self.client
            .send_response(TunnelResponse {
                payload: Some(tunnel_response::Payload::WsClose(message)),
            })
            .await
            .map_err(|error| Box::new(error) as WsSenderError)
    }

    /// 包装本地 WS protocol error 并回填空 tunnel ID；该流的额度与写队列随之结束。
    async fn send_error(&self, mut response: WsTunnelError) -> Result<(), WsSenderError> {
        if response.tunnel_id.is_empty() {
            response.tunnel_id.clone_from(&self.tunnel_id);
        }
        self.client.flow_control.close(&response.tunnel_id);
        self.client.remove_local_ws_queue(&response.tunnel_id);
        self.client
            .send_response(TunnelResponse {
                payload: Some(tunnel_response::Payload::WsError(response)),
            })
            .await
            .map_err(|error| Box::new(error) as WsSenderError)
    }
}

/// HTTP 请求处理结束时释放该请求的流控额度。
struct FlowStreamGuard<'client> {
    /// 持有额度表的客户端。
    client: &'client Client,
    /// 需要释放的 request ID。
    stream_id: String,
}

impl Drop for FlowStreamGuard<'_> {
    /// 请求结束（含 panic 展开）时关闭该流的额度。
    fn drop(&mut self) {
        self.client.flow_control.close(&self.stream_id);
    }
}

/// 时钟异常的种类，决定探活等待的宽松程度。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ClockJump {
    /// 墙上时钟与单调时钟偏斜：虚拟机暂停恢复或校时。
    Skew,
    /// 两个时钟同步前进但 tick 迟到：进程冻结或调度延迟。
    Stall,
}

/// 单次运行循环结束后的重连等待策略。
enum ReconnectPlan {
    /// 时钟跳变或显式跳过退避，0ms 立即发起重连。
    Immediate,
    /// 稳定连接常规断开，等待小幅随机抖动以分散惊群。
    HealthyJitter(Duration),
    /// 短周期反复抖动，按指数退避等待。
    Backoff,
}

/// 维护运行循环取消令牌的生命周期，确保退出或提前 drop 时总是取消并清理令牌。
struct RunCancellationGuard<'client> {
    client: &'client Client,
    token: CancellationToken,
}

impl<'client> RunCancellationGuard<'client> {
    /// 安装本次运行循环的取消令牌，并返回负责清理的守卫。
    fn install(client: &'client Client, token: CancellationToken) -> Self {
        *client
            .run_cancellation
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(token.clone());
        Self { client, token }
    }
}

impl Drop for RunCancellationGuard<'_> {
    /// 退出运行循环时取消令牌并移除引用，防止残留写入任务继续持锁。
    fn drop(&mut self) {
        self.token.cancel();
        let mut slot = self
            .client
            .run_cancellation
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *slot = None;
    }
}

/// 返回 `[0, max)` 区间内的均匀随机抖动；`max` 为零时返回零。
fn uniform_jitter(max: Duration) -> Duration {
    if max.is_zero() {
        return Duration::ZERO;
    }
    let upper = u64::try_from(max.as_nanos()).unwrap_or(u64::MAX);
    if upper <= 1 {
        return Duration::ZERO;
    }
    Duration::from_nanos(rand::rng().random_range(0..upper))
}

/// 计算两个墙上时钟时刻的绝对差值，兼容向后回拨。
fn wall_clock_delta(previous: SystemTime, now: SystemTime) -> Duration {
    match now.duration_since(previous) {
        Ok(elapsed) => elapsed,
        Err(error) => error.duration(),
    }
}

/// 计算下一次握手重试的基础延迟：翻倍并以 5 秒封顶，抖动由调用方叠加。
pub(super) fn next_retry_delay(delay: Duration) -> Duration {
    std::cmp::min(delay.saturating_mul(2), MAX_RETRY_DELAY)
}

/// 使用进程级代理环境快照建立 WebSocket。
///
/// 未命中代理时使用 tokio-tungstenite 的直连路径；命中 HTTP 代理
/// 时先建立 CONNECT tunnel，再将同一 TcpStream 交给 rustls/WebSocket
/// handshake。因此 `wss` 始终校验目标主机证书，不会因为代理而降级。
pub(super) async fn connect_websocket(
    request: WebSocketRequest,
) -> Result<(LocalWebSocket, WebSocketResponse), WebSocketError> {
    connect_websocket_with_config(request, tunnel_websocket_config()).await
}

/// 统一的 WebSocket 出站连接器。
///
/// 1. 读取并缓存 HTTP_PROXY、HTTPS_PROXY、NO_PROXY。
/// 2. 根据目标 ws:// / wss:// 判断是否需要代理。
/// 3. 选择建连方式：不走代理时直接连接，HTTP 代理先发送 CONNECT，
///    SOCKS5 代理先完成 SOCKS5 握手。
///
/// 4. 在 TCP 流上继续完成 TLS 和 WebSocket 握手。
/// 5. 应用调用方传入的 WebSocketConfig，比如消息和 frame 大小限制
pub(crate) async fn connect_websocket_with_config(
    ws_request: WebSocketRequest,
    websocket_config: WebSocketConfig,
) -> Result<(LocalWebSocket, WebSocketResponse), WebSocketError> {
    let config = ENVIRONMENT_PROXY_CONFIG.get_or_init(EnvironmentProxyConfig::from_process);
    connect_websocket_with_proxy_and_websocket_config(ws_request, config, websocket_config).await
}

/// 使用显式代理快照建立 WebSocket，供生产路径与无环境竞态的测试共用。
///
#[cfg(test)]
pub(super) async fn connect_websocket_with_proxy_config(
    request: WebSocketRequest,
    config: &EnvironmentProxyConfig,
) -> Result<(LocalWebSocket, WebSocketResponse), WebSocketError> {
    connect_websocket_with_proxy_and_websocket_config(request, config, tunnel_websocket_config())
        .await
}

/// 所有 WebSocket 建连方式的最终汇合点：无论直连、HTTP CONNECT 还是 SOCKS5，最终都使用同一份 WebSocketConfig 完成握手。
///
async fn connect_websocket_with_proxy_and_websocket_config(
    ws_request: WebSocketRequest,
    config: &EnvironmentProxyConfig,
    websocket_config: WebSocketConfig,
) -> Result<(LocalWebSocket, WebSocketResponse), WebSocketError> {
    let target_url = Url::parse(&ws_request.uri().to_string())
        .map_err(|error| invalid_input(error.to_string()))?;
    // 选择代理, None 表示直连，Some(proxy) 表示走代理
    let proxy = proxy_selection_for_websocket_target(&target_url, config)?;

    match proxy {
        None => {
            tokio_tungstenite::connect_async_with_config(ws_request, Some(websocket_config), true)
                .await
        }
        Some(proxy) => {
            let tcp_stream = connect_via_proxy(&proxy, &target_url).await?;
            let _ = tcp_stream.set_nodelay(true);
            tokio_tungstenite::client_async_tls_with_config(
                ws_request,
                tcp_stream,
                Some(websocket_config),
                None,
            )
            .await
        }
    }
}

/// 构造 Tunnel 使用的标准 WebSocket 配置。
///
/// Tunnel text/binary 消息和单帧均不设置大小上限；握手校验、子协议协商和 text
/// UTF-8 校验直接采用 Tungstenite 的 RFC 行为。
#[must_use]
pub(super) fn tunnel_websocket_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(None)
        .max_frame_size(None)
}

/// 在一个不可重置的 deadline 内读取下一条 Tunnel 应用消息。
///
/// `reader` 的 ping/pong 和库内部 frame 在同一绝对 deadline 内继续读，不得通过
/// 刷控制帧让连接永不超时。`on_inbound_frame` 在每收到一个非数据帧（目前是 pong）时
/// 调用一次，用于刷新 90 秒存活时钟与入站计数，不影响本 deadline。
///
/// # 返回
/// 成功时返回 text/binary 的原始字节；调用方取消、连接结束、
/// WebSocket 读错、close frame 或绝对 deadline 到期时返回稳定错误。
pub(super) async fn read_tunnel_data_message<S, F>(
    cancellation: &CancellationToken,
    reader: &mut S,
    read_timeout: Duration,
    mut on_inbound_frame: F,
) -> Result<Vec<u8>, TunnelError>
where
    S: futures_util::Stream<Item = Result<Message, WebSocketError>> + Unpin,
    F: FnMut(),
{
    let read_until_data = async {
        loop {
            let Some(next) = reader.next().await else {
                return Err(TunnelError::message(
                    "read tunnel request: connection closed",
                ));
            };
            let message = next
                .map_err(|error| TunnelError::message(format!("read tunnel request: {error}")))?;
            match message {
                Message::Text(data) => return Ok(data.as_bytes().to_vec()),
                Message::Binary(data) => return Ok(data.to_vec()),
                Message::Pong(_) => on_inbound_frame(),
                Message::Ping(_) => {}
                Message::Frame(_) => {}
                Message::Close(frame) => {
                    return Err(TunnelError::message(format!(
                        "read tunnel request: websocket close: {frame:?}"
                    )));
                }
            }
        }
    };

    tokio::select! {
        () = cancellation.cancelled() => Err(TunnelError::message("operation cancelled")),
        result = tokio::time::timeout(read_timeout, read_until_data) => {
            result.unwrap_or_else(|_| Err(TunnelError::message("read tunnel request timed out")))
        }
    }
}

/// 按环境代理规则为 ws/wss 目标选择代理。
///
/// `ws` 对应 `HTTP_PROXY`，`wss` 对应 `HTTPS_PROXY`。CGI 进程中使用
/// `HTTP_PROXY` 会在 NO_PROXY 判定前拒绝，以防止 CGI header 注入。
#[cfg(test)]
pub(super) fn proxy_for_websocket_target(
    target: &Url,
    config: &EnvironmentProxyConfig,
) -> Result<Option<Url>, WebSocketError> {
    Ok(proxy_selection_for_websocket_target(target, config)?.map(|proxy| proxy.url))
}

/// 只负责决定 WebSocket 应该直连还是走代理，不负责真正建连。
///
/// 返回值含义：
/// - Ok(Some(proxy))：使用这个代理
/// - Ok(None)：直接连接
/// - Err(...)：代理配置触发安全错误
///
/// 选择规则：
/// - ws:// → HTTP_PROXY
/// - wss:// → HTTPS_PROXY
/// - 其他协议 → 直连
/// - 代理未配置或配置无效 → 直连
/// - localhost / loopback / 命中 NO_PROXY → 直连
/// - 否则 → 返回代理配置
fn proxy_selection_for_websocket_target(
    target: &Url,
    config: &EnvironmentProxyConfig,
) -> Result<Option<ProxySelection>, WebSocketError> {
    let (raw_proxy, is_http) = match target.scheme() {
        "ws" => (&config.http_proxy, true),
        "wss" => (&config.https_proxy, false),
        _ => return Ok(None),
    };
    let Some(proxy) = parse_environment_proxy_selection(raw_proxy) else {
        return Ok(None);
    };
    if is_http && config.cgi {
        return Err(WebSocketError::Io(io::Error::other(
            "refusing to use HTTP_PROXY value in CGI environment",
        )));
    }
    if should_bypass_proxy(target, &config.no_proxy) {
        return Ok(None);
    }
    Ok(Some(proxy))
}

/// 读取两个大小写环境名中第一个非空值。
fn first_non_empty_environment(upper: &str, lower: &str) -> String {
    [upper, lower]
        .into_iter()
        .find_map(|name| std::env::var(name).ok().filter(|value| !value.is_empty()))
        .unwrap_or_default()
}

/// 解析代理 URL，并从未规范化的 authority 恢复。
///
/// 在初始化代理配置时忽略无法解析的值，因此这里返回 `None`，而不把一个无效
/// 环境变量变成每次连接都失败。纯 `host[:port]` 会补 `http://`。只有
/// user-info 中未转义的字面冒号表示密码分隔符；`%3A` 是用户名数据，不能误判。
fn parse_environment_proxy_selection(value: &str) -> Option<ProxySelection> {
    if value.is_empty() {
        return None;
    }
    let (url, raw_url) = match Url::parse(value) {
        Ok(parsed) if parsed.has_host() => (parsed, value.to_owned()),
        _ => {
            let raw_url = format!("http://{value}");
            let parsed = Url::parse(&raw_url).ok().filter(Url::has_host)?;
            (parsed, raw_url)
        }
    };
    Some(ProxySelection {
        url,
        password_set: proxy_url_has_explicit_password(&raw_url),
    })
}

/// 检查原始代理 authority 的 user-info 是否包含未转义密码分隔符。
///
/// 先截掉 path/query/fragment，再使用最后一个 `@`；这样可正确处理 percent-encoded
/// 字符，也不会把 host 端口冒号误当成密码。
fn proxy_url_has_explicit_password(raw_url: &str) -> bool {
    let Some((_, after_scheme)) = raw_url.split_once("://") else {
        return false;
    };
    let authority_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    let authority = &after_scheme[..authority_end];
    let Some(user_info_end) = authority.rfind('@') else {
        return false;
    };
    authority[..user_info_end].contains(':')
}

/// 判定 loopback 特例与 `NO_PROXY` 列表是否要求直连。
fn should_bypass_proxy(target: &Url, no_proxy: &str) -> bool {
    let Some(host) = url_host_text(target).map(|host| host.to_ascii_lowercase()) else {
        return false;
    };
    let target_ip = url_host_ip(target);
    if host == "localhost" || target_ip.is_some_and(|ip| ip.is_loopback()) {
        return true;
    }
    let port = target
        .port_or_known_default()
        .unwrap_or_else(|| if target.scheme() == "wss" { 443 } else { 80 })
        .to_string();
    no_proxy
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .any(|entry| no_proxy_entry_matches(entry, &host, &port, target_ip))
}

/// 匹配一条 NO_PROXY 规则，包括 `*`、CIDR、IP、端口和域名。
fn no_proxy_entry_matches(entry: &str, host: &str, port: &str, target_ip: Option<IpAddr>) -> bool {
    let entry = entry.trim().to_ascii_lowercase();
    if entry == "*" {
        return true;
    }
    if let Some(target_ip) = target_ip
        && cidr_contains(&entry, target_ip)
    {
        return true;
    }

    let (entry_host, entry_port) = split_no_proxy_host_port(&entry);
    if entry_host.is_empty() || entry_port.is_some_and(|entry_port| entry_port != port) {
        return false;
    }
    let entry_host = entry_host.trim_matches(['[', ']']);
    if let (Some(target_ip), Ok(entry_ip)) = (target_ip, entry_host.parse::<IpAddr>()) {
        return target_ip == entry_ip;
    }
    if target_ip.is_some() {
        return false;
    }

    let entry_host = entry_host.strip_prefix("*.").map_or(entry_host, |rest| {
        // 把 `*.example.com` 视为前导点规则，只匹配子域名。
        // 为共用下面的后缀比较，恢复一个前导点。
        rest
    });
    let subdomains_only = entry.starts_with('.') || entry.starts_with("*.");
    let unnormalized = entry_host.trim_start_matches('.');
    let normalized = normalize_no_proxy_domain(unnormalized);
    if subdomains_only {
        host != normalized && host.ends_with(&format!(".{normalized}"))
    } else {
        host == normalized || host.ends_with(&format!(".{normalized}"))
    }
}

/// 把 URL host 转为不含 IPv6 方括号的网络文本。
///
/// `Url::host_str` 对 IPv6 保留 `[]`，直接做 `IpAddr` 解析会使
/// loopback 与 CIDR 规则全部失效，因此必须使用强类型 [`Host`]。
fn url_host_text(url: &Url) -> Option<String> {
    match url.host()? {
        Host::Domain(domain) => Some(domain.to_owned()),
        Host::Ipv4(address) => Some(address.to_string()),
        Host::Ipv6(address) => Some(address.to_string()),
    }
}

/// 如果 URL host 是 IP literal，返回无括号的强类型地址。
fn url_host_ip(url: &Url) -> Option<IpAddr> {
    match url.host()? {
        Host::Domain(_) => None,
        Host::Ipv4(address) => Some(IpAddr::V4(address)),
        Host::Ipv6(address) => Some(IpAddr::V6(address)),
    }
}

/// 对 NO_PROXY 域名执行 IDNA ToASCII 规范化。
///
/// 复用 `url` crate 已使用的 WHATWG/IDNA host parser，避免再引入
/// 一套可能与目标 URL 解析不一致的 Unicode 域名规则。
fn normalize_no_proxy_domain(domain: &str) -> String {
    Url::parse(&format!("http://{domain}/"))
        .ok()
        .and_then(|url| match url.host()? {
            Host::Domain(domain) => Some(domain.to_ascii_lowercase()),
            Host::Ipv4(_) | Host::Ipv6(_) => None,
        })
        .unwrap_or_else(|| domain.to_ascii_lowercase())
}

/// 把 NO_PROXY 的 host 和可选端口拆开，不误分裸 IPv6 地址。
fn split_no_proxy_host_port(entry: &str) -> (&str, Option<&str>) {
    if let Some(rest) = entry.strip_prefix('[')
        && let Some(end) = rest.find(']')
    {
        let host_end = end + 2;
        let port = entry
            .get(host_end..)
            .and_then(|suffix| suffix.strip_prefix(':'));
        return (&entry[..host_end], port);
    }
    if entry.parse::<IpAddr>().is_ok() {
        return (entry, None);
    }
    if entry.bytes().filter(|byte| *byte == b':').count() == 1
        && let Some((host, port)) = entry.rsplit_once(':')
    {
        return (host, Some(port));
    }
    (entry, None)
}

/// 使用整数掩码匹配 IPv4/IPv6 CIDR，无效规则按 忽略。
fn cidr_contains(entry: &str, target: IpAddr) -> bool {
    let Some((network, prefix)) = entry.split_once('/') else {
        return false;
    };
    let Ok(network) = network.parse::<IpAddr>() else {
        return false;
    };
    let Ok(prefix) = prefix.parse::<u32>() else {
        return false;
    };
    match (network, target) {
        (IpAddr::V4(network), IpAddr::V4(target)) if prefix <= 32 => {
            let mask = if prefix == 0 {
                0
            } else {
                u32::MAX << (32 - prefix)
            };
            u32::from(network) & mask == u32::from(target) & mask
        }
        (IpAddr::V6(network), IpAddr::V6(target)) if prefix <= 128 => {
            let mask = if prefix == 0 {
                0
            } else {
                u128::MAX << (128 - prefix)
            };
            u128::from(network) & mask == u128::from(target) & mask
        }
        _ => false,
    }
}

/// 构造 InvalidInput 类型的 WebSocket 错误。
fn invalid_input(message: impl Into<String>) -> WebSocketError {
    WebSocketError::Io(io::Error::new(io::ErrorKind::InvalidInput, message.into()))
}

/// 生成 CONNECT request 使用的带端口 authority，IPv6 保留方括号。
fn websocket_target_authority(target: &Url) -> Result<String, WebSocketError> {
    let host = target.host().ok_or_else(|| {
        WebSocketError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "websocket URL has no host",
        ))
    })?;
    let port = target
        .port_or_known_default()
        .unwrap_or_else(|| if target.scheme() == "wss" { 443 } else { 80 });
    match host {
        Host::Ipv6(address) => Ok(format!("[{address}]:{port}")),
        Host::Domain(domain) => Ok(format!("{domain}:{port}")),
        Host::Ipv4(address) => Ok(format!("{address}:{port}")),
    }
}

/// 按代理 URL scheme 建立透明连接。
///
/// `http` 使用 CONNECT，`socks5` 使用 RFC 1928/1929；其他
/// scheme 返回 WebSocket 风格的 `proxy: unknown scheme` 错误。
async fn connect_via_proxy(
    proxy: &ProxySelection,
    target: &Url,
) -> Result<TcpStream, WebSocketError> {
    match proxy.url.scheme() {
        "http" => {
            let target_authority = websocket_target_authority(target)?;
            connect_via_http_proxy(&proxy.url, &target_authority, proxy.password_set).await
        }
        "socks5" => connect_via_socks5_proxy(&proxy.url, target).await,
        scheme => Err(WebSocketError::Io(io::Error::other(format!(
            "proxy: unknown scheme: {scheme}"
        )))),
    }
}

/// 连接 HTTP proxy，发送 CONNECT 并在 200 响应后返回透明 TCP stream。
///
/// WebSocket 为 `http` 注册 CONNECT dialer；本函数只处理
/// 该分支，其他 scheme 由 [`connect_via_proxy`] 分派。
async fn connect_via_http_proxy(
    proxy: &Url,
    target_authority: &str,
    password_set: bool,
) -> Result<TcpStream, WebSocketError> {
    let proxy_host = url_host_text(proxy).ok_or_else(|| {
        WebSocketError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "proxy URL has no host",
        ))
    })?;
    let proxy_port = proxy.port_or_known_default().unwrap_or(80);
    let mut stream = TcpStream::connect((proxy_host, proxy_port))
        .await
        .map_err(WebSocketError::Io)?;

    let mut connect_request =
        format!("CONNECT {target_authority} HTTP/1.1\r\nHost: {target_authority}\r\n");
    if password_set {
        let mut credentials = percent_decode_user_info(proxy.username());
        credentials.push(b':');
        credentials.extend(percent_decode_user_info(
            proxy.password().unwrap_or_default(),
        ));
        connect_request.push_str("Proxy-Authorization: Basic ");
        connect_request.push_str(&STANDARD.encode(credentials));
        connect_request.push_str("\r\n");
    }
    connect_request.push_str("\r\n");
    stream
        .write_all(connect_request.as_bytes())
        .await
        .map_err(WebSocketError::Io)?;

    let (status_code, reason) = read_proxy_response(&mut stream).await?;
    if status_code != 200 {
        // 优先返回代理提供的 reason；缺失时返回状态码。
        let message = if reason.is_empty() {
            status_code.to_string()
        } else {
            reason
        };
        return Err(WebSocketError::Io(io::Error::other(message)));
    }
    Ok(stream)
}

/// 使用 RFC 1928 SOCKS5（可选 RFC 1929 用户名密码）连接目标。
///
/// 域名以 SOCKS5 domain address 交给代理解析，不在本地做 DNS，
///。成功返回的 TCP stream 会在上层
/// 按 `ws`/`wss` 继续 WebSocket 或 rustls 握手。
async fn connect_via_socks5_proxy(proxy: &Url, target: &Url) -> Result<TcpStream, WebSocketError> {
    let proxy_host = url_host_text(proxy).ok_or_else(|| {
        WebSocketError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "proxy URL has no host",
        ))
    })?;
    // SOCKS5 URL 没有隐式 1080。因此在真正发起 DNS/连接前返回缺端口错误，
    // 避免错误地连到一个未配置的端口。
    let proxy_port = socks5_proxy_port(proxy).ok_or_else(|| {
        WebSocketError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "SOCKS5 proxy URL requires an explicit port",
        ))
    })?;
    let proxy_address = match proxy.host() {
        Some(Host::Ipv6(address)) => format!("[{address}]:{proxy_port}"),
        Some(Host::Domain(domain)) => format!("{domain}:{proxy_port}"),
        Some(Host::Ipv4(address)) => format!("{address}:{proxy_port}"),
        None => {
            return Err(WebSocketError::Io(io::Error::other(
                "proxy URL has no host",
            )));
        }
    };
    let mut stream = TcpStream::connect((proxy_host.as_str(), proxy_port))
        .await
        .map_err(WebSocketError::Io)?;

    let username = percent_decode_user_info(proxy.username());
    let password = percent_decode_user_info(proxy.password().unwrap_or_default());
    let has_auth = should_offer_socks5_auth(&username, &password);
    let methods: &[u8] = if has_auth { &[0x00, 0x02] } else { &[0x00] };
    let mut greeting = vec![0x05, u8::try_from(methods.len()).unwrap_or(0)];
    greeting.extend_from_slice(methods);
    stream.write_all(&greeting).await.map_err(|error| {
        WebSocketError::Io(io::Error::new(
            error.kind(),
            format!("proxy: failed to write greeting to SOCKS5 proxy at {proxy_address}: {error}"),
        ))
    })?;
    let mut selection = [0_u8; 2];
    stream.read_exact(&mut selection).await.map_err(|error| {
        WebSocketError::Io(io::Error::new(
            error.kind(),
            format!("proxy: failed to read greeting from SOCKS5 proxy at {proxy_address}: {error}"),
        ))
    })?;
    if selection[0] != 0x05 {
        return Err(WebSocketError::Io(io::Error::other(format!(
            "proxy: SOCKS5 proxy at {proxy_address} has unexpected version {}",
            selection[0]
        ))));
    }
    match selection[1] {
        0x00 => {}
        0x02 => authenticate_socks5(&mut stream, &proxy_address, &username, &password).await?,
        0xff => {
            return Err(WebSocketError::Io(io::Error::other(format!(
                "proxy: SOCKS5 proxy at {proxy_address} requires authentication"
            ))));
        }
        // RFC 1928 为后续认证方式保留了额外 method 值；代理选择非拒绝值时继续
        // CONNECT，由服务端决定是否接受后续请求。
        _ => {}
    }

    let port = target
        .port_or_known_default()
        .unwrap_or_else(|| if target.scheme() == "wss" { 443 } else { 80 });
    if port == 0 {
        return Err(WebSocketError::Io(io::Error::other(
            "proxy: port number out of range: 0",
        )));
    }
    let host = target.host().ok_or_else(|| {
        WebSocketError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "websocket URL has no host",
        ))
    })?;
    let mut request = vec![0x05, 0x01, 0x00];
    match host {
        Host::Ipv4(address) => {
            request.push(0x01);
            request.extend_from_slice(&address.octets());
        }
        Host::Ipv6(address) => {
            request.push(0x04);
            request.extend_from_slice(&address.octets());
        }
        Host::Domain(domain) => {
            let length = u8::try_from(domain.len()).map_err(|_| {
                WebSocketError::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("proxy: destination host name too long: {domain}"),
                ))
            })?;
            request.extend_from_slice(&[0x03, length]);
            request.extend_from_slice(domain.as_bytes());
        }
    }
    request.extend_from_slice(&port.to_be_bytes());
    stream.write_all(&request).await.map_err(|error| {
        WebSocketError::Io(io::Error::new(
            error.kind(),
            format!(
                "proxy: failed to write connect request to SOCKS5 proxy at {proxy_address}: {error}"
            ),
        ))
    })?;
    read_socks5_connect_response(&mut stream, &proxy_address).await?;
    Ok(stream)
}

/// 返回 SOCKS5 proxy URL 中显式声明的端口。
///
/// SOCKS5 proxy URL 不应用默认 1080 端口；未声明端口必须返回 `None`，
/// 由调用方生成缺端口错误。
pub(super) fn socks5_proxy_port(proxy: &Url) -> Option<u16> {
    proxy.port()
}

/// 判定 SOCKS5 greeting 是否应提供 RFC 1929 认证方法。
///
/// 只在用户名非空且用户名/密码都可由单字节长度
/// 表示时 offer method 2；超长或空用户名会只 offer no-auth。
pub(super) fn should_offer_socks5_auth(username: &[u8], password: &[u8]) -> bool {
    !username.is_empty() && username.len() < 256 && password.len() < 256
}

/// 执行 RFC 1929 SOCKS5 用户名/密码子协议。
async fn authenticate_socks5(
    stream: &mut TcpStream,
    proxy_address: &str,
    username: &[u8],
    password: &[u8],
) -> Result<(), WebSocketError> {
    // 在子协议层使用 uint8 cast；正常只有 greeting 已
    // offer method 2 才会进入，此时长度已被限制在 255 以内。
    let username_len = username.len() as u8;
    let password_len = password.len() as u8;
    let mut request = vec![0x01, username_len];
    request.extend_from_slice(username);
    request.push(password_len);
    request.extend_from_slice(password);
    stream
        .write_all(&request)
        .await
        .map_err(|error| {
            WebSocketError::Io(io::Error::new(
                error.kind(),
                format!(
                    "proxy: failed to write authentication request to SOCKS5 proxy at {proxy_address}: {error}"
                ),
            ))
        })?;
    let mut response = [0_u8; 2];
    stream
        .read_exact(&mut response)
        .await
        .map_err(|error| {
            WebSocketError::Io(io::Error::new(
                error.kind(),
                format!(
                    "proxy: failed to read authentication reply from SOCKS5 proxy at {proxy_address}: {error}"
                ),
            ))
        })?;
    if response[1] != 0x00 {
        return Err(WebSocketError::Io(io::Error::other(format!(
            "proxy: SOCKS5 proxy at {proxy_address} rejected username/password"
        ))));
    }
    Ok(())
}

/// 读取 SOCKS5 CONNECT 结果并消费可变长度的 bind address。
async fn read_socks5_connect_response(
    stream: &mut TcpStream,
    proxy_address: &str,
) -> Result<(), WebSocketError> {
    let mut header = [0_u8; 4];
    stream.read_exact(&mut header).await.map_err(|error| {
        WebSocketError::Io(io::Error::new(
            error.kind(),
            format!(
                "proxy: failed to read connect reply from SOCKS5 proxy at {proxy_address}: {error}"
            ),
        ))
    })?;
    let failure = match header[1] {
        0 => None,
        1 => Some("general failure"),
        2 => Some("connection forbidden"),
        3 => Some("network unreachable"),
        4 => Some("host unreachable"),
        5 => Some("connection refused"),
        6 => Some("TTL expired"),
        7 => Some("command not supported"),
        8 => Some("address type not supported"),
        _ => Some("unknown error"),
    };
    if let Some(failure) = failure {
        return Err(WebSocketError::Io(io::Error::other(format!(
            "proxy: SOCKS5 proxy at {proxy_address} failed to connect: {failure}"
        ))));
    }
    let address_len = match header[3] {
        0x01 => 4,
        0x04 => 16,
        0x03 => {
            let mut length = [0_u8; 1];
            stream
                .read_exact(&mut length)
                .await
                .map_err(|error| {
                    WebSocketError::Io(io::Error::new(
                        error.kind(),
                        format!(
                            "proxy: failed to read domain length from SOCKS5 proxy at {proxy_address}: {error}"
                        ),
                    ))
                })?;
            usize::from(length[0])
        }
        _ => {
            return Err(WebSocketError::Io(io::Error::other(format!(
                "proxy: got unknown address type {} from SOCKS5 proxy at {proxy_address}",
                header[3]
            ))));
        }
    };
    let mut address = vec![0_u8; address_len];
    stream.read_exact(&mut address).await.map_err(|error| {
        WebSocketError::Io(io::Error::new(
            error.kind(),
            format!("proxy: failed to read address from SOCKS5 proxy at {proxy_address}: {error}"),
        ))
    })?;
    // SOCKS5 握手在消费 bind address 后单独 ReadFull
    // 两字节端口。分开读取不仅保留顺序，也确保 address 完整而 port
    // 截断时返回 `failed to read port`，不能合并成 address 错误。
    let mut port = [0_u8; 2];
    stream.read_exact(&mut port).await.map_err(|error| {
        WebSocketError::Io(io::Error::new(
            error.kind(),
            format!("proxy: failed to read port from SOCKS5 proxy at {proxy_address}: {error}"),
        ))
    })?;
    Ok(())
}

/// 批量读取并解析代理响应，同时避免消费 header 后的隧道数据。
pub(super) async fn read_proxy_response(
    stream: &mut TcpStream,
) -> Result<(u16, String), WebSocketError> {
    const READ_CHUNK_SIZE: usize = 4096;

    let mut response_bytes = Vec::with_capacity(1024);
    let mut peek_buf = [0_u8; READ_CHUNK_SIZE];
    while response_bytes.len() < MAX_PROXY_RESPONSE_HEADER {
        let remaining = MAX_PROXY_RESPONSE_HEADER - response_bytes.len();
        let read = stream
            .peek(&mut peek_buf[..remaining.min(READ_CHUNK_SIZE)])
            .await
            .map_err(WebSocketError::Io)?;
        if read == 0 {
            return Err(WebSocketError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "proxy response ended before complete headers",
            )));
        }

        // previous_len: 本轮 peek 之前，已经累计并消费的响应 header 字节数
        let previous_len = response_bytes.len();
        response_bytes.extend_from_slice(&peek_buf[..read]);
        let parsed = {
            let mut headers = [httparse::EMPTY_HEADER; MAX_PROXY_RESPONSE_HEADERS];
            let mut response = httparse::Response::new(&mut headers);
            match response.parse(&response_bytes) {
                Ok(httparse::Status::Complete(header_end)) => Some((
                    header_end,
                    response.code.ok_or_else(malformed_proxy_response)?,
                    response.reason.unwrap_or_default().to_owned(),
                )),
                Ok(httparse::Status::Partial) => None,
                Err(_) => return Err(malformed_proxy_response()),
            }
        };
        match parsed {
            // None 消费本次全部 peek 数据，继续循环。
            None => {
                stream
                    .read_exact(&mut peek_buf[..read])
                    .await
                    .map_err(WebSocketError::Io)?;
            }
            // 只消费到 header 边界，保留本次 peek 到的隧道数据。
            Some((header_end, status_code, reason)) => {
                // 第一轮：已经累计 100 字节
                // 第二轮：peek 到 60 字节
                // previous_len = 100;
                // response_bytes.len() = 160;
                // 假设 httparse 发现完整 header 结束于累计 buffer 的第 130 字节：
                // 那么当前这一轮只应从 socket 消费：
                //
                // let consume = header_end - previous_len;
                // 130 - 100 = 30
                let consume = header_end - previous_len;
                // 只消费当前轮中的 header 部分: 30
                stream
                    .read_exact(&mut peek_buf[..consume])
                    .await
                    .map_err(WebSocketError::Io)?;
                return Ok((status_code, reason));
            }
        }
    }
    Err(WebSocketError::Io(io::Error::other(
        "proxy response header too large",
    )))
}

/// 构造代理响应无法按 HTTP 语法解析时使用的稳定错误。
fn malformed_proxy_response() -> WebSocketError {
    WebSocketError::Io(io::Error::other("malformed proxy response"))
}

/// 对 proxy URL user-info 执行 percent decode；`+` 在 URL user-info 中保持原字节。
fn percent_decode_user_info(value: &str) -> Vec<u8> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let (Some(high), Some(low)) =
                (hex_value(bytes[index + 1]), hex_value(bytes[index + 2]))
        {
            decoded.push((high << 4) | low);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    decoded
}

/// 将单个 ASCII 十六进制字符转为数值。
fn hex_value(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        b'A'..=b'F' => Some(value - b'A' + 10),
        _ => None,
    }
}

/// 返回 `[base, base + base/2)` 的随机时长。
#[must_use]
pub fn add_jitter(base: Duration) -> Duration {
    let window = base / 2;
    if window.is_zero() {
        return base;
    }
    let upper = u64::try_from(window.as_nanos()).unwrap_or(u64::MAX);
    base.saturating_add(Duration::from_nanos(rand::rng().random_range(0..upper)))
}

/// 解码允许未知字段的 Tunnel ProtoJSON。
fn decode_tunnel_request(data: &[u8]) -> Result<TunnelRequest, TunnelError> {
    serde_json::from_slice(data)
        .map_err(|error| TunnelError::message(format!("decode tunnel request: {error}")))
}
