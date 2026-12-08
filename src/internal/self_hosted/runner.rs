//! OMA `self_hosted` 零入站会话执行循环：负责 `ack`、CAS `heartbeat`、SSE/轮询消费与工具结果回传。

use std::{
    collections::HashSet,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::StreamExt as _;
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

use crate::internal::{api::build_reqwest_client, sandbox::PathGuard, util::escape_path_segment};

use super::{
    executor::{SandboxedToolExecutor, ToolExecutionOutcome, build_tool_result_event},
    ledger::{LedgerState, ResultLedger},
};

const MANAGED_AGENTS_BETA: &str = "managed-agents-2026-04-01";
const ANTHROPIC_VERSION: &str = "2023-06-01";
const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
const DEFAULT_HEARTBEAT_TTL_SECONDS: u64 = 60;
const FALLBACK_POLL_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Clone, Debug)]
pub struct SelfHostedRunnerConfig {
    pub api_base_url: String,
    pub environment_id: String,
    pub work_id: String,
    pub session_id: String,
    pub service_key: String,
    pub sessions_token: String,
    pub working_dir: PathBuf,
    pub allow_dirs: Vec<String>,
    pub sandbox_enabled: bool,
    pub ca_bundle: Option<PathBuf>,
    pub max_idle: Duration,
    pub heartbeat_interval: Duration,
    pub heartbeat_ttl_seconds: u64,
    pub ledger_dir: Option<PathBuf>,
}

#[derive(Debug, Deserialize)]
struct HeartbeatResponse {
    #[serde(default)]
    last_heartbeat: String,
    #[serde(default)]
    lease_extended: bool,
    #[serde(default)]
    state: String,
}

#[derive(Debug, Deserialize)]
struct EventsListResponse {
    #[serde(default)]
    data: Vec<Value>,
}

/// 运行单次 `self_hosted` 会话工作生命周期，直至会话结束、租约丢失或收到取消信号。
pub async fn run_self_hosted_work(
    config: SelfHostedRunnerConfig,
    cancellation: CancellationToken,
) -> Result<(), String> {
    let base_url = normalize_base_url(&config.api_base_url);
    let http_client = build_reqwest_client(
        Some(Duration::from_secs(30)),
        Some(Duration::from_secs(15)),
        config.ca_bundle.as_deref(),
    )?;
    let stream_client = build_reqwest_client(
        None,
        Some(Duration::from_secs(15)),
        config.ca_bundle.as_deref(),
    )?;

    let guard = PathGuard::new(&config.working_dir, &config.allow_dirs)?;
    let executor = Arc::new(SandboxedToolExecutor::new(guard, config.sandbox_enabled)?);
    let ledger_dir = config
        .ledger_dir
        .clone()
        .unwrap_or_else(|| ResultLedger::default_dir_for_session(&config.session_id));
    let ledger = Arc::new(ResultLedger::open(ledger_dir)?);

    if !config.service_key.is_empty()
        && !config.environment_id.is_empty()
        && !config.work_id.is_empty()
    {
        ack_work(
            &http_client,
            &base_url,
            &config.environment_id,
            &config.work_id,
            &config.service_key,
        )
        .await?;
    }

    let session_token = if !config.sessions_token.is_empty() {
        config.sessions_token.clone()
    } else {
        config.service_key.clone()
    };
    if session_token.is_empty() {
        return Err("missing work sessions token or environment key".to_owned());
    }

    let run_cancel = cancellation.child_token();
    let heartbeat_handle = if !config.environment_id.is_empty() && !config.work_id.is_empty() {
        let hb_client = http_client.clone();
        let hb_base = base_url.clone();
        let hb_env = config.environment_id.clone();
        let hb_work = config.work_id.clone();
        let hb_token = session_token.clone();
        let hb_cancel = run_cancel.clone();
        let hb_interval = if config.heartbeat_interval.is_zero() {
            DEFAULT_HEARTBEAT_INTERVAL
        } else {
            config.heartbeat_interval
        };
        let hb_ttl = if config.heartbeat_ttl_seconds == 0 {
            DEFAULT_HEARTBEAT_TTL_SECONDS
        } else {
            config.heartbeat_ttl_seconds
        };
        Some(tokio::spawn(async move {
            heartbeat_loop(
                hb_client,
                hb_base,
                hb_env,
                hb_work,
                hb_token,
                hb_interval,
                hb_ttl,
                hb_cancel,
            )
            .await;
        }))
    } else {
        None
    };

    let wake = Arc::new(Notify::new());
    let sse_cancel = run_cancel.child_token();
    let sse_handle = {
        let sse_client = stream_client.clone();
        let sse_base = base_url.clone();
        let sse_session = config.session_id.clone();
        let sse_token = session_token.clone();
        let sse_wake = wake.clone();
        tokio::spawn(async move {
            sse_watch_loop(
                sse_client,
                sse_base,
                sse_session,
                sse_token,
                sse_wake,
                sse_cancel,
            )
            .await;
        })
    };

    let active_tool_cancel: Arc<Mutex<Option<CancellationToken>>> = Arc::new(Mutex::new(None));
    let mut handled_ids: HashSet<String> = HashSet::new();
    let mut seen_interrupt_ids: HashSet<String> = HashSet::new();
    let mut idle_since: Option<Instant> = None;

    loop {
        if run_cancel.is_cancelled() {
            break;
        }
        match fetch_session_events(&http_client, &base_url, &config.session_id, &session_token)
            .await
        {
            Ok(events) => {
                let mut completed_tool_ids = HashSet::new();
                for event in &events {
                    if event.get("type").and_then(Value::as_str) == Some("user.tool_result")
                        && let Some(id) = event.get("tool_use_id").and_then(Value::as_str)
                    {
                        completed_tool_ids.insert(id.to_owned());
                    }
                    if event.get("type").and_then(Value::as_str) == Some("user.interrupt")
                        && let Some(id) = event.get("id").and_then(Value::as_str)
                        && seen_interrupt_ids.insert(id.to_owned())
                        && let Some(active) = active_tool_cancel.lock().await.as_ref()
                    {
                        active.cancel();
                    }
                }

                let mut pending_tools = Vec::new();
                for event in &events {
                    if event.get("type").and_then(Value::as_str) == Some("agent.tool_use")
                        && let Some(id) = event.get("id").and_then(Value::as_str)
                        && !completed_tool_ids.contains(id)
                        && !handled_ids.contains(id)
                    {
                        pending_tools.push(event.clone());
                    }
                }

                if !pending_tools.is_empty() {
                    idle_since = None;
                    for tool_event in pending_tools {
                        if run_cancel.is_cancelled() {
                            break;
                        }
                        let tool_use_id = tool_event
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned();
                        let tool_name = tool_event
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned();
                        let tool_input = tool_event
                            .get("input")
                            .cloned()
                            .unwrap_or_else(|| json!({}));

                        let tool_cancel = run_cancel.child_token();
                        *active_tool_cancel.lock().await = Some(tool_cancel.clone());
                        let outcome = execute_with_ledger(
                            &ledger,
                            &executor,
                            &tool_cancel,
                            &tool_use_id,
                            &tool_name,
                            tool_input,
                        )
                        .await;
                        *active_tool_cancel.lock().await = None;

                        if post_tool_result(
                            &http_client,
                            &base_url,
                            &config.session_id,
                            &session_token,
                            &tool_use_id,
                            &outcome,
                        )
                        .await
                        .is_ok()
                        {
                            handled_ids.insert(tool_use_id);
                        }
                    }
                } else if is_session_ended_turn(&events) {
                    if config.max_idle.is_zero() {
                        break;
                    }
                    let since = *idle_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= config.max_idle {
                        tracing::info!(
                            session_id = %config.session_id,
                            "session idle after end_turn; stopping work"
                        );
                        break;
                    }
                } else {
                    idle_since = None;
                }
            }
            Err(error) => {
                tracing::warn!(
                    session_id = %config.session_id,
                    error = %error,
                    "failed to fetch session events"
                );
                if error.contains("status 401") || error.contains("status 403") {
                    break;
                }
            }
        }

        let sleep_dur = match idle_since {
            Some(since) if !config.max_idle.is_zero() => config
                .max_idle
                .saturating_sub(since.elapsed())
                .min(FALLBACK_POLL_INTERVAL)
                .max(Duration::from_millis(50)),
            _ => FALLBACK_POLL_INTERVAL,
        };
        tokio::select! {
            biased;
            _ = run_cancel.cancelled() => break,
            _ = wake.notified() => {}
            _ = tokio::time::sleep(sleep_dur) => {}
        }
    }

    run_cancel.cancel();
    sse_handle.abort();
    if let Some(handle) = heartbeat_handle {
        handle.abort();
    }
    if !config.environment_id.is_empty() && !config.work_id.is_empty() {
        let _ = stop_work(
            &http_client,
            &base_url,
            &config.environment_id,
            &config.work_id,
            &session_token,
        )
        .await;
    }
    Ok(())
}

/// 结合本地幂等账本执行工具调用，命中已完成记录直接复用，检测到崩溃中途记录拒绝重复执行副作用。
async fn execute_with_ledger(
    ledger: &ResultLedger,
    executor: &SandboxedToolExecutor,
    cancellation: &CancellationToken,
    tool_use_id: &str,
    tool_name: &str,
    tool_input: Value,
) -> ToolExecutionOutcome {
    if let Ok(Some(existing)) = ledger.get(tool_use_id) {
        return match existing.state {
            LedgerState::Completed => ToolExecutionOutcome {
                is_error: existing.is_error,
                output_text: existing.output_text,
            },
            LedgerState::Started => ToolExecutionOutcome {
                is_error: true,
                output_text: format!(
                    "tool execution {tool_use_id} ({tool_name}) was interrupted before completion; refusing to replay side effects"
                ),
            },
        };
    }
    if let Err(error) = ledger.mark_started(tool_use_id, tool_name) {
        return ToolExecutionOutcome {
            is_error: true,
            output_text: format!("failed to persist ledger start state: {error}"),
        };
    }
    let outcome = executor.execute(cancellation, tool_name, tool_input).await;
    if let Err(error) = ledger.save_completed(
        tool_use_id,
        tool_name,
        outcome.is_error,
        outcome.output_text.clone(),
    ) {
        tracing::warn!(tool_use_id = %tool_use_id, error = %error, "failed to persist ledger completion");
    }
    outcome
}

/// 判断会话事件流最后状态是否为 `end_turn` 驱动的 `session.status_idle`。
fn is_session_ended_turn(events: &[Value]) -> bool {
    for event in events.iter().rev() {
        match event.get("type").and_then(Value::as_str) {
            Some("session.status_terminated") => return true,
            Some("session.status_idle") => {
                let stop_type = event
                    .get("stop_reason")
                    .and_then(|v| v.get("type"))
                    .and_then(Value::as_str);
                return stop_type == Some("end_turn");
            }
            Some("session.status_running") | Some("agent.tool_use") | Some("user.message") => {
                return false;
            }
            _ => {}
        }
    }
    false
}

/// 使用环境密钥向服务端发送工作认领确认（`ack`）。
async fn ack_work(
    client: &Client,
    base_url: &str,
    env_id: &str,
    work_id: &str,
    token: &str,
) -> Result<(), String> {
    let url = format!(
        "{base_url}/v1/environments/{}/work/{}/ack?beta=true",
        escape_path_segment(env_id),
        escape_path_segment(work_id)
    );
    let response = client
        .post(&url)
        .bearer_auth(token)
        .header("anthropic-version", ANTHROPIC_VERSION)
        .header("anthropic-beta", MANAGED_AGENTS_BETA)
        .send()
        .await
        .map_err(|error| format!("ack request failed: {error}"))?;
    let status = response.status();
    if status == StatusCode::OK || status == StatusCode::NO_CONTENT {
        return Ok(());
    }
    let body = response.text().await.unwrap_or_default();
    Err(format!("ack returned status {}: {body}", status.as_u16()))
}

#[allow(clippy::too_many_arguments)]
/// 周期性发送 CAS 租约心跳，在租约被回收（409/412/401）或 `lease_extended=false` 时立即取消执行。
async fn heartbeat_loop(
    client: Client,
    base_url: String,
    env_id: String,
    work_id: String,
    token: String,
    interval: Duration,
    ttl_seconds: u64,
    cancellation: CancellationToken,
) {
    let mut expected = "NO_HEARTBEAT".to_owned();
    loop {
        let url = format!(
            "{base_url}/v1/environments/{}/work/{}/heartbeat?beta=true&expected_last_heartbeat={}&desired_ttl_seconds={ttl_seconds}",
            escape_path_segment(&env_id),
            escape_path_segment(&work_id),
            escape_path_segment(&expected),
        );
        let resp = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return,
            res = client
                .post(&url)
                .bearer_auth(&token)
                .header("anthropic-version", ANTHROPIC_VERSION)
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .send() => res,
        };
        match resp {
            Ok(response) => {
                let status = response.status();
                if status == StatusCode::CONFLICT
                    || status == StatusCode::PRECONDITION_FAILED
                    || status == StatusCode::UNAUTHORIZED
                    || status == StatusCode::FORBIDDEN
                {
                    tracing::warn!(
                        work_id = %work_id,
                        status = status.as_u16(),
                        "heartbeat lease lost; stopping local execution"
                    );
                    cancellation.cancel();
                    return;
                }
                if status.is_success()
                    && let Ok(parsed) = response.json::<HeartbeatResponse>().await
                {
                    if !parsed.last_heartbeat.is_empty() {
                        expected = parsed.last_heartbeat;
                    }
                    if !parsed.lease_extended
                        || parsed.state == "stopping"
                        || parsed.state == "stopped"
                    {
                        tracing::info!(
                            work_id = %work_id,
                            state = %parsed.state,
                            "heartbeat indicates stop; cancelling runner"
                        );
                        cancellation.cancel();
                        return;
                    }
                }
            }
            Err(error) => {
                tracing::warn!(work_id = %work_id, error = %error, "transient heartbeat failure");
            }
        }
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return,
            _ = tokio::time::sleep(interval) => {}
        }
    }
}

/// 持续监听会话 SSE 事件流，并在新事件到达时唤醒主执行循环。
async fn sse_watch_loop(
    client: Client,
    base_url: String,
    session_id: String,
    token: String,
    wake: Arc<Notify>,
    cancellation: CancellationToken,
) {
    let url = format!(
        "{base_url}/v1/sessions/{}/events/stream?beta=true",
        escape_path_segment(&session_id)
    );
    while !cancellation.is_cancelled() {
        let resp = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return,
            res = client
                .get(&url)
                .bearer_auth(&token)
                .header("anthropic-version", ANTHROPIC_VERSION)
                .header("anthropic-beta", MANAGED_AGENTS_BETA)
                .header("accept", "text/event-stream")
                .send() => res,
        };
        match resp {
            Ok(response) if response.status().is_success() => {
                let mut stream = response.bytes_stream();
                while !cancellation.is_cancelled() {
                    let next = tokio::select! {
                        biased;
                        _ = cancellation.cancelled() => return,
                        chunk = stream.next() => chunk,
                    };
                    match next {
                        Some(Ok(bytes)) if !bytes.is_empty() => {
                            wake.notify_one();
                        }
                        Some(Ok(_)) => {}
                        _ => break,
                    }
                }
            }
            _ => {}
        }
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return,
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
        }
    }
}

/// 按顺序拉取当前会话的事件列表，用于补漏与幂等去重。
async fn fetch_session_events(
    client: &Client,
    base_url: &str,
    session_id: &str,
    token: &str,
) -> Result<Vec<Value>, String> {
    let url = format!(
        "{base_url}/v1/sessions/{}/events?beta=true&limit=1000&order=asc",
        escape_path_segment(session_id)
    );
    let response = client
        .get(&url)
        .bearer_auth(token)
        .header("anthropic-version", ANTHROPIC_VERSION)
        .header("anthropic-beta", MANAGED_AGENTS_BETA)
        .send()
        .await
        .map_err(|error| format!("fetch events failed: {error}"))?;
    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        return Err(format!(
            "fetch events returned status {}: {body}",
            status.as_u16()
        ));
    }
    let parsed: EventsListResponse = response
        .json()
        .await
        .map_err(|error| format!("decode events failed: {error}"))?;
    Ok(parsed.data)
}

/// 将工具执行结果以 `user.tool_result` 事件回传给 OMA 会话接口。
async fn post_tool_result(
    client: &Client,
    base_url: &str,
    session_id: &str,
    token: &str,
    tool_use_id: &str,
    outcome: &ToolExecutionOutcome,
) -> Result<(), String> {
    let url = format!(
        "{base_url}/v1/sessions/{}/events?beta=true",
        escape_path_segment(session_id)
    );
    let payload = json!({
        "events": [build_tool_result_event(tool_use_id, outcome)]
    });
    let response = client
        .post(&url)
        .bearer_auth(token)
        .header("anthropic-version", ANTHROPIC_VERSION)
        .header("anthropic-beta", MANAGED_AGENTS_BETA)
        .json(&payload)
        .send()
        .await
        .map_err(|error| format!("post tool_result failed: {error}"))?;
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    let body = response.text().await.unwrap_or_default();
    Err(format!(
        "post tool_result returned status {}: {body}",
        status.as_u16()
    ))
}

/// 在会话退出时向服务端发送 `stop(force=true)` 释放工作租约。
async fn stop_work(
    client: &Client,
    base_url: &str,
    env_id: &str,
    work_id: &str,
    token: &str,
) -> Result<(), String> {
    let url = format!(
        "{base_url}/v1/environments/{}/work/{}/stop?beta=true",
        escape_path_segment(env_id),
        escape_path_segment(work_id)
    );
    let _ = client
        .post(&url)
        .bearer_auth(token)
        .header("anthropic-version", ANTHROPIC_VERSION)
        .header("anthropic-beta", MANAGED_AGENTS_BETA)
        .json(&json!({"force": true}))
        .send()
        .await;
    Ok(())
}

/// 规范化 API 基地址，去除尾部斜杠。
fn normalize_base_url(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_owned()
    } else {
        format!("https://{trimmed}")
    }
}
