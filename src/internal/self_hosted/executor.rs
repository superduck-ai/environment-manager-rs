//! 沙箱化工具执行器：统一承载 `bash`/`read`/`write`/`edit`/`grep`/`glob` 的路径白名单、环境变量清洗与 OS 级隔离执行。

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};

use nix::{
    sys::signal::{Signal, killpg},
    unistd::Pid,
};
use serde_json::{Value, json};
use tokio::{io::AsyncReadExt as _, process::Command};
use tokio_util::sync::CancellationToken;

use crate::internal::{
    mcp::servers::runtime_tools::Registry,
    sandbox::{NativeSandboxPolicy, PathGuard, wrap_with_native_sandbox},
};

const MAX_OUTPUT_BYTES: usize = 128 * 1024;
const DEFAULT_BASH_TIMEOUT_MS: u64 = 120_000;
const SAFE_ENV_KEYS: &[&str] = &[
    "PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "LC_ALL", "LC_CTYPE", "TERM",
];

#[derive(Clone, Debug)]
pub struct ToolExecutionOutcome {
    pub is_error: bool,
    pub output_text: String,
}

pub struct SandboxedToolExecutor {
    guard: PathGuard,
    registry: Arc<Registry>,
    sandbox_enabled: bool,
    temp_dir: PathBuf,
}

impl SandboxedToolExecutor {
    /// 创建绑定路径守卫与原生沙箱开关的工具执行器，并初始化隔离临时目录。
    pub fn new(guard: PathGuard, sandbox_enabled: bool) -> Result<Self, String> {
        let temp_dir = std::env::temp_dir().join(format!(
            "oma-sandbox-tmp-{}-{}",
            nix::unistd::geteuid().as_raw(),
            std::process::id()
        ));
        std::fs::create_dir_all(&temp_dir)
            .map_err(|error| format!("failed to create sandbox temp dir: {error}"))?;
        let registry = Arc::new(Registry::builtin(
            guard.default_work_dir().to_path_buf(),
            None,
        ));
        Ok(Self {
            guard,
            registry,
            sandbox_enabled,
            temp_dir,
        })
    }

    /// 按工具名分发执行六大内置工具，并支持取消令牌中断。
    pub async fn execute(
        &self,
        cancellation: &CancellationToken,
        tool_name: &str,
        input: Value,
    ) -> ToolExecutionOutcome {
        match tool_name {
            "bash" | "run_in_terminal" => self.execute_bash(cancellation, input).await,
            "read" | "file_read" => {
                self.execute_guarded_tool(cancellation, "read", input, false)
                    .await
            }
            "write" | "file_write" => {
                self.execute_guarded_tool(cancellation, "write", input, true)
                    .await
            }
            "edit" | "file_edit" => {
                self.execute_guarded_tool(cancellation, "edit", input, true)
                    .await
            }
            "grep" | "grep_run" => self.execute_search_tool(cancellation, "grep", input).await,
            "glob" | "glob_run" => self.execute_search_tool(cancellation, "glob", input).await,
            other => ToolExecutionOutcome {
                is_error: true,
                output_text: format!("unsupported tool: {other}"),
            },
        }
    }

    /// 先通过 `PathGuard` 校验读写路径权限，再委托内置文件工具执行。
    async fn execute_guarded_tool(
        &self,
        cancellation: &CancellationToken,
        tool_name: &str,
        mut input: Value,
        write: bool,
    ) -> ToolExecutionOutcome {
        let Some(obj) = input.as_object_mut() else {
            return ToolExecutionOutcome {
                is_error: true,
                output_text: "tool input must be a JSON object".to_owned(),
            };
        };
        let path_key = if obj.contains_key("file_path") {
            "file_path"
        } else {
            "path"
        };
        let raw_path = obj
            .get(path_key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let resolved = if write {
            self.guard.resolve_write(&raw_path)
        } else {
            self.guard.resolve_read(&raw_path)
        };
        let resolved = match resolved {
            Ok(path) => path,
            Err(error) => {
                return ToolExecutionOutcome {
                    is_error: true,
                    output_text: error,
                };
            }
        };
        obj.insert(
            path_key.to_owned(),
            Value::String(resolved.to_string_lossy().into_owned()),
        );
        self.invoke_registry_tool(cancellation, tool_name, input)
            .await
    }

    /// 校验搜索根目录权限后执行 `grep` 或 `glob` 工具。
    async fn execute_search_tool(
        &self,
        cancellation: &CancellationToken,
        tool_name: &str,
        mut input: Value,
    ) -> ToolExecutionOutcome {
        let Some(obj) = input.as_object_mut() else {
            return ToolExecutionOutcome {
                is_error: true,
                output_text: "tool input must be a JSON object".to_owned(),
            };
        };
        let raw_path = obj.get("path").and_then(Value::as_str);
        let resolved = match self.guard.resolve_work_dir(raw_path) {
            Ok(path) => path,
            Err(error) => {
                return ToolExecutionOutcome {
                    is_error: true,
                    output_text: error,
                };
            }
        };
        obj.insert(
            "path".to_owned(),
            Value::String(resolved.to_string_lossy().into_owned()),
        );
        self.invoke_registry_tool(cancellation, tool_name, input)
            .await
    }

    /// 调用内置 `mcp-server` 工具注册表并提取统一文本结果。
    async fn invoke_registry_tool(
        &self,
        cancellation: &CancellationToken,
        tool_name: &str,
        input: Value,
    ) -> ToolExecutionOutcome {
        let Some(tool) = self.registry.get(tool_name) else {
            return ToolExecutionOutcome {
                is_error: true,
                output_text: format!("tool {tool_name} is not registered"),
            };
        };
        if let Err(error) = tool.validate(&input) {
            return ToolExecutionOutcome {
                is_error: true,
                output_text: error,
            };
        }
        match tool.handle(cancellation.clone(), input).await {
            Ok(result) => {
                let text = result
                    .content
                    .into_iter()
                    .filter_map(|block| {
                        if !block.text.is_empty() {
                            Some(block.text)
                        } else {
                            None
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                ToolExecutionOutcome {
                    is_error: result.is_error,
                    output_text: truncate_output(&text),
                }
            }
            Err(error) => ToolExecutionOutcome {
                is_error: true,
                output_text: error,
            },
        }
    }

    /// 在清洗环境变量与原生 OS 沙箱保护下执行 `bash` 命令。
    async fn execute_bash(
        &self,
        cancellation: &CancellationToken,
        input: Value,
    ) -> ToolExecutionOutcome {
        let command_text = input
            .get("command")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_owned();
        if command_text.is_empty() {
            return ToolExecutionOutcome {
                is_error: true,
                output_text: "missing required parameter: command".to_owned(),
            };
        }
        let work_dir = match self
            .guard
            .resolve_work_dir(input.get("work_dir").and_then(Value::as_str))
        {
            Ok(dir) => dir,
            Err(error) => {
                return ToolExecutionOutcome {
                    is_error: true,
                    output_text: error,
                };
            }
        };
        let timeout_ms = input
            .get("timeout")
            .and_then(Value::as_u64)
            .filter(|value| *value > 0)
            .unwrap_or(DEFAULT_BASH_TIMEOUT_MS)
            .min(600_000);

        let base_args = vec!["-c".to_owned(), command_text];
        let mut _sandbox_guard = None;
        let (program, args) = if self.sandbox_enabled {
            let policy = NativeSandboxPolicy {
                allow_write: self.guard.writable_dirs(),
                deny_read: self.guard.denied_read_paths().to_vec(),
                temp_dir: self.temp_dir.clone(),
            };
            match wrap_with_native_sandbox(&policy, "/bin/bash", &base_args) {
                Ok(guard) => {
                    let program = guard.program.clone();
                    let args = guard.args.clone();
                    _sandbox_guard = Some(guard);
                    (program, args)
                }
                Err(error) => {
                    return ToolExecutionOutcome {
                        is_error: true,
                        output_text: format!("sandbox fail-closed: {error}"),
                    };
                }
            }
        } else {
            ("/bin/bash".to_owned(), base_args)
        };

        run_isolated_process(
            cancellation,
            &program,
            &args,
            &work_dir,
            &self.temp_dir,
            Duration::from_millis(timeout_ms),
        )
        .await
    }
}

/// 按最小白名单构造子进程环境变量，剥离所有 API Key、工作令牌与云厂商凭据。
pub fn sanitized_child_env(temp_dir: &Path) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    for key in SAFE_ENV_KEYS {
        if let Ok(value) = std::env::var(key)
            && !value.is_empty()
        {
            env.insert((*key).to_owned(), value);
        }
    }
    env.entry("PATH".to_owned())
        .or_insert_with(|| "/usr/local/bin:/usr/bin:/bin:/opt/homebrew/bin".to_owned());
    env.insert("TMPDIR".to_owned(), temp_dir.to_string_lossy().into_owned());
    env
}

/// 在独立进程组中运行子进程，支持超时与取消时的整组强杀清理。
async fn run_isolated_process(
    cancellation: &CancellationToken,
    program: &str,
    args: &[String],
    work_dir: &Path,
    temp_dir: &Path,
    timeout: Duration,
) -> ToolExecutionOutcome {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(work_dir)
        .env_clear()
        .envs(sanitized_child_env(temp_dir))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true);

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(error) => {
            return ToolExecutionOutcome {
                is_error: true,
                output_text: format!("failed to spawn command: {error}"),
            };
        }
    };
    let child_pid = child.id().map(|id| id as i32);
    let mut stdout = child.stdout.take();
    let mut stderr = child.stderr.take();
    let stdout_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Some(ref mut reader) = stdout {
            let _ = reader.read_to_end(&mut buf).await;
        }
        buf
    });
    let stderr_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        if let Some(ref mut reader) = stderr {
            let _ = reader.read_to_end(&mut buf).await;
        }
        buf
    });

    let wait_outcome = tokio::select! {
        biased;
        _ = cancellation.cancelled() => {
            terminate_process_group(child_pid);
            let _ = child.wait().await;
            return ToolExecutionOutcome {
                is_error: true,
                output_text: "command cancelled by user interrupt".to_owned(),
            };
        }
        res = tokio::time::timeout(timeout, child.wait()) => res,
    };

    match wait_outcome {
        Err(_) => {
            terminate_process_group(child_pid);
            let _ = child.wait().await;
            ToolExecutionOutcome {
                is_error: true,
                output_text: format!("command timed out after {}ms", timeout.as_millis()),
            }
        }
        Ok(Err(error)) => {
            terminate_process_group(child_pid);
            ToolExecutionOutcome {
                is_error: true,
                output_text: format!("failed to wait for command: {error}"),
            }
        }
        Ok(Ok(status)) => {
            let stdout_bytes = stdout_task.await.unwrap_or_default();
            let stderr_bytes = stderr_task.await.unwrap_or_default();
            let stdout_text = String::from_utf8_lossy(&stdout_bytes);
            let stderr_text = String::from_utf8_lossy(&stderr_bytes);
            let mut combined = String::new();
            if !stdout_text.is_empty() {
                combined.push_str(&stdout_text);
            }
            if !stderr_text.is_empty() {
                if !combined.is_empty() && !combined.ends_with('\n') {
                    combined.push('\n');
                }
                combined.push_str("--- stderr ---\n");
                combined.push_str(&stderr_text);
            }
            if !status.success() {
                let code = status.code().unwrap_or(-1);
                if combined.is_empty() {
                    combined = format!("command exited with status {code}");
                }
                return ToolExecutionOutcome {
                    is_error: true,
                    output_text: truncate_output(&combined),
                };
            }
            ToolExecutionOutcome {
                is_error: false,
                output_text: truncate_output(&combined),
            }
        }
    }
}

/// 向目标进程组发送 `SIGKILL`，彻底回收孤儿与孙进程。
fn terminate_process_group(pid: Option<i32>) {
    if let Some(raw_pid) = pid
        && raw_pid > 0
    {
        let _ = killpg(Pid::from_raw(raw_pid), Signal::SIGKILL);
    }
}

/// 按 UTF-8 字符边界安全截断超长工具输出。
fn truncate_output(text: &str) -> String {
    if text.len() <= MAX_OUTPUT_BYTES {
        return text.to_owned();
    }
    let mut end = MAX_OUTPUT_BYTES;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    let mut truncated = text[..end].to_owned();
    truncated.push_str("\n...[output truncated]");
    truncated
}

/// 将工具执行结果编码为兼容 Anthropic/OMA 协议的 `user.tool_result` 事件载荷。
pub fn build_tool_result_event(tool_use_id: &str, outcome: &ToolExecutionOutcome) -> Value {
    let content = if outcome.output_text.is_empty() {
        json!([])
    } else {
        json!([{
            "type": "text",
            "text": outcome.output_text,
        }])
    };
    json!({
        "type": "user.tool_result",
        "tool_use_id": tool_use_id,
        "is_error": outcome.is_error,
        "content": content
    })
}
