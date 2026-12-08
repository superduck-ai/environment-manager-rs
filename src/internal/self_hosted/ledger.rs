//! 基于本地磁盘原子文件的工具调用幂等账本，防止进程崩溃或断网重放导致副作用重复执行。

use std::{
    fs::{self, File},
    io::Write as _,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use tempfile::NamedTempFile;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LedgerState {
    Started,
    Completed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LedgerEntry {
    pub tool_use_id: String,
    pub tool_name: String,
    pub state: LedgerState,
    pub is_error: bool,
    pub output_text: String,
}

#[derive(Clone, Debug)]
pub struct ResultLedger {
    dir: PathBuf,
}

impl ResultLedger {
    /// 打开或创建权限为 `0700` 的工具调用结果账本目录。
    pub fn open(dir: PathBuf) -> Result<Self, String> {
        fs::create_dir_all(&dir)
            .map_err(|error| format!("failed to create ledger dir {}: {error}", dir.display()))?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
            .map_err(|error| format!("failed to chmod ledger dir {}: {error}", dir.display()))?;
        Ok(Self { dir })
    }

    /// 根据 `OMA_TOOL_CALL_LEDGER` 环境变量或会话 ID 解析默认账本目录。
    pub fn default_dir_for_session(session_id: &str) -> PathBuf {
        let base = std::env::var_os("OMA_TOOL_CALL_LEDGER")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                std::env::temp_dir().join(format!(
                    "oma-env-manager-ledger-{}",
                    nix::unistd::geteuid().as_raw()
                ))
            });
        base.join(sanitize_segment(session_id))
    }

    /// 读取指定 `tool_use_id` 的持久化记录（不存在时返回 `Ok(None)`）。
    pub fn get(&self, tool_use_id: &str) -> Result<Option<LedgerEntry>, String> {
        let path = self.entry_path(tool_use_id);
        match fs::read(&path) {
            Ok(bytes) => {
                let entry: LedgerEntry = serde_json::from_slice(&bytes)
                    .map_err(|error| format!("corrupt ledger entry {}: {error}", path.display()))?;
                Ok(Some(entry))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(format!("failed to read ledger {}: {error}", path.display())),
        }
    }

    /// 将 `tool_use_id` 原子标记为已开始执行，供崩溃恢复识别未完成调用。
    pub fn mark_started(&self, tool_use_id: &str, tool_name: &str) -> Result<(), String> {
        let entry = LedgerEntry {
            tool_use_id: tool_use_id.to_owned(),
            tool_name: tool_name.to_owned(),
            state: LedgerState::Started,
            is_error: false,
            output_text: String::new(),
        };
        self.write_atomic(tool_use_id, &entry)
    }

    /// 将已完成工具调用的结果原子落盘，用于断网重放与 reclaim 去重。
    pub fn save_completed(
        &self,
        tool_use_id: &str,
        tool_name: &str,
        is_error: bool,
        output_text: String,
    ) -> Result<(), String> {
        let entry = LedgerEntry {
            tool_use_id: tool_use_id.to_owned(),
            tool_name: tool_name.to_owned(),
            state: LedgerState::Completed,
            is_error,
            output_text,
        };
        self.write_atomic(tool_use_id, &entry)
    }

    /// 返回当前账本所在目录路径。
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// 通过 `0600` 临时文件写入、`sync_all` 与原子重命名持久化单条账本记录。
    fn write_atomic(&self, tool_use_id: &str, entry: &LedgerEntry) -> Result<(), String> {
        let payload = serde_json::to_vec(entry)
            .map_err(|error| format!("failed to serialize ledger entry: {error}"))?;
        let mut temp = NamedTempFile::new_in(&self.dir)
            .map_err(|error| format!("failed to create temp ledger file: {error}"))?;
        fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o600))
            .map_err(|error| format!("failed to chmod temp ledger file: {error}"))?;
        temp.write_all(&payload)
            .map_err(|error| format!("failed to write temp ledger file: {error}"))?;
        temp.as_file()
            .sync_all()
            .map_err(|error| format!("failed to sync temp ledger file: {error}"))?;
        let target = self.entry_path(tool_use_id);
        temp.persist(&target).map_err(|error| {
            format!(
                "failed to persist ledger file {}: {}",
                target.display(),
                error.error
            )
        })?;
        if let Ok(dir_file) = File::open(&self.dir) {
            let _ = dir_file.sync_all();
        }
        Ok(())
    }

    /// 计算指定 `tool_use_id` 对应的账本 JSON 文件路径。
    fn entry_path(&self, tool_use_id: &str) -> PathBuf {
        self.dir
            .join(format!("{}.json", sanitize_segment(tool_use_id)))
    }
}

/// 将任意标识符清洗为安全的文件系统单段名称。
fn sanitize_segment(raw: &str) -> String {
    raw.chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}
