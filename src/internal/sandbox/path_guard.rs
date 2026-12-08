//! 路径访问白名单与敏感目录黑名单守卫，防止目录穿越、符号链接逃逸与越权读取凭据。

use std::{
    collections::BTreeSet,
    path::{Component, Path, PathBuf},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessMode {
    ReadOnly,
    ReadWrite,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AllowedDir {
    pub path: PathBuf,
    pub canonical: PathBuf,
    pub mode: AccessMode,
}

#[derive(Clone, Debug)]
pub struct PathGuard {
    default_work_dir: PathBuf,
    allowed: Vec<AllowedDir>,
    denied_reads: Vec<PathBuf>,
}

const DEFAULT_DENY_READ: &[&str] = &[
    "~/.ssh",
    "~/.aws",
    "~/.config/gcloud",
    "/etc/shadow",
    "/etc/passwd-",
    "/secrets",
];

impl PathGuard {
    /// 使用默认可写工作目录与额外授权规则构造路径守卫。
    pub fn new(default_work_dir: &Path, extra_specs: &[String]) -> Result<Self, String> {
        let default_canonical = resolve_canonical_existing(default_work_dir)?;
        let mut allowed = vec![AllowedDir {
            path: default_work_dir.to_owned(),
            canonical: default_canonical.clone(),
            mode: AccessMode::ReadWrite,
        }];
        for spec in extra_specs {
            let (raw_path, mode) = parse_allow_dir_spec(spec)?;
            let canonical = resolve_canonical_existing(&raw_path)?;
            if let Some(existing) = allowed.iter_mut().find(|item| item.canonical == canonical) {
                if mode == AccessMode::ReadOnly {
                    existing.mode = AccessMode::ReadOnly;
                }
            } else {
                allowed.push(AllowedDir {
                    path: raw_path,
                    canonical,
                    mode,
                });
            }
        }
        allowed.sort_by_key(|b| std::cmp::Reverse(b.canonical.components().count()));

        let denied_reads = default_deny_read_paths();
        Ok(Self {
            default_work_dir: default_canonical,
            allowed,
            denied_reads,
        })
    }

    /// 返回规范化后的默认工作目录路径。
    pub fn default_work_dir(&self) -> &Path {
        &self.default_work_dir
    }

    /// 返回全部允许写入的规范化目录列表。
    pub fn writable_dirs(&self) -> Vec<PathBuf> {
        self.allowed
            .iter()
            .filter(|dir| dir.mode == AccessMode::ReadWrite)
            .map(|dir| dir.canonical.clone())
            .collect()
    }

    /// 返回强制禁止读取的敏感路径列表。
    pub fn denied_read_paths(&self) -> &[PathBuf] {
        &self.denied_reads
    }

    /// 校验并解析只读访问目标路径。
    pub fn resolve_read(&self, raw: &str) -> Result<PathBuf, String> {
        self.resolve(raw, false)
    }

    /// 校验并解析写入访问目标路径。
    pub fn resolve_write(&self, raw: &str) -> Result<PathBuf, String> {
        self.resolve(raw, true)
    }

    /// 校验并返回命令执行工作目录（为空时回落到默认工作目录）。
    pub fn resolve_work_dir(&self, raw: Option<&str>) -> Result<PathBuf, String> {
        match raw.map(str::trim).filter(|value| !value.is_empty()) {
            Some(path) => self.resolve(path, false),
            None => Ok(self.default_work_dir.clone()),
        }
    }

    /// 按最深匹配目录规则校验路径读写权限，并拦截所有敏感黑名单路径。
    fn resolve(&self, raw: &str, write: bool) -> Result<PathBuf, String> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("path must not be empty".to_owned());
        }
        let expanded = expand_tilde(trimmed);
        let candidate = if expanded.is_absolute() {
            expanded
        } else {
            self.default_work_dir.join(expanded)
        };
        let normalized = lexical_normalize(&candidate);
        let canonical = resolve_canonical_allowing_missing(&normalized)?;
        if self.is_denied_read(&normalized) || self.is_denied_read(&canonical) {
            return Err(format!(
                "access to sensitive path {} is denied by sandbox policy",
                trimmed
            ));
        }
        let Some(matched) = self
            .allowed
            .iter()
            .find(|dir| canonical.starts_with(&dir.canonical))
        else {
            return Err(format!(
                "path {} resolves outside allowed sandbox directories",
                trimmed
            ));
        };
        if write && matched.mode != AccessMode::ReadWrite {
            return Err(format!(
                "write access to read-only sandbox directory is denied for {}",
                trimmed
            ));
        }
        Ok(canonical)
    }

    /// 判断规范化路径是否命中强制禁止读取的敏感路径前缀。
    fn is_denied_read(&self, target: &Path) -> bool {
        self.denied_reads
            .iter()
            .any(|denied| target == denied || target.starts_with(denied))
    }
}

/// 解析 `<dir>`、`<dir>:ro` 或 `<dir>:rw` 格式的目录授权参数。
pub fn parse_allow_dir_spec(spec: &str) -> Result<(PathBuf, AccessMode), String> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return Err("allow-dir specification must not be empty".to_owned());
    }
    if let Some(prefix) = trimmed.strip_suffix(":ro") {
        return Ok((expand_tilde(prefix), AccessMode::ReadOnly));
    }
    if let Some(prefix) = trimmed.strip_suffix(":rw") {
        return Ok((expand_tilde(prefix), AccessMode::ReadWrite));
    }
    Ok((expand_tilde(trimmed), AccessMode::ReadWrite))
}

/// 构造默认禁止读取的敏感目录与凭据路径集合（含 `~/.ssh`、`~/.aws` 等）。
pub fn default_deny_read_paths() -> Vec<PathBuf> {
    let mut set = BTreeSet::new();
    for raw in DEFAULT_DENY_READ {
        let expanded = lexical_normalize(&expand_tilde(raw));
        set.insert(expanded.clone());
        if let Ok(resolved) = resolve_canonical_allowing_missing(&expanded) {
            set.insert(resolved);
        }
    }
    set.into_iter().collect()
}

/// 将路径前缀 `~` 与 `~/` 展开为当前用户的 `HOME` 目录。
pub fn expand_tilde(raw: &str) -> PathBuf {
    if raw == "~"
        && let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty())
    {
        return PathBuf::from(home);
    }
    if let Some(rest) = raw.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty())
    {
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(raw)
}

/// 解析已存在路径的规范绝对路径。
fn resolve_canonical_existing(path: &Path) -> Result<PathBuf, String> {
    let normalized = lexical_normalize(path);
    std::fs::canonicalize(&normalized).map_err(|error| {
        format!(
            "failed to resolve sandbox directory {}: {error}",
            normalized.display()
        )
    })
}

/// 对尚不存在的新建目标逐级回溯最近存在的祖先目录做规范化，防止父目录软链逃逸。
fn resolve_canonical_allowing_missing(path: &Path) -> Result<PathBuf, String> {
    if let Ok(resolved) = std::fs::canonicalize(path) {
        return Ok(resolved);
    }
    let mut missing_tail = Vec::new();
    let mut cursor = path.to_path_buf();
    loop {
        if let Ok(resolved_parent) = std::fs::canonicalize(&cursor) {
            let mut full = resolved_parent;
            for part in missing_tail.iter().rev() {
                full.push(part);
            }
            return Ok(lexical_normalize(&full));
        }
        let Some(name) = cursor.file_name() else {
            return Err(format!("cannot resolve path {}", path.display()));
        };
        missing_tail.push(name.to_os_string());
        if !cursor.pop() {
            return Err(format!("cannot resolve path {}", path.display()));
        }
    }
}

/// 在不访问文件系统的前提下做词法级 `.` / `..` 路径折叠。
fn lexical_normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => out.push(prefix.as_os_str()),
            Component::RootDir => out.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(part) => out.push(part),
        }
    }
    out
}
