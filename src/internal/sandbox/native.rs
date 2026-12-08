//! 原生操作系统沙箱封装：macOS 使用 Seatbelt（`sandbox-exec`），Linux 使用 `bwrap` 只读根挂载。

use std::{
    collections::BTreeSet,
    io::Write as _,
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
};

use tempfile::NamedTempFile;

#[derive(Clone, Debug)]
pub struct NativeSandboxPolicy {
    pub allow_write: Vec<PathBuf>,
    pub deny_read: Vec<PathBuf>,
    pub temp_dir: PathBuf,
}

pub struct NativeSandboxGuard {
    _profile: Option<NamedTempFile>,
    pub program: String,
    pub args: Vec<String>,
}

/// 检测当前平台原生 OS 沙箱后端是否可用（缺失时 fail-closed 报错）。
pub fn native_sandbox_available() -> Result<&'static str, String> {
    #[cfg(target_os = "macos")]
    {
        if Path::new("/usr/bin/sandbox-exec").exists() {
            return Ok("/usr/bin/sandbox-exec");
        }
        Err("macOS sandbox-exec not found at /usr/bin/sandbox-exec".to_owned())
    }
    #[cfg(target_os = "linux")]
    {
        if find_in_path("bwrap").is_some() {
            return Ok("bwrap");
        }
        Err("Linux bubblewrap (bwrap) not found in PATH".to_owned())
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        Err("native OS sandbox is not supported on this operating system".to_owned())
    }
}

/// 将待执行命令包装在当前平台原生 OS 沙箱进程启动参数中。
pub fn wrap_with_native_sandbox(
    policy: &NativeSandboxPolicy,
    command: &str,
    args: &[String],
) -> Result<NativeSandboxGuard, String> {
    #[cfg(target_os = "macos")]
    {
        wrap_macos_seatbelt(policy, command, args)
    }
    #[cfg(target_os = "linux")]
    {
        wrap_linux_bwrap(policy, command, args)
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (policy, command, args);
        Err("native OS sandbox is not supported on this operating system".to_owned())
    }
}

#[cfg(target_os = "macos")]
/// 生成 macOS Seatbelt 临时策略文件并返回 `sandbox-exec` 调用包装。
fn wrap_macos_seatbelt(
    policy: &NativeSandboxPolicy,
    command: &str,
    args: &[String],
) -> Result<NativeSandboxGuard, String> {
    let seatbelt = native_sandbox_available()?;
    let sbpl = render_seatbelt_profile(policy);
    let mut profile = NamedTempFile::new()
        .map_err(|error| format!("failed to create Seatbelt profile: {error}"))?;
    std::fs::set_permissions(profile.path(), std::fs::Permissions::from_mode(0o600))
        .map_err(|error| format!("failed to chmod Seatbelt profile: {error}"))?;
    profile
        .write_all(sbpl.as_bytes())
        .map_err(|error| format!("failed to write Seatbelt profile: {error}"))?;
    profile
        .flush()
        .map_err(|error| format!("failed to flush Seatbelt profile: {error}"))?;

    let mut wrapped = Vec::with_capacity(args.len() + 4);
    wrapped.push("-f".to_owned());
    wrapped.push(profile.path().to_string_lossy().into_owned());
    wrapped.push("--".to_owned());
    wrapped.push(command.to_owned());
    wrapped.extend(args.iter().cloned());

    Ok(NativeSandboxGuard {
        _profile: Some(profile),
        program: seatbelt.to_owned(),
        args: wrapped,
    })
}

/// 将跨平台沙箱策略渲染为 macOS Seatbelt SBPL 规则文本。
pub fn render_seatbelt_profile(policy: &NativeSandboxPolicy) -> String {
    let mut rules = String::from("(version 1)\n(allow default)\n");
    let mut deny_paths = BTreeSet::new();
    for path in &policy.deny_read {
        collect_path_variants(path, &mut deny_paths);
    }
    for path in deny_paths {
        rules.push_str(&format!(
            "(deny file-read* (subpath \"{}\"))\n",
            escape_sbpl(&path)
        ));
    }
    rules.push_str("(deny file-write*)\n");
    rules.push_str("(allow file-write* (literal \"/dev/null\") (literal \"/dev/zero\") (literal \"/dev/tty\"))\n");
    let mut write_paths = BTreeSet::new();
    for path in &policy.allow_write {
        collect_path_variants(path, &mut write_paths);
    }
    collect_path_variants(&policy.temp_dir, &mut write_paths);
    for path in write_paths {
        rules.push_str(&format!(
            "(allow file-write* (subpath \"{}\"))\n",
            escape_sbpl(&path)
        ));
    }
    rules
}

#[cfg(target_os = "linux")]
/// 使用 Linux `bwrap` 构造只读根与白名单可写挂载的隔离命令参数。
fn wrap_linux_bwrap(
    policy: &NativeSandboxPolicy,
    command: &str,
    args: &[String],
) -> Result<NativeSandboxGuard, String> {
    let bwrap = native_sandbox_available()?;
    let mut wrapped = vec![
        "--die-with-parent".to_owned(),
        "--ro-bind".to_owned(),
        "/".to_owned(),
        "/".to_owned(),
        "--dev".to_owned(),
        "/dev".to_owned(),
        "--proc".to_owned(),
        "/proc".to_owned(),
        "--tmpfs".to_owned(),
        "/tmp".to_owned(),
    ];
    for dir in &policy.allow_write {
        let rendered = dir.to_string_lossy().into_owned();
        wrapped.push("--bind".to_owned());
        wrapped.push(rendered.clone());
        wrapped.push(rendered);
    }
    let temp_rendered = policy.temp_dir.to_string_lossy().into_owned();
    wrapped.push("--bind".to_owned());
    wrapped.push(temp_rendered.clone());
    wrapped.push(temp_rendered);
    for denied in &policy.deny_read {
        if let Ok(meta) = std::fs::metadata(denied) {
            let rendered = denied.to_string_lossy().into_owned();
            if meta.is_dir() {
                wrapped.push("--tmpfs".to_owned());
                wrapped.push(rendered);
            } else {
                wrapped.push("--ro-bind".to_owned());
                wrapped.push("/dev/null".to_owned());
                wrapped.push(rendered);
            }
        }
    }
    wrapped.push("--".to_owned());
    wrapped.push(command.to_owned());
    wrapped.extend(args.iter().cloned());
    Ok(NativeSandboxGuard {
        _profile: None,
        program: bwrap.to_owned(),
        args: wrapped,
    })
}

#[cfg(target_os = "linux")]
/// 在当前 `PATH` 环境变量中查找可执行文件路径。
fn find_in_path(binary: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(binary);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// 收集原始路径与规范化路径两种写法，覆盖 macOS `/var` 与 `/private/var` 等系统软链。
fn collect_path_variants(path: &Path, out: &mut BTreeSet<String>) {
    let raw = path.to_string_lossy().into_owned();
    if !raw.is_empty() {
        out.insert(raw);
    }
    if let Ok(canon) = std::fs::canonicalize(path) {
        let rendered = canon.to_string_lossy().into_owned();
        if !rendered.is_empty() {
            out.insert(rendered);
        }
    }
}

/// 对 SBPL 策略字符串中的反斜杠与双引号做转义。
fn escape_sbpl(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}
