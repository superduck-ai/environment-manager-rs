//! 跨平台 `CLOEXEC` 匿名管道工具（Linux 使用 `pipe2`，macOS 回退 `pipe` + `fcntl`）。

use std::os::fd::OwnedFd;

#[cfg(target_os = "linux")]
use nix::fcntl::OFlag;
#[cfg(not(target_os = "linux"))]
use nix::fcntl::{FcntlArg, FdFlag, fcntl};

/// 创建一对设置了 `FD_CLOEXEC` 标志的匿名管道文件描述符。
pub(crate) fn cloexec_pipe() -> Result<(OwnedFd, OwnedFd), nix::Error> {
    #[cfg(target_os = "linux")]
    {
        nix::unistd::pipe2(OFlag::O_CLOEXEC)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let (read_end, write_end) = nix::unistd::pipe()?;
        fcntl(&read_end, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC))?;
        fcntl(&write_end, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC))?;
        Ok((read_end, write_end))
    }
}
