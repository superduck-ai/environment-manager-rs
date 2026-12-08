//! Environment Manager 的可测试库入口。
//!
//! 二进制入口只负责参数分发、运行时初始化和退出码处理；业务模块默认限制在 crate
//! 内部，避免无意建立新的公共 Rust API。

#[cfg(not(unix))]
compile_error!("仅支持 Unix（Linux 与 macOS）构建目标");

pub mod cmd;
// Edition 2024 将 `gen` 作为保留字；raw identifier 只影响 Rust 源码写法，
// 文件路径和公开模块名称仍保持 `gen`，便于。
pub mod r#gen;
pub mod internal;
