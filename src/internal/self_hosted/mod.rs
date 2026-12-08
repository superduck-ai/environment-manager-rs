//! OMA `self_hosted` 零入站轮询执行器、本地幂等账本与原生沙箱工具调度模块。

/// 沙箱工具执行器。
pub mod executor;
/// 工具调用幂等账本。
pub mod ledger;
/// 自托管工作循环运行器。
pub mod runner;

pub use executor::{SandboxedToolExecutor, ToolExecutionOutcome, sanitized_child_env};
pub use ledger::{LedgerEntry, LedgerState, ResultLedger};
pub use runner::{SelfHostedRunnerConfig, run_self_hosted_work};
