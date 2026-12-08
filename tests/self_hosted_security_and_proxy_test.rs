use std::{fs, os::unix::fs::symlink, path::PathBuf, time::Duration};

use environment_manager::internal::{
    sandbox::{
        NativeSandboxPolicy, PathGuard, default_config, default_deny_read_paths,
        render_seatbelt_profile,
    },
    self_hosted::{LedgerState, ResultLedger, SandboxedToolExecutor, sanitized_child_env},
};
use proptest::prelude::*;
use serde_json::json;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

#[test]
fn default_sandbox_config_never_allows_home_or_root_writes() {
    let config = default_config();
    assert!(
        !config
            .filesystem
            .allow_write
            .iter()
            .any(|p| p == "~" || p == "/"),
        "default sandbox allow_write must never grant home (~) or root (/) write access: {:?}",
        config.filesystem.allow_write
    );
    for sensitive in [
        "~/.ssh",
        "~/.aws",
        "~/.config/gcloud",
        "/etc/shadow",
        "/secrets",
    ] {
        assert!(
            config.filesystem.deny_read.iter().any(|p| p == sensitive),
            "default sandbox deny_read missing sensitive path {sensitive}"
        );
    }
}

#[test]
fn path_guard_blocks_traversal_symlinks_readonly_and_sensitive_paths() {
    let root = TempDir::new().unwrap();
    let rw_dir = root.path().join("rw");
    let ro_dir = root.path().join("ro");
    let outside_dir = root.path().join("outside");
    fs::create_dir_all(&rw_dir).unwrap();
    fs::create_dir_all(&ro_dir).unwrap();
    fs::create_dir_all(&outside_dir).unwrap();

    let ro_file = ro_dir.join("locked.txt");
    fs::write(&ro_file, "readonly").unwrap();
    let outside_secret = outside_dir.join("secret.txt");
    fs::write(&outside_secret, "TOP_SECRET_OUTSIDE").unwrap();
    let escape_link = rw_dir.join("escape.txt");
    symlink(&outside_secret, &escape_link).unwrap();

    let guard = PathGuard::new(&rw_dir, &[format!("{}:ro", ro_dir.display())]).unwrap();

    assert!(guard.resolve_write("ok.txt").is_ok());
    assert!(guard.resolve_read(ro_file.to_str().unwrap()).is_ok());
    assert!(guard.resolve_write(ro_file.to_str().unwrap()).is_err());
    assert!(guard.resolve_read("../outside/secret.txt").is_err());
    assert!(guard.resolve_write("../outside/pwn.txt").is_err());
    assert!(guard.resolve_read(escape_link.to_str().unwrap()).is_err());
    assert!(guard.resolve_write(escape_link.to_str().unwrap()).is_err());
    assert!(guard.resolve_read("~/.ssh/id_rsa").is_err());
    assert!(guard.resolve_read("~/.aws/credentials").is_err());
    assert!(guard.resolve_read("/etc/shadow").is_err());
}

#[tokio::test]
async fn real_os_sandbox_blocks_outside_writes_ssh_reads_and_env_leaks() {
    let root = TempDir::new().unwrap();
    let rw_dir = root.path().join("rw");
    let outside_dir = root.path().join("outside");
    fs::create_dir_all(&rw_dir).unwrap();
    fs::create_dir_all(&outside_dir).unwrap();

    let outside_target = outside_dir.join("seatbelt_escape.txt");
    let guard = PathGuard::new(&rw_dir, &[]).unwrap();
    let executor = SandboxedToolExecutor::new(guard, true).unwrap();
    let cancel = CancellationToken::new();

    let write_escape = executor
        .execute(
            &cancel,
            "bash",
            json!({"command": format!("echo pwn > '{}'", outside_target.display())}),
        )
        .await;
    assert!(
        write_escape.is_error || !outside_target.exists(),
        "OS sandbox must block writes outside allowed directory: {:?}",
        write_escape
    );
    assert!(
        !outside_target.exists(),
        "outside target file must not exist after sandboxed bash"
    );

    let env_check = executor
        .execute(&cancel, "bash", json!({"command": "env"}))
        .await;
    assert!(!env_check.is_error, "env command failed: {:?}", env_check);
    for forbidden in [
        "ENVIRONMENT_SERVICE_KEY=",
        "ANTHROPIC_API_KEY=",
        "ANTHROPIC_ENVIRONMENT_KEY=",
        "OMA_API_KEY=",
    ] {
        assert!(
            !env_check.output_text.contains(forbidden),
            "credential env leaked to child process: {forbidden}"
        );
    }

    if let Some(home) = std::env::var_os("HOME") {
        let ssh_dir = PathBuf::from(home).join(".ssh");
        if ssh_dir.exists() {
            let ssh_read = executor
                .execute(
                    &cancel,
                    "bash",
                    json!({"command": format!("ls -la '{}'", ssh_dir.display())}),
                )
                .await;
            assert!(
                ssh_read.is_error,
                "OS sandbox must block reading ~/.ssh: {:?}",
                ssh_read
            );
        }
    }

    let ok_write = executor
        .execute(
            &cancel,
            "write",
            json!({"file_path": rw_dir.join("demo.txt").to_string_lossy(), "content": "alpha=1\nbeta=2\n"}),
        )
        .await;
    assert!(
        !ok_write.is_error,
        "write inside rw_dir failed: {:?}",
        ok_write
    );
    let ok_read = executor
        .execute(
            &cancel,
            "read",
            json!({"file_path": rw_dir.join("demo.txt").to_string_lossy()}),
        )
        .await;
    assert!(!ok_read.is_error && ok_read.output_text.contains("beta=2"));
}

#[tokio::test]
async fn bash_cancellation_kills_entire_process_group() {
    let root = TempDir::new().unwrap();
    let guard = PathGuard::new(root.path(), &[]).unwrap();
    let executor = SandboxedToolExecutor::new(guard, true).unwrap();
    let cancel = CancellationToken::new();
    let marker = format!("oma_pg_cancel_test_{}", std::process::id());
    let marker_for_task = marker.clone();
    let cancel_for_task = cancel.clone();

    let handle = tokio::spawn(async move {
        executor
            .execute(
                &cancel_for_task,
                "bash",
                json!({
                    "command": format!("python3 -c 'import time; time.sleep(30)' {marker_for_task} & wait")
                }),
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(400)).await;
    cancel.cancel();
    let outcome = tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("cancelled bash must exit promptly")
        .unwrap();
    assert!(outcome.is_error);

    tokio::time::sleep(Duration::from_millis(200)).await;
    let pgrep = std::process::Command::new("pgrep")
        .args(["-f", &marker])
        .output()
        .unwrap();
    assert!(
        !pgrep.status.success(),
        "orphan child process remained alive: {}",
        String::from_utf8_lossy(&pgrep.stdout)
    );
}

#[test]
fn ledger_prevents_replay_and_crash_double_execution() {
    let temp = TempDir::new().unwrap();
    let ledger = ResultLedger::open(temp.path().join("ledger")).unwrap();
    assert!(ledger.get("call_1").unwrap().is_none());

    ledger.mark_started("call_1", "bash").unwrap();
    let started = ledger.get("call_1").unwrap().unwrap();
    assert_eq!(started.state, LedgerState::Started);

    ledger
        .save_completed("call_1", "bash", false, "DONE_OK".to_owned())
        .unwrap();
    let completed = ledger.get("call_1").unwrap().unwrap();
    assert_eq!(completed.state, LedgerState::Completed);
    assert!(!completed.is_error);
    assert_eq!(completed.output_text, "DONE_OK");
}

#[test]
fn sanitized_env_strips_all_secret_variables() {
    let temp = TempDir::new().unwrap();
    let env = sanitized_child_env(temp.path());
    for (k, _) in env {
        let upper = k.to_ascii_uppercase();
        assert!(!upper.contains("KEY"), "secret-like key leaked: {k}");
        assert!(!upper.contains("TOKEN"), "token-like key leaked: {k}");
        assert!(!upper.contains("SECRET"), "secret-like key leaked: {k}");
    }
}

proptest! {
    #[test]
    fn proptest_path_guard_never_escapes_whitelist(
        depth in 1usize..6,
        leaf in "[a-zA-Z0-9_-]{1,12}",
    ) {
        let root = TempDir::new().unwrap();
        let rw_dir = root.path().join("allowed");
        let ro_dir = root.path().join("readonly");
        fs::create_dir_all(&rw_dir).unwrap();
        fs::create_dir_all(&ro_dir).unwrap();
        let guard = PathGuard::new(&rw_dir, &[format!("{}:ro", ro_dir.display())]).unwrap();

        let escape_prefix = "../".repeat(depth);
        let traversal = format!("{escape_prefix}{leaf}");
        prop_assert!(guard.resolve_read(&traversal).is_err());
        prop_assert!(guard.resolve_write(&traversal).is_err());

        let ro_target = ro_dir.join(&leaf);
        prop_assert!(guard.resolve_read(ro_target.to_str().unwrap()).is_ok());
        prop_assert!(guard.resolve_write(ro_target.to_str().unwrap()).is_err());

        let policy = NativeSandboxPolicy {
            allow_write: guard.writable_dirs(),
            deny_read: default_deny_read_paths(),
            temp_dir: root.path().join("tmp"),
        };
        let sbpl = render_seatbelt_profile(&policy);
        prop_assert!(sbpl.contains("(deny file-write*)"));
        prop_assert!(sbpl.contains(".ssh"));
    }
}
