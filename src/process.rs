use crate::{
    invocation::Invocation,
    types::{Harness, HarnessError, Observer},
};
use agent_parser::{LiveParser, LiveResult};
use process_wrap::tokio::CommandWrap;
#[cfg(windows)]
use process_wrap::tokio::JobObject;
#[cfg(unix)]
use process_wrap::tokio::ProcessGroup;
use serde_json::Value;
use std::{
    future::Future,
    io,
    process::{ExitStatus, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdout, Command},
};

const MAX_RECORD: usize = 32 << 20;

/// Execute a resolved harness invocation with an additional caller-provided cancellation future.
pub async fn execute_with_cancel(
    invocation: Invocation,
    harness: Harness,
    timeout: Duration,
    interrupt_grace: Duration,
    live: &mut LiveParser,
    observer: &mut dyn Observer,
    cancel: impl Future<Output = ()>,
) -> Result<ExitStatus, HarnessError> {
    let Ok(signal) = Cancellation::new() else {
        return Err(HarnessError::harness(
            "Cannot listen for request cancellation",
        ));
    };
    let Invocation {
        executable,
        args,
        work_dir,
        home,
        stdin,
    } = invocation;
    let mut command = Command::new(executable);
    command
        .args(args)
        .current_dir(work_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        // Native diagnostics may include secrets or prompt data.
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if let Some((key, path)) = home {
        command.env(key, path);
    }
    #[cfg(unix)]
    // Safety: `signal(SIGINT, SIG_DFL)` is async-signal-safe per POSIX and restores default
    // interrupt handling before `exec` even when our caller launched us in a background job.
    unsafe {
        command.pre_exec(|| {
            libc::signal(libc::SIGINT, libc::SIG_DFL);
            Ok(())
        });
    }
    let mut command = CommandWrap::from(command);
    #[cfg(unix)]
    command.wrap(ProcessGroup::leader());
    #[cfg(windows)]
    command.wrap(JobObject);
    let Ok(mut child) = command.spawn() else {
        return Err(HarnessError::unavailable(
            "Cannot start selected harness executable",
        ));
    };

    let Some(mut child_stdin) = child.stdin().take() else {
        return Err(HarnessError::harness("Cannot open harness input"));
    };
    let Some(stdout) = child.stdout().take() else {
        return Err(HarnessError::harness("Cannot open harness output"));
    };
    observer.on_started(harness)?;

    let mut stdin_task = tokio::spawn(async move {
        let result = match child_stdin.write_all(stdin.as_bytes()).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Ok(()),
            Err(_) => Err(HarnessError::harness("Cannot write harness input")),
        };
        let _ = child_stdin.shutdown().await;
        drop(child_stdin);
        result
    });
    let mut reader = BufReader::with_capacity(64 << 10, stdout);
    let mut line = Vec::new();
    let mut stdout_eof = false;
    let mut exit_status: Option<ExitStatus> = None;
    let mut tree_signalled = false;

    let deadline = tokio::time::sleep(timeout);
    tokio::pin!(deadline);
    let cancelled = async {
        tokio::select! {
            () = signal.wait() => (),
            () = cancel => (),
        }
    };
    tokio::pin!(cancelled);

    let outcome: Result<ExitStatus, HarnessError> = loop {
        if stdout_eof && let Some(status) = exit_status {
            let stdin_result = match (&mut stdin_task).await {
                Ok(result) => result,
                Err(_) => Err(HarnessError::harness("Cannot write harness input")),
            };
            break stdin_result.map(|()| status);
        }
        tokio::select! {
            biased;
            () = &mut cancelled => {
                stdin_task.abort();
                break Err(HarnessError::cancelled("Harness request was cancelled"));
            }
            () = &mut deadline => {
                stdin_task.abort();
                if exit_status.is_none() {
                    send_interrupt(child.inner().id());
                }
                if !interrupt_grace.is_zero() && !(stdout_eof && exit_status.is_some()) {
                    let grace = tokio::time::sleep(interrupt_grace);
                    tokio::pin!(grace);
                    while !(stdout_eof && exit_status.is_some()) {
                        tokio::select! {
                            biased;
                            () = &mut cancelled => {
                                if !tree_signalled {
                                    let _ = child.start_kill();
                                }
                                let _ = child.wait().await;
                                return Err(
                                    HarnessError::cancelled("Harness request was cancelled")
                                        .with_live_metadata(live.snapshot()),
                                );
                            }
                            () = &mut grace => break,
                            step = read_next_line(&mut reader, &mut line, live, observer), if !stdout_eof => {
                                match step {
                                    Ok(ReadStep::Line) => (),
                                    Ok(ReadStep::Eof) => stdout_eof = true,
                                    Err(_) => stdout_eof = true,
                                }
                            }
                            status = child.inner_mut().wait(), if exit_status.is_none() => {
                                if let Ok(status) = status {
                                    exit_status = Some(status);
                                }
                                tree_signalled = child.start_kill().is_ok();
                            }
                        }
                    }
                }
                break Err(HarnessError::timed_out("Harness request exceeded its timeout"));
            }
            step = read_next_line(&mut reader, &mut line, live, observer), if !stdout_eof => {
                match step {
                    Ok(ReadStep::Line) => (),
                    Ok(ReadStep::Eof) => stdout_eof = true,
                    Err(error) => {
                        stdin_task.abort();
                        break Err(error);
                    }
                }
            }
            status = child.inner_mut().wait(), if exit_status.is_none() => {
                match status {
                    Ok(status) => {
                        exit_status = Some(status);
                        // Kill the owned tree as soon as the parent exits so descendants
                        // cannot keep stdout open while we drain buffered bytes.
                        tree_signalled = child.start_kill().is_ok();
                    }
                    Err(_) => {
                        stdin_task.abort();
                        break Err(HarnessError::harness("Cannot wait for selected harness"));
                    }
                }
            }
        }
    };

    if !tree_signalled {
        let _ = child.start_kill();
    }
    let _ = child.wait().await;
    outcome.map_err(|error| error.with_live_metadata(live.snapshot()))
}

/// Classify a native error `LiveResult` into a typed `HarnessError` carrying surviving metadata.
pub fn classify_native_error(harness: Harness, native: &LiveResult) -> HarnessError {
    let subtype = native.native_subtype.as_str();
    let terminal = native.terminal_reason.as_str();
    let error = if matches!(subtype, "error_max_budget_usd" | "session_budget_exceeded") {
        HarnessError::budget_exhausted("Harness reached its spending budget")
    } else if is_model_failure(harness, subtype, terminal) {
        HarnessError::model_failed("Harness model or authentication request failed")
    } else {
        HarnessError::harness("Harness did not return a successful final result")
    };
    error.with_live_metadata(native)
}

fn is_model_failure(harness: Harness, subtype: &str, terminal: &str) -> bool {
    if terminal == "api_error" {
        return true;
    }
    match harness {
        Harness::Claude => subtype == "success",
        Harness::Codex => matches!(
            subtype,
            "api_error"
                | "auth_error"
                | "authentication_error"
                | "rate_limit_error"
                | "model_error"
                | "invalid_api_key"
                | "insufficient_quota"
        ),
        Harness::Agy => matches!(
            subtype,
            "AUTH_ERROR" | "MODEL_ERROR" | "API_ERROR" | "RATE_LIMITED" | "QUOTA_EXCEEDED"
        ),
    }
}

enum ReadStep {
    Line,
    Eof,
}

async fn read_next_line(
    reader: &mut BufReader<ChildStdout>,
    line: &mut Vec<u8>,
    live: &mut LiveParser,
    observer: &mut dyn Observer,
) -> Result<ReadStep, HarnessError> {
    loop {
        let chunk = reader.fill_buf().await.map_err(|_| record_error())?;
        let end = chunk.iter().position(|&byte| byte == b'\n');
        let take = end.unwrap_or(chunk.len());
        if line.len() + take > MAX_RECORD {
            return Err(record_error());
        }
        if end.is_none() && chunk.is_empty() && line.is_empty() {
            return Ok(ReadStep::Eof);
        }
        let eof = chunk.is_empty();
        line.extend_from_slice(&chunk[..take]);
        reader.consume(take + usize::from(end.is_some()));
        if end.is_none() && !eof {
            continue;
        }
        if !line.iter().all(u8::is_ascii_whitespace) {
            let events = live
                .parse_line(line)
                .map_err(|_| HarnessError::harness("Harness emitted invalid live JSON"))?;
            if observer.wants_native_records() {
                let raw: Value = serde_json::from_slice(line)
                    .map_err(|_| HarnessError::harness("Harness emitted invalid live JSON"))?;
                observer.on_native_record(&raw)?;
            }
            for event in events {
                observer.on_event(event)?;
            }
        }
        line.clear();
        return Ok(ReadStep::Line);
    }
}

const fn record_error() -> HarnessError {
    HarnessError::harness("Cannot read harness output or native record exceeds 32 MiB")
}

#[cfg(unix)]
fn send_interrupt(pid: Option<u32>) {
    let Some(pid) = pid.and_then(|value| i32::try_from(value).ok()) else {
        return;
    };
    if pid > 0 {
        // Safety: positive PID targets the spawned harness process so it can trap SIGINT
        // and emit a final cost/usage record before the grace deadline kills its group.
        unsafe {
            libc::kill(pid, libc::SIGINT);
        }
    }
}

#[cfg(not(unix))]
fn send_interrupt(_pid: Option<u32>) {}

struct Cancellation {
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
    #[cfg(windows)]
    interrupt: tokio::signal::windows::CtrlC,
}

impl Cancellation {
    fn new() -> io::Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            Ok(Self {
                interrupt: signal(SignalKind::interrupt())?,
                terminate: signal(SignalKind::terminate())?,
            })
        }
        #[cfg(windows)]
        Ok(Self {
            interrupt: tokio::signal::windows::ctrl_c()?,
        })
    }

    async fn wait(mut self) {
        #[cfg(unix)]
        tokio::select! {
            _ = self.interrupt.recv() => (),
            _ = self.terminate.recv() => (),
        }
        #[cfg(windows)]
        self.interrupt.recv().await;
    }
}
