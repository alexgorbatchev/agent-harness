#![cfg(unix)]

use agent_harness::{
    ConfigMode, ErrorCode, Harness, HarnessError, InputFormat, NoopObserver, Observer, OutputKind,
    ParsedEvent, RunRequest, SchemaInput, SessionMode, Thinking, ThinkingOffSupport, redact_event,
    run,
};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::TempDir;

const CODEX: &str = r#"{"type":"thread.started","thread_id":"codex-session"}
{"type":"item.completed","item":{"id":"tool","type":"command_execution","exit_code":0,"aggregated_output":"ok"}}
{"type":"item.completed","item":{"type":"agent_message","text":"answer\n"}}
{"type":"turn.completed","usage":{"input_tokens":5,"output_tokens":2,"cached_input_tokens":1}}
"#;

const CLAUDE: &str = r#"{"type":"system","subtype":"init","model":"claude-opus-5-6","session_id":"claude-session"}
{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"partial"}}}
{"type":"result","subtype":"success","result":"answer\n","total_cost_usd":0.125,"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":2}}
"#;

const AGY: &str = r#"{"event":"init","conversation_id":"agy-session","init":{"cwd":"/repo","model":"gemini-4-neon"}}
{"event":"step_update","step_update":{"conversation_id":"agy-session","step_index":0,"state":"DONE","step_type":"user_input"}}
{"event":"step_update","step_update":{"conversation_id":"agy-session","step_index":1,"state":"ACTIVE","step_type":"agent_response","text_delta":"answer"}}
{"event":"result","result":{"conversation_id":"agy-session","status":"SUCCESS","response":"answer\n","usage":{"input_tokens":5,"output_tokens":2,"thinking_tokens":1,"cache_read_tokens":0,"total_tokens":7}}}
"#;

struct Fixture {
    dir: TempDir,
    executable: PathBuf,
}

impl Fixture {
    fn script(body: &str) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("agent-harness-test-")
            .tempdir()
            .unwrap();
        let executable = dir.path().join("harness-fixture");
        fs::write(
            &executable,
            format!("#!/bin/sh\nset -eu\nif [ \"${{FIXTURE_WARMUP:-}}\" = \"1\" ]; then exit 0; fi\n{body}\n"),
        )
        .unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        Self { dir, executable }
    }

    fn warm(&self) {
        let status = std::process::Command::new(&self.executable)
            .env("FIXTURE_WARMUP", "1")
            .status()
            .unwrap();
        assert!(status.success());
    }

    fn native(records: &str, ending: &str) -> Self {
        let fixture = Self::script(&format!(
            "printf '%s\\n' \"$@\" > \"{dir}/args\"\n\
             printf '%s\\n' \"$PWD\" > \"{dir}/cwd\"\n\
             printf '%s\\n' \"${{CODEX_HOME:-}}\" \"${{CLAUDE_CONFIG_DIR:-}}\" \"$HOME\" > \"{dir}/homes\"\n\
             cat > \"{dir}/prompt\"\n\
             for flag in \"$@\"; do\n\
                 case \"${{previous:-}}\" in\n\
                     --settings) cp \"$flag\" \"{dir}/staged-settings\"; printf '%s' \"$flag\" > \"{dir}/staged-path\" ;;\n\
                     --json-schema|--output-schema) if test -f \"$flag\"; then cp \"$flag\" \"{dir}/staged-schema\"; fi ;;\n\
                 esac\n\
                 previous=$flag\n\
             done\n\
             printf '%s\\n' 'private native stderr' >&2\n\
             cat \"{dir}/records\"\n\
             {ending}",
            dir = "__DIR__",
        ));
        let script_text = fs::read_to_string(&fixture.executable)
            .unwrap()
            .replace("__DIR__", fixture.dir.path().to_str().unwrap());
        fs::write(&fixture.executable, script_text).unwrap();
        fs::write(fixture.dir.path().join("records"), records).unwrap();
        fixture
    }

    fn request(&self, harness: Harness, prompt: &str) -> RunRequest {
        let mut req = RunRequest::new(harness, prompt);
        req.executable = Some(self.executable.clone());
        req.work_dir = Some(self.dir.path().to_path_buf());
        req.timeout = Duration::from_secs(5);
        req
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.dir.path().join(name)).unwrap()
    }
}

#[derive(Default)]
struct RecordingObserver {
    started: Vec<Harness>,
    native_records: Vec<Value>,
    events: Vec<ParsedEvent>,
    capture_native: bool,
    fail_on_event: bool,
}

impl Observer for RecordingObserver {
    fn on_started(&mut self, harness: Harness) -> Result<(), HarnessError> {
        self.started.push(harness);
        Ok(())
    }

    fn wants_native_records(&self) -> bool {
        self.capture_native
    }

    fn on_native_record(&mut self, record: &Value) -> Result<(), HarnessError> {
        self.native_records.push(record.clone());
        Ok(())
    }

    fn on_event(&mut self, event: ParsedEvent) -> Result<(), HarnessError> {
        if self.fail_on_event {
            return Err(HarnessError::output_failed("observer write failed"));
        }
        self.events.push(event);
        Ok(())
    }
}

#[test]
fn harness_parsing_display_and_capabilities() {
    assert_eq!(Harness::parse("claude").unwrap(), Harness::Claude);
    assert_eq!(Harness::parse("codex").unwrap(), Harness::Codex);
    assert_eq!(Harness::parse("agy").unwrap(), Harness::Agy);
    assert_eq!(Harness::parse("antigravity").unwrap(), Harness::Agy);
    assert_eq!(
        Harness::parse("unknown").unwrap_err().code,
        ErrorCode::InvalidRequest
    );

    assert_eq!(Harness::Claude.to_string(), "claude");
    assert_eq!(Harness::Codex.to_string(), "codex");
    assert_eq!(Harness::Agy.to_string(), "agy");

    let claude = Harness::Claude.capabilities();
    assert!(
        claude.resume
            && claude.max_budget_usd
            && claude.cost_usd
            && claude.output_schema
            && claude.clean_mode
    );
    assert_eq!(claude.thinking_off, ThinkingOffSupport::ExplicitModelOnly);

    let codex = Harness::Codex.capabilities();
    assert!(codex.resume && !codex.max_budget_usd && !codex.cost_usd);
    assert_eq!(codex.thinking_off, ThinkingOffSupport::Supported);

    let agy = Harness::Agy.capabilities();
    assert!(agy.resume && !agy.max_budget_usd && !agy.cost_usd);
    assert_eq!(agy.thinking_off, ThinkingOffSupport::Unsupported);

    let err = HarnessError::invalid_input("bad");
    assert_eq!(err.to_string(), "invalid_input: bad");
    assert_eq!(ErrorCode::BudgetExhausted.as_str(), "budget_exhausted");
    assert_eq!(ErrorCode::ModelFailed.as_str(), "model_failed");
    assert_eq!(ErrorCode::OutputFailed.as_str(), "output_failed");
    assert_eq!(ErrorCode::Cancelled.as_str(), "cancelled");
}

#[test]
fn runs_fresh_and_session_modes_across_all_harnesses() {
    for (harness, records, expected_session, expected_cost) in [
        (Harness::Claude, CLAUDE, "claude-session", Some(0.125)),
        (Harness::Codex, CODEX, "codex-session", None),
        (Harness::Agy, AGY, "agy-session", None),
    ] {
        let fixture = Fixture::native(records, "exit 0");
        let req = fixture.request(harness, "hello");
        let mut observer = RecordingObserver {
            capture_native: true,
            ..Default::default()
        };
        let outcome = run(&req, &mut observer).unwrap();
        assert_eq!(outcome.harness, harness);
        assert_eq!(outcome.output_kind, OutputKind::Text);
        assert_eq!(outcome.output, json!("answer\n"));
        assert_eq!(outcome.session_id.as_deref(), Some(expected_session));
        assert_eq!(outcome.session_cost_usd, expected_cost);
        assert_eq!(observer.started, vec![harness]);
        assert!(!observer.native_records.is_empty());
        assert!(!observer.events.is_empty());

        let fresh_args = fixture.read("args");
        match harness {
            Harness::Claude => assert!(fresh_args.contains("--no-session-persistence")),
            Harness::Codex => assert!(fresh_args.contains("--ephemeral")),
            Harness::Agy => assert!(!fresh_args.contains("--resume")),
        }

        // Start a persistent session (no resume_id)
        let mut start = fixture.request(harness, "start");
        start.session = SessionMode::Session { resume_id: None };
        let started = run(&start, &mut NoopObserver).unwrap();
        assert_eq!(started.session_id.as_deref(), Some(expected_session));
        let start_args = fixture.read("args");
        match harness {
            Harness::Claude => {
                assert!(!start_args.contains("--no-session-persistence"));
                assert!(!start_args.contains("--resume"));
            }
            Harness::Codex => {
                assert!(!start_args.contains("--ephemeral"));
                assert!(!start_args.contains("resume\n"));
            }
            Harness::Agy => assert!(!start_args.contains("--resume")),
        }

        // Resume an existing session
        let mut resume = fixture.request(harness, "continue");
        resume.session = SessionMode::Session {
            resume_id: Some(expected_session.into()),
        };
        let resumed = run(&resume, &mut NoopObserver).unwrap();
        assert_eq!(resumed.output, json!("answer\n"));
        let resume_args = fixture.read("args");
        match harness {
            Harness::Claude => {
                assert!(!resume_args.contains("--no-session-persistence"));
                assert!(resume_args.contains(&format!("--resume\n{expected_session}")));
            }
            Harness::Codex => {
                assert!(resume_args.starts_with("exec\nresume\n--json\n--skip-git-repo-check"));
                assert!(!resume_args.contains("--ephemeral"));
                assert!(resume_args.ends_with(&format!("{expected_session}\n-\n")));
            }
            Harness::Agy => {
                assert!(resume_args.contains(&format!("--resume\n{expected_session}")));
            }
        }
    }
}

#[test]
fn budget_cap_supported_on_claude_and_rejected_elsewhere() {
    let fixture = Fixture::native(CLAUDE, "exit 0");
    let mut req = fixture.request(Harness::Claude, "p");
    req.max_budget_usd = Some(0.00005);
    run(&req, &mut NoopObserver).unwrap();
    let args = fixture.read("args");
    assert!(args.contains("--max-budget-usd\n0.00005"), "{args}");

    let mut normal = fixture.request(Harness::Claude, "p");
    normal.max_budget_usd = Some(12.5);
    run(&normal, &mut NoopObserver).unwrap();
    assert!(fixture.read("args").contains("--max-budget-usd\n12.5"));

    for bad in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        let mut req = fixture.request(Harness::Claude, "p");
        req.max_budget_usd = Some(bad);
        assert_eq!(
            run(&req, &mut NoopObserver).unwrap_err().code,
            ErrorCode::InvalidRequest
        );
    }

    for harness in [Harness::Codex, Harness::Agy] {
        let mut req = fixture.request(harness, "p");
        req.max_budget_usd = Some(1.0);
        assert_eq!(
            run(&req, &mut NoopObserver).unwrap_err().code,
            ErrorCode::UnsupportedOption
        );
    }
}

#[test]
fn named_agent_supported_on_claude_and_antigravity() {
    for (harness, records) in [(Harness::Claude, CLAUDE), (Harness::Agy, AGY)] {
        let fixture = Fixture::native(records, "exit 0");
        let mut req = fixture.request(harness, "p");
        run(&req, &mut NoopObserver).unwrap();
        assert!(!fixture.read("args").contains("--agent"));

        req.agent = Some("trip-planner".into());
        run(&req, &mut NoopObserver).unwrap();
        assert!(fixture.read("args").contains("--agent\ntrip-planner\n"));

        for bad in ["", " ", "--dangerous"] {
            req.agent = Some(bad.into());
            assert_eq!(
                run(&req, &mut NoopObserver).unwrap_err().code,
                ErrorCode::InvalidRequest
            );
        }
    }

    let fixture = Fixture::native(CODEX, "exit 0");
    let mut req = fixture.request(Harness::Codex, "p");
    req.agent = Some("trip-planner".into());
    assert_eq!(
        run(&req, &mut NoopObserver).unwrap_err().code,
        ErrorCode::UnsupportedOption
    );
}

#[test]
fn clean_antigravity_run_starts_in_the_default_agent_mode() {
    let fixture = Fixture::native(AGY, "exit 0");
    let overlay = fixture.dir.path().join("overlay.json");
    fs::write(&overlay, r#"{"agentMode":"auto"}"#).unwrap();
    let mut req = fixture.request(Harness::Agy, "p");
    req.config_mode = ConfigMode::Clean;
    req.config_file = Some(overlay);
    run(&req, &mut NoopObserver).unwrap();

    let settings: serde_json::Value =
        serde_json::from_str(&fixture.read("staged-settings")).unwrap();
    assert_eq!(settings["agentMode"], "");
    assert_eq!(settings["disableSlashCommands"], true);
    assert!(!fixture.read("args").contains("--mode"));
}

#[test]
fn schema_validation_and_configuration_precedence() {
    let fixture = Fixture::native(&CODEX.replace("answer\\n", "9007199254740993"), "exit 0");
    let schema_file = fixture.dir.path().join("int schema.json");
    let root_schema = fixture.dir.path().join("root.json");
    fs::write(
        &schema_file,
        r#"{"type":"integer","minimum":9007199254740993}"#,
    )
    .unwrap();
    fs::write(&root_schema, r#"{"$ref":"int%20schema.json"}"#).unwrap();

    let mut req = fixture.request(Harness::Codex, "compute");
    req.input = Some("9007199254740993".into());
    req.input_format = InputFormat::Json;
    req.input_schema = Some(SchemaInput::from_file(
        fs::read_to_string(&root_schema).unwrap(),
        &root_schema,
    ));
    req.output_schema = Some(SchemaInput::inline(r#"{"type":"integer"}"#));
    let outcome = run(&req, &mut NoopObserver).unwrap();
    assert_eq!(outcome.output_kind, OutputKind::Json);
    assert_eq!(outcome.output.to_string(), "9007199254740993");

    // Text input + clean config mode + home dir across all 3 harnesses
    for (harness, records, overlay, home_idx) in [
        (
            Harness::Claude,
            CLAUDE,
            r#"{"alwaysThinkingEnabled":true}"#,
            1,
        ),
        (Harness::Codex, CODEX, "[features]\nplugins = true\n", 0),
        (Harness::Agy, AGY, r#"{"disableSlashCommands":false}"#, 2),
    ] {
        let fixture = Fixture::native(records, "exit 0");
        let work = fixture.dir.path().join("work");
        let home = fixture.dir.path().join("home");
        fs::create_dir(&work).unwrap();
        fs::create_dir(&home).unwrap();
        let cfg = fixture.dir.path().join("cfg");
        fs::write(&cfg, overlay).unwrap();

        let mut req = fixture.request(harness, "hello");
        req.input = Some("raw text".into());
        req.config_mode = ConfigMode::Clean;
        req.config_file = Some(cfg);
        req.home_dir = Some(home.clone());
        req.work_dir = Some(work.clone());
        match harness {
            Harness::Claude => {
                req.model = Some("claude-sonnet-4-5-20250929".into());
                req.effort = Some("high".into());
                req.thinking = Thinking::Off;
            }
            Harness::Codex => {
                req.model = Some("gpt-5".into());
                req.effort = Some("none".into());
                req.thinking = Thinking::Off;
            }
            Harness::Agy => {
                req.model = Some("gemini".into());
                req.thinking = Thinking::On;
            }
        }
        run(&req, &mut NoopObserver).unwrap();
        assert_eq!(
            Path::new(fixture.read("cwd").trim()),
            work.canonicalize().unwrap()
        );
        assert_eq!(
            Path::new(fixture.read("homes").lines().nth(home_idx).unwrap()),
            home
        );
        if harness != Harness::Codex {
            assert!(!Path::new(&fixture.read("staged-path")).exists());
        }
    }
}

#[test]
fn rejects_invalid_requests_configs_and_schemas() {
    let fixture = Fixture::native(CODEX, "exit 0");
    let mut bad = fixture.request(Harness::Codex, "   ");
    assert_eq!(
        run(&bad, &mut NoopObserver).unwrap_err().code,
        ErrorCode::InvalidRequest
    );

    bad = fixture.request(Harness::Codex, "p");
    bad.input_schema = Some(SchemaInput::inline("{}"));
    assert_eq!(
        run(&bad, &mut NoopObserver).unwrap_err().code,
        ErrorCode::InvalidRequest
    );

    bad = fixture.request(Harness::Codex, "p");
    bad.timeout = Duration::ZERO;
    assert_eq!(
        run(&bad, &mut NoopObserver).unwrap_err().code,
        ErrorCode::InvalidRequest
    );

    for bad_id in ["", "  ", "-flag"] {
        let mut req = fixture.request(Harness::Codex, "p");
        req.session = SessionMode::Session {
            resume_id: Some(bad_id.into()),
        };
        assert_eq!(
            run(&req, &mut NoopObserver).unwrap_err().code,
            ErrorCode::InvalidRequest
        );
    }

    bad = fixture.request(Harness::Codex, "p");
    bad.input = Some("not json".into());
    bad.input_format = InputFormat::Json;
    assert_eq!(
        run(&bad, &mut NoopObserver).unwrap_err().code,
        ErrorCode::InputInvalid
    );

    bad = fixture.request(Harness::Codex, "p");
    bad.input = Some("hello".into());
    bad.input_schema = Some(SchemaInput::inline("false"));
    assert_eq!(
        run(&bad, &mut NoopObserver).unwrap_err().code,
        ErrorCode::InputInvalid
    );

    bad = fixture.request(Harness::Codex, "p");
    bad.output_schema = Some(SchemaInput::inline(
        r#"{"$ref":"https://example.invalid/schema.json"}"#,
    ));
    assert_eq!(
        run(&bad, &mut NoopObserver).unwrap_err().code,
        ErrorCode::InvalidSchema
    );

    bad = fixture.request(Harness::Codex, "p");
    bad.work_dir = Some(fixture.dir.path().join("missing"));
    assert_eq!(
        run(&bad, &mut NoopObserver).unwrap_err().code,
        ErrorCode::InvalidRequest
    );

    bad = fixture.request(Harness::Codex, "p");
    bad.home_dir = Some(fixture.dir.path().join("missing"));
    assert_eq!(
        run(&bad, &mut NoopObserver).unwrap_err().code,
        ErrorCode::ConfigurationFailed
    );

    bad = fixture.request(Harness::Codex, "p");
    bad.executable = Some(fixture.dir.path().join("missing-bin"));
    assert_eq!(
        run(&bad, &mut NoopObserver).unwrap_err().code,
        ErrorCode::HarnessUnavailable
    );

    // Unsupported options & conflicting thinking/effort
    let mut claude_off = fixture.request(Harness::Claude, "p");
    claude_off.thinking = Thinking::Off;
    assert_eq!(
        run(&claude_off, &mut NoopObserver).unwrap_err().code,
        ErrorCode::UnsupportedOption
    );

    let mut claude_effort = fixture.request(Harness::Claude, "p");
    claude_effort.effort = Some("none".into());
    assert_eq!(
        run(&claude_effort, &mut NoopObserver).unwrap_err().code,
        ErrorCode::UnsupportedOption
    );

    let mut codex_effort = fixture.request(Harness::Codex, "p");
    codex_effort.effort = Some("max".into());
    assert_eq!(
        run(&codex_effort, &mut NoopObserver).unwrap_err().code,
        ErrorCode::UnsupportedOption
    );

    let mut codex_conflict = fixture.request(Harness::Codex, "p");
    codex_conflict.thinking = Thinking::On;
    codex_conflict.effort = Some("none".into());
    assert_eq!(
        run(&codex_conflict, &mut NoopObserver).unwrap_err().code,
        ErrorCode::InvalidRequest
    );

    let mut codex_conflict2 = fixture.request(Harness::Codex, "p");
    codex_conflict2.thinking = Thinking::Off;
    codex_conflict2.effort = Some("low".into());
    assert_eq!(
        run(&codex_conflict2, &mut NoopObserver).unwrap_err().code,
        ErrorCode::InvalidRequest
    );

    let mut agy_off = fixture.request(Harness::Agy, "p");
    agy_off.thinking = Thinking::Off;
    assert_eq!(
        run(&agy_off, &mut NoopObserver).unwrap_err().code,
        ErrorCode::UnsupportedOption
    );

    let mut agy_effort = fixture.request(Harness::Agy, "p");
    agy_effort.effort = Some("minimal".into());
    assert_eq!(
        run(&agy_effort, &mut NoopObserver).unwrap_err().code,
        ErrorCode::UnsupportedOption
    );

    // Invalid native settings files
    let cfg = fixture.dir.path().join("bad-cfg");
    for (harness, content, expected) in [
        (
            Harness::Claude,
            r#"{"unknownRoot":true}"#,
            ErrorCode::ConfigurationFailed,
        ),
        (
            Harness::Agy,
            r#"{"unknownRoot":true}"#,
            ErrorCode::ConfigurationFailed,
        ),
        (Harness::Codex, "=", ErrorCode::ConfigurationFailed),
        (
            Harness::Codex,
            r#""bad.root" = 1"#,
            ErrorCode::UnsupportedOption,
        ),
    ] {
        fs::write(&cfg, content).unwrap();
        let mut req = fixture.request(harness, "p");
        req.config_file = Some(cfg.clone());
        assert_eq!(run(&req, &mut NoopObserver).unwrap_err().code, expected);
    }
}

#[test]
fn typed_failures_preserve_session_cost_and_usage() {
    // Claude budget exhausted (even with non-zero exit!)
    let budget_records = concat!(
        r#"{"type":"system","subtype":"init","model":"claude-opus-5-6","session_id":"sess-budget"}"#,
        "\n",
        r#"{"type":"result","subtype":"error_max_budget_usd","is_error":true,"total_cost_usd":2.75,"usage":{"input_tokens":100,"output_tokens":50},"errors":["budget hit"]}"#,
        "\n"
    );
    let fixture = Fixture::native(budget_records, "exit 1");
    let err = run(&fixture.request(Harness::Claude, "p"), &mut NoopObserver).unwrap_err();
    assert_eq!(err.code, ErrorCode::BudgetExhausted);
    assert_eq!(err.session_id(), Some("sess-budget"));
    assert_eq!(err.model(), Some("claude-opus-5-6"));
    assert_eq!(err.session_cost_usd(), Some(2.75));
    assert_eq!(err.usage().unwrap().total, 150);
    let err_json = serde_json::to_value(&err).unwrap();
    assert_eq!(err_json["code"], "budget_exhausted");
    assert_eq!(err_json["session_id"], "sess-budget");
    assert_eq!(err_json["session_cost_usd"], 2.75);

    // Claude login/model failure (is_error: true with subtype: success and terminal_reason: api_error)
    let api_records = concat!(
        r#"{"type":"system","subtype":"init","model":"claude-opus-5-6","session_id":"sess-auth"}"#,
        "\n",
        r#"{"type":"result","subtype":"success","is_error":true,"result":"Invalid token secret","total_cost_usd":0.0,"terminal_reason":"api_error"}"#,
        "\n"
    );
    let fixture = Fixture::native(api_records, "exit 1");
    let mut api_observer = RecordingObserver::default();
    let err = run(&fixture.request(Harness::Claude, "p"), &mut api_observer).unwrap_err();
    assert_eq!(err.code, ErrorCode::ModelFailed);
    assert_eq!(err.session_id(), Some("sess-auth"));
    assert_eq!(err.session_cost_usd(), Some(0.0));
    assert!(!err.message.contains("secret"));
    for event in &mut api_observer.events {
        redact_event(event);
        let serialized = serde_json::to_string(event).unwrap();
        assert!(!serialized.contains("secret"), "{serialized}");
    }

    // Codex rate_limit_error -> model_failed with surviving session_id
    let codex_rate = concat!(
        r#"{"type":"thread.started","thread_id":"codex-rl"}"#,
        "\n",
        r#"{"type":"error","message":"secret error"}"#,
        "\n",
        r#"{"type":"turn.failed","error":{"code":"rate_limit_error","message":"secret limit"}}"#,
        "\n"
    );
    let fixture = Fixture::native(codex_rate, "exit 1");
    let mut observer = RecordingObserver::default();
    let err = run(&fixture.request(Harness::Codex, "p"), &mut observer).unwrap_err();
    assert_eq!(err.code, ErrorCode::ModelFailed);
    assert_eq!(err.session_id(), Some("codex-rl"));
    // Verify redact_event strips native error text
    for event in &mut observer.events {
        redact_event(event);
        let serialized = serde_json::to_string(event).unwrap();
        assert!(!serialized.contains("secret"), "{serialized}");
    }

    // Agy AUTH_ERROR -> model_failed
    let agy_auth = concat!(
        r#"{"event":"init","conversation_id":"agy-auth","init":{"model":"gemini"}}"#,
        "\n",
        r#"{"event":"result","result":{"status":"AUTH_ERROR","error":"expired"}}"#,
        "\n"
    );
    let fixture = Fixture::native(agy_auth, "exit 1");
    let err = run(&fixture.request(Harness::Agy, "p"), &mut NoopObserver).unwrap_err();
    assert_eq!(err.code, ErrorCode::ModelFailed);
    assert_eq!(err.session_id(), Some("agy-auth"));

    // Output schema mismatch preserves session_id and cost!
    let fixture = Fixture::native(CLAUDE, "exit 0");
    let mut req = fixture.request(Harness::Claude, "p");
    req.output_schema = Some(SchemaInput::inline(r#"{"type":"integer"}"#));
    let err = run(&req, &mut NoopObserver).unwrap_err();
    assert_eq!(err.code, ErrorCode::OutputInvalid);
    assert_eq!(err.session_id(), Some("claude-session"));
    assert_eq!(err.session_cost_usd(), Some(0.125));

    // Observer write error propagates as output_failed
    let mut failing = RecordingObserver {
        fail_on_event: true,
        ..Default::default()
    };
    let err = run(&fixture.request(Harness::Claude, "p"), &mut failing).unwrap_err();
    assert_eq!(err.code, ErrorCode::OutputFailed);
}

#[test]
fn timeout_interrupts_gracefully_to_capture_cost_and_kills_unresponsive_processes() {
    // 1. Harness traps SIGINT, emits a final result with cost, and exits cleanly.
    let graceful = Fixture::script(
        "trap 'printf \"%s\\n\" \"{\\\"type\\\":\\\"result\\\",\\\"subtype\\\":\\\"error_during_execution\\\",\\\"is_error\\\":true,\\\"total_cost_usd\\\":0.42,\\\"usage\\\":{\\\"input_tokens\\\":9,\\\"output_tokens\\\":3}}\"; exit 0' INT\n\
         IFS= read -r _ || true\n\
         printf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"model\":\"claude-opus-5-6\",\"session_id\":\"sess-grace\"}'\n\
         while true; do sleep 0.05; done",
    );
    graceful.warm();
    let mut req = graceful.request(Harness::Claude, "p");
    req.timeout = Duration::from_millis(250);
    req.interrupt_grace = Duration::from_secs(2);
    let err = run(&req, &mut NoopObserver).unwrap_err();
    assert_eq!(err.code, ErrorCode::TimedOut);
    assert_eq!(err.session_id(), Some("sess-grace"));
    assert_eq!(err.session_cost_usd(), Some(0.42));
    assert_eq!(err.usage().unwrap().total, 12);

    // 2. Harness ignores SIGINT -> killed after interrupt_grace, still preserves session_id!
    let stubborn = Fixture::script(
        "trap '' INT\n\
         IFS= read -r _ || true\n\
         printf '%s\\n' '{\"type\":\"thread.started\",\"thread_id\":\"sess-stubborn\"}'\n\
         exec sleep 30",
    );
    stubborn.warm();
    let mut req = stubborn.request(Harness::Codex, "p");
    req.timeout = Duration::from_millis(250);
    req.interrupt_grace = Duration::from_millis(150);
    let err = run(&req, &mut NoopObserver).unwrap_err();
    assert_eq!(err.code, ErrorCode::TimedOut);
    assert_eq!(err.session_id(), Some("sess-stubborn"));
}

#[test]
fn covers_edge_failure_modes_output_validation_and_metadata_merging() {
    // Non-zero exit after valid result -> harness_failed with surviving session_id
    let fixture = Fixture::native(CODEX, "exit 2");
    let err = run(&fixture.request(Harness::Codex, "p"), &mut NoopObserver).unwrap_err();
    assert_eq!(err.code, ErrorCode::HarnessFailed);
    assert_eq!(err.session_id(), Some("codex-session"));

    // Exit 0 with no terminal result -> harness_failed
    let fixture = Fixture::native(
        r#"{"type":"thread.started","thread_id":"partial"}"#,
        "exit 0",
    );
    let err = run(&fixture.request(Harness::Codex, "p"), &mut NoopObserver).unwrap_err();
    assert_eq!(err.code, ErrorCode::HarnessFailed);
    assert_eq!(err.session_id(), Some("partial"));

    // Invalid live JSON -> harness_failed
    let fixture = Fixture::native("not-json\n", "exit 0");
    let err = run(&fixture.request(Harness::Codex, "p"), &mut NoopObserver).unwrap_err();
    assert_eq!(err.code, ErrorCode::HarnessFailed);

    // Oversized native record (> 32 MiB) -> harness_failed
    let oversized = "x".repeat((32 << 20) + 1);
    let fixture = Fixture::native(&oversized, "exit 0");
    let err = run(&fixture.request(Harness::Codex, "p"), &mut NoopObserver).unwrap_err();
    assert_eq!(err.code, ErrorCode::HarnessFailed);

    // Generic native errors stay harness_failed
    for (harness, records) in [
        (
            Harness::Claude,
            r#"{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["boom"]}"#,
        ),
        (
            Harness::Codex,
            r#"{"type":"turn.failed","error":{"message":"boom"}}"#,
        ),
        (
            Harness::Agy,
            r#"{"event":"result","result":{"status":"ERROR","error":"boom"}}"#,
        ),
    ] {
        let fixture = Fixture::native(records, "exit 0");
        assert_eq!(
            run(&fixture.request(harness, "p"), &mut NoopObserver)
                .unwrap_err()
                .code,
            ErrorCode::HarnessFailed
        );
    }

    // Codex session_budget_exceeded -> budget_exhausted
    let fixture = Fixture::native(
        r#"{"type":"turn.failed","error":{"code":"session_budget_exceeded","message":"cap"}}"#,
        "exit 1",
    );
    assert_eq!(
        run(&fixture.request(Harness::Codex, "p"), &mut NoopObserver)
            .unwrap_err()
            .code,
        ErrorCode::BudgetExhausted
    );

    // Missing text / missing structured output / non-JSON structured output -> output_invalid
    let empty_claude = Fixture::native(r#"{"type":"result","subtype":"success"}"#, "exit 0");
    assert_eq!(
        run(
            &empty_claude.request(Harness::Claude, "p"),
            &mut NoopObserver
        )
        .unwrap_err()
        .code,
        ErrorCode::OutputInvalid
    );
    let mut need_json = empty_claude.request(Harness::Claude, "p");
    need_json.output_schema = Some(SchemaInput::inline("true"));
    assert_eq!(
        run(&need_json, &mut NoopObserver).unwrap_err().code,
        ErrorCode::OutputInvalid
    );
    let text_codex = Fixture::native(CODEX, "exit 0");
    let mut bad_json_out = text_codex.request(Harness::Codex, "p");
    bad_json_out.output_schema = Some(SchemaInput::inline("true"));
    assert_eq!(
        run(&bad_json_out, &mut NoopObserver).unwrap_err().code,
        ErrorCode::OutputInvalid
    );

    // Explicit structured_output on Claude and Agy (plus staged output schema on Agy & Claude)
    let claude_struct = Fixture::native(
        r#"{"type":"result","subtype":"success","result":"text","structured_output":null}"#,
        "exit 0",
    );
    let mut req = claude_struct.request(Harness::Claude, "p");
    req.output_schema = Some(SchemaInput::inline(r#"{"type":"null"}"#));
    req.thinking = Thinking::On;
    let out = run(&req, &mut NoopObserver).unwrap();
    assert_eq!(out.output, Value::Null);
    assert_eq!(out.output_kind, OutputKind::Json);

    let agy_struct = Fixture::native(
        r#"{"event":"result","result":{"status":"SUCCESS","response":"text","structured_output":{"ok":true}}}"#,
        "exit 0",
    );
    let mut req = agy_struct.request(Harness::Agy, "p");
    req.output_schema = Some(SchemaInput::inline(
        r#"{"type":"object","required":["ok"]}"#,
    ));
    let out = run(&req, &mut NoopObserver).unwrap();
    assert_eq!(out.output, json!({"ok": true}));

    // Codex Thinking::On defaults effort to medium; missing config file & bad schema syntax
    let mut req = text_codex.request(Harness::Codex, "p");
    req.thinking = Thinking::On;
    run(&req, &mut NoopObserver).unwrap();
    assert!(
        text_codex
            .read("args")
            .contains("model_reasoning_effort=\"medium\"")
    );

    let mut bad_cfg = text_codex.request(Harness::Codex, "p");
    bad_cfg.config_file = Some(text_codex.dir.path().join("missing.toml"));
    assert_eq!(
        run(&bad_cfg, &mut NoopObserver).unwrap_err().code,
        ErrorCode::ConfigurationFailed
    );

    let mut bad_schema = text_codex.request(Harness::Codex, "p");
    bad_schema.output_schema = Some(SchemaInput::inline("true false"));
    assert_eq!(
        run(&bad_schema, &mut NoopObserver).unwrap_err().code,
        ErrorCode::InvalidSchema
    );

    // Bad executable shebang fails at spawn -> harness_unavailable
    let bad_bin = text_codex.dir.path().join("bad-exec");
    fs::write(&bad_bin, "#!/nonexistent/interpreter\n").unwrap();
    fs::set_permissions(&bad_bin, fs::Permissions::from_mode(0o700)).unwrap();
    let mut unavail = text_codex.request(Harness::Codex, "p");
    unavail.executable = Some(bad_bin);
    assert_eq!(
        run(&unavail, &mut NoopObserver).unwrap_err().code,
        ErrorCode::HarnessUnavailable
    );

    // Metadata merging preserves existing fields and fills missing ones
    let mut err = HarnessError::harness("failed");
    let first = agent_harness::LiveResult {
        session_id: "s1".into(),
        ..Default::default()
    };
    let second = agent_harness::LiveResult {
        session_id: "s2".into(),
        model: "m2".into(),
        cost_usd: Some(0.5),
        usage: Some(agent_harness::TokenUsage {
            input: 1,
            output: 2,
            total: 3,
            ..Default::default()
        }),
        ..Default::default()
    };
    err = err.with_live_metadata(&first).with_live_metadata(&second);
    assert_eq!(err.session_id(), Some("s1"));
    assert_eq!(err.model(), Some("m2"));
    assert_eq!(err.session_cost_usd(), Some(0.5));
    assert_eq!(err.usage().unwrap().total, 3);

    // Exercise default Observer methods and all ErrorCode string conversions
    let mut noop = NoopObserver;
    assert!(!noop.wants_native_records());
    noop.on_native_record(&json!({})).unwrap();
    for code in [
        ErrorCode::InvalidRequest,
        ErrorCode::InvalidInput,
        ErrorCode::InvalidSchema,
        ErrorCode::InputInvalid,
        ErrorCode::HarnessUnavailable,
        ErrorCode::UnsupportedOption,
        ErrorCode::ConfigurationFailed,
        ErrorCode::BudgetExhausted,
        ErrorCode::ModelFailed,
        ErrorCode::HarnessFailed,
        ErrorCode::OutputInvalid,
        ErrorCode::TimedOut,
        ErrorCode::Cancelled,
        ErrorCode::OutputFailed,
    ] {
        assert!(!code.as_str().is_empty());
    }

    // Valid JSON text that fails schema validation -> output_invalid
    let num_codex = Fixture::native(&CODEX.replace("answer\\n", "1"), "exit 0");
    let mut bad_type = num_codex.request(Harness::Codex, "p");
    bad_type.output_schema = Some(SchemaInput::inline(r#"{"type":"string"}"#));
    assert_eq!(
        run(&bad_type, &mut NoopObserver).unwrap_err().code,
        ErrorCode::OutputInvalid
    );
}

#[test]
fn programmatic_cancellation_stops_process_and_preserves_session_id() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
        .unwrap();

    // 1. Cancel during normal execution
    let running = Fixture::script(
        "IFS= read -r _ || true\n\
         printf '%s\\n' '{\"type\":\"thread.started\",\"thread_id\":\"sess-cancel\"}'\n\
         exec sleep 30",
    );
    running.warm();
    let req = running.request(Harness::Codex, "p");
    let err = runtime
        .block_on(async {
            agent_harness::run_async_with_cancel(
                &req,
                &mut NoopObserver,
                tokio::time::sleep(Duration::from_millis(120)),
            )
            .await
        })
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Cancelled);
    assert_eq!(err.session_id(), Some("sess-cancel"));

    // 2. Cancel during timeout grace window
    let stubborn = Fixture::script(
        "trap '' INT\n\
         IFS= read -r _ || true\n\
         printf '%s\\n' '{\"type\":\"thread.started\",\"thread_id\":\"sess-grace-cancel\"}'\n\
         exec sleep 30",
    );
    stubborn.warm();
    let mut req = stubborn.request(Harness::Codex, "p");
    req.timeout = Duration::from_millis(120);
    req.interrupt_grace = Duration::from_secs(5);
    let err = runtime
        .block_on(async {
            agent_harness::run_async_with_cancel(
                &req,
                &mut NoopObserver,
                tokio::time::sleep(Duration::from_millis(260)),
            )
            .await
        })
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Cancelled);
    assert_eq!(err.session_id(), Some("sess-grace-cancel"));
}
