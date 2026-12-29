use crate::{
    schema::PreparedPrompt,
    types::{ConfigMode, Harness, HarnessError, RunRequest, SessionMode, Thinking},
};
use serde_json::{Map, Value, json};
use std::{
    ffi::OsString,
    fs,
    io::{self, Write},
    path::{Path, PathBuf, absolute},
    sync::OnceLock,
};

const CLAUDE_SCHEMA: &str = include_str!("schemas/claude-settings.json");
const AGY_SCHEMA: &str = include_str!("schemas/agy-settings.json");

/// Resolved native command, arguments, environment override, and stdin payload.
#[derive(Clone, Debug)]
pub struct Invocation {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub work_dir: PathBuf,
    pub home: Option<(&'static str, PathBuf)>,
    pub stdin: String,
}

/// Resolve the harness binary, validate native configuration, stage disposable files, and build args.
pub fn build(
    request: &RunRequest,
    prepared: &PreparedPrompt,
    workspace: &Path,
) -> Result<Invocation, HarnessError> {
    if request.timeout.is_zero() {
        return Err(HarnessError::invalid_request("--timeout must be positive"));
    }
    validate_session(&request.session)?;
    validate_budget(request.harness, request.max_budget_usd)?;
    validate_agent(request.harness, request.agent.as_deref())?;

    let Ok(work_dir) = absolute(request.work_dir.as_deref().unwrap_or(Path::new("."))) else {
        return Err(HarnessError::invalid_request(
            "Cannot resolve working directory",
        ));
    };
    if !work_dir.is_dir() {
        return Err(HarnessError::invalid_request(
            "Working directory must exist",
        ));
    }
    let target = request
        .executable
        .as_deref()
        .unwrap_or(Path::new(request.harness.name()));
    let unavailable =
        |_: which::Error| HarnessError::unavailable("Selected harness executable is unavailable");
    let Ok(executable) = absolute(which::which(target).map_err(unavailable)?) else {
        return Err(HarnessError::unavailable(
            "Cannot resolve harness executable",
        ));
    };
    let home = if let Some(path) = &request.home_dir {
        let Ok(dir) = absolute(path) else {
            return Err(HarnessError::configuration(
                "Cannot resolve harness home directory",
            ));
        };
        if !dir.is_dir() {
            return Err(HarnessError::configuration(
                "Harness home directory must exist",
            ));
        }
        Some((request.harness.home_env_var(), dir))
    } else {
        None
    };
    let schema = prepared.raw_output_schema();
    let args = match request.harness {
        Harness::Claude => claude(request, schema, workspace)?,
        Harness::Codex => codex(request, schema, workspace, &work_dir)?,
        Harness::Agy => agy(request, schema, workspace)?,
    };
    Ok(Invocation {
        executable,
        args,
        work_dir,
        home,
        stdin: prepared.native_stdin(request.harness),
    })
}

fn validate_session(session: &SessionMode) -> Result<(), HarnessError> {
    if let SessionMode::Session {
        resume_id: Some(id),
    } = session
        && (id.trim().is_empty() || id.starts_with('-'))
    {
        return Err(HarnessError::invalid_request(
            "--session-id must be non-empty and must not start with '-'",
        ));
    }
    Ok(())
}

fn validate_budget(harness: Harness, budget: Option<f64>) -> Result<(), HarnessError> {
    let Some(usd) = budget else {
        return Ok(());
    };
    if !usd.is_finite() || usd <= 0.0 {
        return Err(HarnessError::invalid_request(
            "--max-budget-usd must be a positive finite number",
        ));
    }
    if !harness.capabilities().max_budget_usd {
        return Err(HarnessError::unsupported(match harness {
            Harness::Codex => "Codex does not support --max-budget-usd",
            Harness::Agy => "Antigravity does not support --max-budget-usd",
            Harness::Claude => unreachable!("Claude supports max_budget_usd"),
        }));
    }
    Ok(())
}

fn validate_agent(harness: Harness, agent: Option<&str>) -> Result<(), HarnessError> {
    let Some(agent) = agent else {
        return Ok(());
    };
    if agent.trim().is_empty() || agent.starts_with('-') {
        return Err(HarnessError::invalid_request(
            "--agent must be non-empty and must not start with '-'",
        ));
    }
    if !harness.capabilities().agent {
        return Err(HarnessError::unsupported("Codex does not support --agent"));
    }
    Ok(())
}

pub(crate) fn format_budget_usd(usd: f64) -> String {
    let formatted = format!("{usd}");
    if !formatted.contains(['e', 'E']) {
        return formatted;
    }
    let fixed = format!("{usd:.10}");
    fixed.trim_end_matches('0').trim_end_matches('.').to_owned()
}

fn read_configuration(request: &RunRequest) -> Result<Option<String>, HarnessError> {
    request
        .config_file
        .as_ref()
        .map(|path| {
            fs::read_to_string(path)
                .map_err(|_| HarnessError::configuration("Cannot read harness configuration file"))
        })
        .transpose()
}

fn json_settings(
    request: &RunRequest,
    error: &'static str,
) -> Result<Map<String, Value>, HarnessError> {
    let Some(config) = read_configuration(request)? else {
        return Ok(Map::new());
    };
    serde_json::from_str(&config).map_err(|_| HarnessError::configuration(error))
}

fn stage_file(
    workspace: &Path,
    name: &str,
    bytes: &[u8],
    error: &'static str,
) -> Result<OsString, HarnessError> {
    let path = workspace.join(name);
    let staged = (|| -> io::Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(workspace)?;
        file.write_all(bytes)?;
        file.persist(&path)?;
        Ok(())
    })();
    if staged.is_err() {
        return Err(HarnessError::configuration(error));
    }
    Ok(path.into_os_string())
}

pub(crate) fn stage_settings(
    harness: Harness,
    config: Map<String, Value>,
    workspace: &Path,
    args: &mut Vec<OsString>,
) -> Result<(), HarnessError> {
    static CLAUDE: OnceLock<Option<jsonschema::Validator>> = OnceLock::new();
    static AGY: OnceLock<Option<jsonschema::Validator>> = OnceLock::new();
    let (name, raw_schema, cache, initialize, invalid, stage) = match harness {
        Harness::Claude => (
            "claude-settings.json",
            CLAUDE_SCHEMA,
            &CLAUDE,
            "Cannot initialize Claude settings validation",
            "Claude settings do not match the bundled native settings schema",
            "Cannot stage Claude settings",
        ),
        Harness::Agy => (
            "agy-settings.json",
            AGY_SCHEMA,
            &AGY,
            "Cannot initialize Antigravity settings validation",
            "Antigravity settings do not match the bundled native settings schema",
            "Cannot stage Antigravity settings",
        ),
        Harness::Codex => unreachable!("Codex uses native TOML overrides"),
    };
    if config.is_empty() {
        return Ok(());
    }
    let validator = cache.get_or_init(|| {
        let mut schema: Value = serde_json::from_str(raw_schema).ok()?;
        schema["additionalProperties"] = json!(false);
        jsonschema::validator_for(&schema).ok()
    });
    let Some(validator) = validator else {
        return Err(HarnessError::configuration(initialize));
    };
    let config = Value::Object(config);
    if !validator.is_valid(&config) {
        return Err(HarnessError::configuration(invalid));
    }
    let path = stage_file(workspace, name, config.to_string().as_bytes(), stage)?;
    args.extend(["--settings".into(), path]);
    Ok(())
}

fn push_model(args: &mut Vec<OsString>, request: &RunRequest) {
    if let Some(model) = &request.model {
        args.extend(["--model".into(), model.into()]);
    }
}

fn push_agent(args: &mut Vec<OsString>, request: &RunRequest) {
    if let Some(agent) = &request.agent {
        args.extend(["--agent".into(), agent.into()]);
    }
}

fn claude(
    request: &RunRequest,
    schema: Option<&str>,
    workspace: &Path,
) -> Result<Vec<OsString>, HarnessError> {
    let mut config = json_settings(request, "Claude configuration must be a JSON object")?;
    let mut args = [
        "-p",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
    ]
    .map(OsString::from)
    .to_vec();
    match &request.session {
        SessionMode::Fresh => args.push("--no-session-persistence".into()),
        SessionMode::Session { resume_id: None } => (),
        SessionMode::Session {
            resume_id: Some(id),
        } => {
            args.extend(["--resume".into(), id.into()]);
        }
    }
    args.extend(["--permission-prompts".into(), "none".into()]);
    if request.config_mode == ConfigMode::Clean {
        args.extend(["--safe-mode".into(), "--setting-sources".into(), "".into()]);
    }
    push_model(&mut args, request);
    push_agent(&mut args, request);
    if let Some(effort) = &request.effort {
        if !Harness::Claude
            .capabilities()
            .effort_levels
            .contains(&effort.as_str())
        {
            return Err(HarnessError::unsupported(
                "Claude effort must be low, medium, high, xhigh, or max",
            ));
        }
        args.extend(["--effort".into(), effort.into()]);
    }
    if request.thinking != Thinking::Auto {
        if request.thinking == Thinking::Off
            && !request.model.as_deref().is_some_and(claude_can_disable)
        {
            return Err(HarnessError::unsupported(
                "Claude thinking off requires an explicit supported Claude 4 or 4.5 model; use effort for newer models",
            ));
        }
        config.insert(
            "alwaysThinkingEnabled".into(),
            json!(request.thinking == Thinking::On),
        );
    }
    if let Some(budget) = request.max_budget_usd {
        args.extend(["--max-budget-usd".into(), format_budget_usd(budget).into()]);
    }
    stage_settings(Harness::Claude, config, workspace, &mut args)?;
    if let Some(schema) = schema {
        args.extend(["--json-schema".into(), schema.into()]);
    }
    Ok(args)
}

fn claude_can_disable(model: &str) -> bool {
    [
        "claude-sonnet-4-20250514",
        "claude-opus-4-20250514",
        "claude-opus-4-1-20250805",
        "claude-sonnet-4-5",
        "claude-opus-4-5",
    ]
    .contains(&model)
        || model.starts_with("claude-sonnet-4-5-")
        || model.starts_with("claude-opus-4-5-")
}

fn codex(
    request: &RunRequest,
    schema: Option<&str>,
    workspace: &Path,
    work_dir: &Path,
) -> Result<Vec<OsString>, HarnessError> {
    let config = read_configuration(request)?
        .map(|config| {
            toml::from_str::<toml::Table>(&config)
                .map_err(|_| HarnessError::configuration("Codex configuration must be valid TOML"))
        })
        .transpose()?
        .unwrap_or_default();
    let mut args: Vec<OsString> = match &request.session {
        SessionMode::Fresh => ["exec", "--json", "--ephemeral", "--skip-git-repo-check"]
            .map(OsString::from)
            .to_vec(),
        SessionMode::Session { resume_id: None } => ["exec", "--json", "--skip-git-repo-check"]
            .map(OsString::from)
            .to_vec(),
        SessionMode::Session { resume_id: Some(_) } => {
            ["exec", "resume", "--json", "--skip-git-repo-check"]
                .map(OsString::from)
                .to_vec()
        }
    };
    for (key, value) in config {
        push_override(&mut args, &key, value)?;
    }
    if request.config_mode == ConfigMode::Clean {
        args.extend(
            [
                "--ignore-user-config",
                "--ignore-rules",
                "-c",
                "project_doc_max_bytes=0",
                "-c",
                "skills.include_instructions=false",
                "-c",
                "features.skip_host_skill_discovery=true",
                "-c",
                "features.plugins=false",
                "-c",
                "features.hooks=false",
                "-c",
                "features.memories=false",
            ]
            .map(OsString::from),
        );
        let Some(work_dir) = work_dir.to_str() else {
            return Err(HarnessError::configuration(
                "Cannot encode Codex configuration",
            ));
        };
        let project = toml::Value::Table(toml::Table::from_iter([(
            "trust_level".into(),
            toml::Value::String("untrusted".into()),
        )]));
        push_override(
            &mut args,
            "projects",
            toml::Value::Table(toml::Table::from_iter([(work_dir.into(), project)])),
        )?;
    }
    push_model(&mut args, request);
    let effort = request.effort.as_deref();
    if effort.is_some_and(|value| !Harness::Codex.capabilities().effort_levels.contains(&value)) {
        return Err(HarnessError::unsupported(
            "Codex effort must be none, minimal, low, medium, high, or xhigh",
        ));
    }
    let effort = match (request.thinking, effort) {
        (Thinking::Off, Some(value)) if value != "none" => {
            return Err(HarnessError::invalid_request(
                "Thinking off conflicts with a reasoning effort",
            ));
        }
        (Thinking::Off, _) => Some("none"),
        (Thinking::On, Some("none")) => {
            return Err(HarnessError::invalid_request(
                "Thinking on conflicts with effort none",
            ));
        }
        (Thinking::On, None) => Some("medium"),
        (_, effort) => effort,
    };
    if let Some(effort) = effort {
        push_override(
            &mut args,
            "model_reasoning_effort",
            toml::Value::String(effort.into()),
        )?;
    }
    if let Some(schema) = schema {
        let path = stage_file(
            workspace,
            "output.schema.json",
            schema.as_bytes(),
            "Cannot stage output schema",
        )?;
        args.extend(["--output-schema".into(), path]);
    }
    if let SessionMode::Session {
        resume_id: Some(id),
    } = &request.session
    {
        args.push(id.into());
    }
    args.push("-".into());
    Ok(args)
}

pub(crate) fn push_override(
    args: &mut Vec<OsString>,
    key: &str,
    value: toml::Value,
) -> Result<(), HarnessError> {
    // Override paths are split at dots before TOML value parsing. Nested keys
    // stay inside the TOML value so their quoting remains meaningful.
    if key.is_empty() || key.contains(['.', '"', '\'', '[', ']', '=', ' ', '\t', '\r', '\n']) {
        return Err(HarnessError::unsupported(
            "Codex configuration contains an unsupported root key",
        ));
    }
    args.extend(["-c".into(), format!("{key}={value}").into()]);
    Ok(())
}

fn agy(
    request: &RunRequest,
    schema: Option<&str>,
    workspace: &Path,
) -> Result<Vec<OsString>, HarnessError> {
    let mut config = json_settings(request, "Antigravity configuration must be a JSON object")?;
    let mut args = [
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--disable-slash-commands",
    ]
    .map(OsString::from)
    .to_vec();
    if let SessionMode::Session {
        resume_id: Some(id),
    } = &request.session
    {
        args.extend(["--resume".into(), id.into()]);
    }
    if request.config_mode == ConfigMode::Clean {
        // `--mode` has no value for the default mode, and leaving the mode unset
        // starts in auto, which edits files without asking.
        config.insert("agentMode".into(), json!(""));
        config.insert("disableSlashCommands".into(), json!(true));
    }
    push_model(&mut args, request);
    push_agent(&mut args, request);
    let effort = request.effort.as_deref();
    if effort.is_some_and(|value| !Harness::Agy.capabilities().effort_levels.contains(&value)) {
        return Err(HarnessError::unsupported(
            "Antigravity effort must be low, medium, high, xhigh, or max",
        ));
    }
    if request.thinking == Thinking::Off {
        return Err(HarnessError::unsupported(
            "Antigravity thinking off is unsupported; use --effort low",
        ));
    }
    if let Some(effort) = effort.or((request.thinking == Thinking::On).then_some("medium")) {
        args.extend(["--effort".into(), effort.into()]);
    }
    stage_settings(Harness::Agy, config, workspace, &mut args)?;
    if let Some(schema) = schema {
        let path = stage_file(
            workspace,
            "output.schema.json",
            schema.as_bytes(),
            "Cannot stage output schema",
        )?;
        args.extend(["--json-schema".into(), path]);
    }
    Ok(args)
}
