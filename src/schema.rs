use crate::types::{Harness, HarnessError, InputFormat, OutputKind, RunRequest, SchemaInput};
use agent_parser::LiveResult;
use jsonschema::Validator;
use serde_json::Value;
use std::{
    fs::File,
    io::{self, BufReader},
    path::Path,
};
use url::Url;

/// Validated prompt payload and optional compiled output schema ready for launch.
pub struct PreparedPrompt {
    pub prompt: String,
    output_schema: Option<(String, Validator)>,
}

impl PreparedPrompt {
    /// Format the prompt for the selected harness's stdin protocol.
    pub fn native_stdin(&self, harness: Harness) -> String {
        if harness == Harness::Agy {
            let mut input = serde_json::json!({
                "event": "user",
                "message": { "content": self.prompt },
            })
            .to_string();
            input.push('\n');
            input
        } else {
            self.prompt.clone()
        }
    }

    /// Raw output JSON Schema document, if supplied.
    pub fn raw_output_schema(&self) -> Option<&str> {
        self.output_schema.as_ref().map(|(raw, _)| raw.as_str())
    }

    /// Validate a harness's final `LiveResult` against the optional output schema.
    pub fn validate_output(
        &self,
        native: &LiveResult,
    ) -> Result<(Value, OutputKind), HarnessError> {
        let Some((_, schema)) = &self.output_schema else {
            return if native.has_text {
                Ok((Value::String(native.text.clone()), OutputKind::Text))
            } else {
                Err(HarnessError::invalid_output(
                    "Harness returned no final text answer",
                ))
            };
        };
        let value = match &native.structured_output {
            Some(value) => value.clone(),
            None if !native.has_text => {
                return Err(HarnessError::invalid_output(
                    "Harness returned no structured answer",
                ));
            }
            None => serde_json::from_str(&native.text).map_err(|_| {
                HarnessError::invalid_output("Final answer must contain exactly one JSON value")
            })?,
        };
        if !schema.is_valid(&value) {
            return Err(HarnessError::invalid_output(
                "Final answer does not match its JSON Schema",
            ));
        }
        Ok((value, OutputKind::Json))
    }
}

/// Validate the prompt, optional input, and schemas before launching a harness.
pub fn prepare(request: &RunRequest) -> Result<PreparedPrompt, HarnessError> {
    if request.prompt.trim().is_empty() {
        return Err(HarnessError::invalid_request("Prompt must not be empty"));
    }
    if request.input_schema.is_some() && request.input.is_none() {
        return Err(HarnessError::invalid_request(
            "An input schema requires input",
        ));
    }
    let mut prompt = request.prompt.clone();
    if let Some(raw_input) = &request.input {
        let input = decode_input(request.input_format, raw_input)?;
        if let Some(input_schema) = &request.input_schema {
            let (raw_schema, validator) = compile_schema(input_schema)?;
            if !validator.is_valid(&input) {
                return Err(HarnessError::input_invalid(
                    "Input does not match its JSON Schema",
                ));
            }
            prompt.push_str("\n\nInput JSON Schema:\n");
            prompt.push_str(&raw_schema);
        }
        let wrapped = input.to_string();
        prompt.push_str("\n\nInput data (JSON encoded ");
        prompt.push_str(input_format_label(request.input_format));
        prompt.push_str(" value):\n");
        prompt.push_str(&wrapped);
    }
    let output_schema = request
        .output_schema
        .as_ref()
        .map(compile_schema)
        .transpose()?;
    Ok(PreparedPrompt {
        prompt,
        output_schema,
    })
}

fn decode_input(format: InputFormat, raw: &str) -> Result<Value, HarnessError> {
    match format {
        InputFormat::Text => Ok(Value::String(raw.to_owned())),
        InputFormat::Json => serde_json::from_str(raw)
            .map_err(|_| HarnessError::input_invalid("Input must contain exactly one JSON value")),
    }
}

const fn input_format_label(format: InputFormat) -> &'static str {
    match format {
        InputFormat::Text => "text",
        InputFormat::Json => "json",
    }
}

/// Compile a JSON Schema document with local-only `$ref` resolution (no network access).
pub fn compile_schema(input: &SchemaInput) -> Result<(String, Validator), HarnessError> {
    let schema: Value = serde_json::from_str(&input.content).map_err(|_| {
        HarnessError::invalid_schema("Schema must contain exactly one valid JSON value")
    })?;
    let path = input
        .base_path
        .as_deref()
        .unwrap_or(Path::new("agent-harness-inline.schema.json"));
    let location = std::path::absolute(path)
        .and_then(|absolute| {
            Url::from_file_path(absolute).map_err(|()| io::Error::other("not a file URL"))
        })
        .map_err(|_| HarnessError::invalid_schema("Cannot resolve schema location"))?;
    let validator = jsonschema::options()
        .with_base_uri(location.as_str())
        .with_retriever(LocalSchemaFiles)
        .build(&schema)
        .map_err(|_| {
            HarnessError::invalid_schema(
                "Invalid JSON Schema or unavailable local reference; network references are disabled",
            )
        })?;
    Ok((input.content.clone(), validator))
}

struct LocalSchemaFiles;

impl jsonschema::Retrieve for LocalSchemaFiles {
    fn retrieve(
        &self,
        uri: &jsonschema::Uri<String>,
    ) -> Result<Value, Box<dyn std::error::Error + Send + Sync>> {
        let url = Url::parse(uri.as_str())?;
        if url.scheme() != "file" || url.host_str().is_some() {
            return Err("Schema references must resolve to local files".into());
        }
        let path = url.to_file_path().map_err(|()| "Invalid schema file URL")?;
        Ok(serde_json::from_reader(BufReader::new(File::open(path)?))?)
    }
}
