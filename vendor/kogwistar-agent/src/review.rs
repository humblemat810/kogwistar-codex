use crate::AgentError;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use toml::Value;

const REQUIRED_DOCUMENTS: [&str; 4] = [
    "docs/security_model.md",
    "docs/security_review_report.md",
    "docs/hostile_security_review_prompt.md",
    "docs/security_controls.yml",
];

static PINNED_CORE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^kogwistar==[0-9]+\.[0-9]+\.[0-9]+$").expect("valid pinned-core regex")
});

static DYNAMIC_IMPORT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\b(?:importlib\.import_module|__import__)\b").expect("valid dynamic-import regex")
});

static RUNTIME_INSTALL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b(?:pip|uv)\s+install\b").expect("valid runtime-install regex"));

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ReviewFinding {
    pub check: String,
    pub passed: bool,
    pub evidence: String,
}

fn collect_python_files(directory: &Path, files: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(directory) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if metadata.is_dir() {
            collect_python_files(&path, files);
        } else if metadata.is_file() && path.extension().is_some_and(|value| value == "py") {
            files.push(path);
        }
    }
}

fn source_matches(root: &Path, pattern: &Regex, label: &str) -> Result<ReviewFinding, AgentError> {
    let source_root = root.join("src");
    let mut matches = Vec::new();
    if source_root.is_dir() {
        let mut files = Vec::new();
        collect_python_files(&source_root, &mut files);
        files.sort();
        for path in files {
            if path.file_name().is_some_and(|value| value == "review.py") {
                continue;
            }
            match fs::read_to_string(&path) {
                Ok(contents) => {
                    if pattern.is_match(&contents) {
                        if let Ok(relative) = path.strip_prefix(root) {
                            matches.push(relative.display().to_string());
                        }
                    }
                }
                Err(error) => matches.push(format!("{}: {error}", path.display())),
            }
        }
    }
    Ok(ReviewFinding {
        check: format!("no {label} in primary source"),
        passed: matches.is_empty(),
        evidence: if matches.is_empty() {
            "none found".to_owned()
        } else {
            matches.join(", ")
        },
    })
}

pub fn run_static_review(root: impl AsRef<Path>) -> Result<Vec<ReviewFinding>, AgentError> {
    let root = std::path::absolute(root.as_ref())?;
    let mut findings = Vec::new();
    for relative in REQUIRED_DOCUMENTS {
        let path = root.join(relative);
        findings.push(ReviewFinding {
            check: format!("required document: {relative}"),
            passed: path.is_file(),
            evidence: path.display().to_string(),
        });
    }

    let pyproject_path = root.join("pyproject.toml");
    match fs::read_to_string(&pyproject_path) {
        Err(error) => findings.push(ReviewFinding {
            check: "dependency metadata".to_owned(),
            passed: false,
            evidence: error.to_string(),
        }),
        Ok(contents) => match toml::from_str::<Value>(&contents) {
            Err(error) => findings.push(ReviewFinding {
                check: "dependency metadata".to_owned(),
                passed: false,
                evidence: error.to_string(),
            }),
            Ok(metadata) => {
                let dependencies = metadata
                    .get("project")
                    .and_then(|project| project.get("dependencies"))
                    .and_then(Value::as_array);
                let valid = dependencies.is_some_and(|values| {
                    values.len() == 1
                        && values
                            .first()
                            .and_then(Value::as_str)
                            .is_some_and(|value| PINNED_CORE.is_match(value))
                });
                let evidence = dependencies
                    .map(|values| {
                        values
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join("; ")
                    })
                    .unwrap_or_else(|| "<none>".to_owned());
                findings.push(ReviewFinding {
                    check: "runtime dependency boundary".to_owned(),
                    passed: valid,
                    evidence,
                });
            }
        },
    }

    findings.push(source_matches(&root, &DYNAMIC_IMPORT, "dynamic import")?);
    findings.push(source_matches(
        &root,
        &RUNTIME_INSTALL,
        "runtime package installation",
    )?);
    Ok(findings)
}

pub fn static_review_passes(findings: &[ReviewFinding]) -> bool {
    findings.iter().all(|finding| finding.passed)
}

pub fn finding_records(findings: &[ReviewFinding]) -> Vec<serde_json::Value> {
    findings
        .iter()
        .map(|finding| {
            serde_json::json!({
                "check": finding.check,
                "passed": finding.passed,
                "evidence": finding.evidence,
            })
        })
        .collect()
}
