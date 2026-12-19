//! Append-only JSON-lines log of completed benchmark phases.
//!
//! Each finished phase appends one line and syncs it to disk before the next
//! phase starts, so a run that fails late keeps the measurements of every
//! phase it completed. The final report repeats these measurements; the log
//! exists for the runs that never reach it.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};
use zinder_core::UnixTimestampMillis;

use crate::error::BenchError;

/// Phase log writer; a run without a configured path records nothing.
pub struct PhaseLog {
    sink: Option<(PathBuf, File)>,
}

impl PhaseLog {
    /// Creates the log at `path`, refusing to replace an existing file.
    pub fn create(path: Option<&Path>) -> Result<Self, BenchError> {
        let sink = path
            .map(|path| {
                OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(path)
                    .map(|file| (path.to_path_buf(), file))
                    .map_err(|source| BenchError::io(path, source))
            })
            .transpose()?;
        Ok(Self { sink })
    }

    /// Appends `phase` with its `details` and the completion time.
    pub fn record(&mut self, phase: &str, details: Value) -> Result<(), BenchError> {
        let Some((path, file)) = self.sink.as_mut() else {
            return Ok(());
        };
        let mut line = Map::new();
        line.insert("phase".to_owned(), Value::from(phase));
        line.insert(
            "completed_at_unix_millis".to_owned(),
            Value::from(UnixTimestampMillis::now().value()),
        );
        if let Value::Object(fields) = details {
            line.extend(fields);
        }
        let mut encoded = serde_json::to_vec(&Value::Object(line))?;
        encoded.push(b'\n');
        file.write_all(&encoded)
            .and_then(|()| file.sync_data())
            .map_err(|source| BenchError::io(path.clone(), source))
    }
}

#[cfg(test)]
mod tests {
    use super::PhaseLog;

    #[test]
    fn records_one_synced_line_per_phase_and_refuses_an_existing_log()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("run.phases.jsonl");
        let mut log = PhaseLog::create(Some(&path))?;
        log.record("build", serde_json::json!({ "bulk_block_count": 6 }))?;
        log.record("fresh_validation", serde_json::json!({ "seconds": 0.5 }))?;

        let lines: Vec<serde_json::Value> = std::fs::read_to_string(&path)?
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()?;
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["phase"], "build");
        assert_eq!(lines[0]["bulk_block_count"], 6);
        assert!(lines[1]["completed_at_unix_millis"].as_u64().is_some());
        assert!(PhaseLog::create(Some(&path)).is_err());
        PhaseLog::create(None)?.record("ignored", serde_json::json!({}))?;
        Ok(())
    }
}
