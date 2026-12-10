/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Encodes completed download outcomes using s3fio's engine-report contract.
//!
//! Counts come from final integrity results, independently of requested settings.
//! The report schema admits one algorithm and coverage per iteration. Validated
//! transfers with incompatible metadata are therefore reported as unknown.

use super::BoxError;
use aws_s3_transfer::types::{
    ChecksumAlgorithm, ChecksumType, ChecksumValidation, IntegrityChecks,
};
use serde_json::{json, Value};
use std::num::NonZeroU32;
use std::path::Path;
use tokio::fs;

/// Counts completed downloads and retains common validation metadata.
#[derive(Debug, Default)]
pub(super) struct ResponseValidation {
    validated: u64,
    not_validated: u64,
    unknown: u64,
    metadata: Option<Metadata>,
}

/// Common evidence, or an aggregate that cannot fit the report's single value.
#[derive(Debug, PartialEq)]
enum Metadata {
    /// Every validated download used this algorithm and covered this scope.
    Uniform {
        algorithm: ChecksumAlgorithm,
        coverage: &'static str,
    },
    /// Validated downloads differ in algorithm or checksum coverage.
    Mixed,
}

impl ResponseValidation {
    /// Classifies a download only after its completion handle succeeds.
    pub(super) fn from_checks(checks: &IntegrityChecks) -> Self {
        match checks.checksum_validation() {
            ChecksumValidation::Validated { algorithm, .. } => Self {
                validated: 1,
                metadata: Some(Metadata::Uniform {
                    algorithm: algorithm.clone(),
                    coverage: if checks.checksum_type() == Some(&ChecksumType::Composite) {
                        "stored-parts"
                    } else {
                        "whole-object"
                    },
                }),
                ..Self::default()
            },
            ChecksumValidation::NotValidated { .. } => Self {
                not_validated: 1,
                ..Self::default()
            },
            _ => Self::unknown(1),
        }
    }

    /// Counts downloads whose completion API does not expose integrity results.
    pub(super) fn unknown(transfers: u64) -> Self {
        Self {
            unknown: transfers,
            ..Self::default()
        }
    }

    /// Adds completed outcomes without retaining an allocation per object.
    ///
    /// Incompatible validation metadata remains mixed regardless of merge order.
    pub(super) fn add(&mut self, outcome: Self) {
        self.validated += outcome.validated;
        self.not_validated += outcome.not_validated;
        self.unknown += outcome.unknown;
        if let Some(incoming) = outcome.metadata {
            self.metadata = Some(match self.metadata.take() {
                None => incoming,
                Some(existing) if existing == incoming => existing,
                Some(_) => Metadata::Mixed,
            });
        }
    }

    /// Returns the number of completed downloads counted.
    fn transfers(&self) -> u64 {
        self.validated + self.not_validated + self.unknown
    }

    /// Encodes one iteration's checksum section.
    ///
    /// Returns an error when no download completed, because a section must count
    /// at least one transfer; callers encode such an iteration without a section.
    fn report(&self, iteration: NonZeroU32) -> Result<Value, BoxError> {
        let total = self.transfers();
        if total == 0 {
            return Err("checksum report must cover at least one transfer".into());
        }
        let uniform = match &self.metadata {
            Some(Metadata::Uniform {
                algorithm,
                coverage,
            }) => Some((algorithm, coverage)),
            _ => None,
        };
        let validated = if uniform.is_some() { self.validated } else { 0 };
        let unknown = self.unknown + (self.validated - validated);
        let status = if validated == total {
            "validated"
        } else if self.not_validated == total {
            "not-validated"
        } else if unknown == total {
            "unknown"
        } else {
            "partial"
        };
        let mut report = json!({
            "status": status,
            "coverage": uniform.map_or("unknown", |(_, coverage)| *coverage),
            "transfers": {
                "total": total,
                "validated": validated,
                "not_validated": self.not_validated,
                "unknown": unknown,
            },
        });
        if let Some((algorithm, _)) = uniform {
            report["algorithm"] = json!(algorithm.as_str().to_ascii_lowercase());
        }
        Ok(json!({
            "iteration": iteration,
            "reports": {"response_checksum_validation": report},
        }))
    }
}

/// Replaces matching iterations and orders a version-1 document by iteration.
///
/// Rejects unsupported schemas or entries without a positive iteration number.
fn merge_iterations(mut document: Value, additions: Vec<Value>) -> Result<Value, BoxError> {
    if document["schema_version"].as_u64() != Some(1) {
        return Err("unsupported engine-report schema version".into());
    }
    let iterations = document["iterations"]
        .as_array_mut()
        .ok_or("engine-report iterations must be an array")?;
    for entry in iterations.iter().chain(additions.iter()) {
        if entry["iteration"].as_u64().is_none_or(|n| n == 0) {
            return Err("engine-report iteration must be a positive number".into());
        }
    }
    for addition in additions {
        iterations.retain(|entry| entry["iteration"] != addition["iteration"]);
        iterations.push(addition);
    }
    iterations.sort_by_key(|entry| entry["iteration"].as_u64());
    Ok(document)
}

/// Writes reports after timing, honoring s3fio's external iteration numbering.
///
/// An iteration that completed no download is written with empty `reports`.
/// Returns errors for invalid numbering, malformed existing reports,
/// unsupported schemas, or filesystem failures. External mode must execute one
/// iteration.
pub(super) async fn write(
    output_dir: &str,
    validations: &[ResponseValidation],
) -> Result<(), BoxError> {
    let external_iteration = match std::env::var("S3FIO_ITERATION") {
        Ok(value) => Some(value.parse::<NonZeroU32>()?),
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    write_report(Path::new(output_dir), validations, external_iteration).await
}

/// Updates external reports or replaces an internal report with a complete run.
///
/// Writes one entry per element of `validations`, numbered from 1, or numbered
/// `external_iteration` when given. An element that counts no completed
/// download has empty `reports`, because a checksum section must count at
/// least one transfer.
async fn write_report(
    output_dir: &Path,
    validations: &[ResponseValidation],
    external_iteration: Option<NonZeroU32>,
) -> Result<(), BoxError> {
    if external_iteration.is_some() && validations.len() != 1 {
        return Err("external iteration mode must execute exactly one iteration".into());
    }
    let mut additions = Vec::with_capacity(validations.len());
    for (index, validation) in validations.iter().enumerate() {
        let iteration = match external_iteration {
            Some(iteration) => iteration,
            None => NonZeroU32::new(u32::try_from(index + 1)?).expect("positive index"),
        };
        additions.push(if validation.transfers() == 0 {
            json!({"iteration": iteration, "reports": {}})
        } else {
            validation.report(iteration)?
        });
    }
    let path = output_dir.join("engine-report.json");
    let document = if external_iteration.is_some() {
        match fs::read(&path).await {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                json!({"schema_version": 1, "iterations": []})
            }
            Err(error) => return Err(error.into()),
        }
    } else {
        json!({"schema_version": 1, "iterations": []})
    };
    let document = merge_iterations(document, additions)?;
    let temporary = output_dir.join("engine-report.json.tmp");
    fs::write(&temporary, serde_json::to_vec_pretty(&document)?).await?;
    fs::rename(temporary, path).await?;
    Ok(())
}

#[cfg(test)]
mod test_util {
    use super::*;

    fn validated(algorithm: ChecksumAlgorithm, coverage: &'static str) -> ResponseValidation {
        ResponseValidation {
            validated: 1,
            metadata: Some(Metadata::Uniform {
                algorithm,
                coverage,
            }),
            ..ResponseValidation::default()
        }
    }

    fn report(outcome: &ResponseValidation) -> Value {
        outcome.report(NonZeroU32::new(1).unwrap()).unwrap()["reports"]
            ["response_checksum_validation"]
            .clone()
    }

    #[test]
    fn aggregation_preserves_each_observed_outcome() {
        let mut combined = ResponseValidation::default();
        combined.add(validated(ChecksumAlgorithm::Crc64Nvme, "whole-object"));
        combined.add(validated(ChecksumAlgorithm::Crc64Nvme, "whole-object"));
        combined.add(ResponseValidation {
            not_validated: 1,
            ..ResponseValidation::default()
        });
        combined.add(ResponseValidation::unknown(3));
        let report = report(&combined);
        assert_eq!(report["status"], "partial");
        assert_eq!(report["algorithm"], "crc64nvme");
        assert_eq!(report["coverage"], "whole-object");
        assert_eq!(
            report["transfers"],
            json!({
                "total": 6, "validated": 2, "not_validated": 1, "unknown": 3
            })
        );
    }

    #[test]
    fn incompatible_metadata_stays_unknown_after_further_merges() {
        for other in [
            validated(ChecksumAlgorithm::Crc32, "whole-object"),
            validated(ChecksumAlgorithm::Crc64Nvme, "stored-parts"),
        ] {
            let mut combined = validated(ChecksumAlgorithm::Crc64Nvme, "whole-object");
            combined.add(other);
            combined.add(validated(ChecksumAlgorithm::Crc64Nvme, "whole-object"));
            let report = report(&combined);
            assert_eq!(report["status"], "unknown");
            assert_eq!(report["transfers"]["unknown"], 3);
            assert!(report.get("algorithm").is_none());
        }
    }

    #[tokio::test]
    async fn external_reports_preserve_and_replace_iterations() {
        let dir = tempfile::tempdir().unwrap();
        let outcome = [validated(ChecksumAlgorithm::Crc64Nvme, "whole-object")];
        for iteration in [2, 1, 2] {
            write_report(dir.path(), &outcome, NonZeroU32::new(iteration))
                .await
                .unwrap();
        }
        let document: Value = serde_json::from_slice(
            &fs::read(dir.path().join("engine-report.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        let iterations = document["iterations"].as_array().unwrap();
        assert_eq!(iterations.len(), 2);
        assert_eq!(iterations[0]["iteration"], 1);
        assert_eq!(iterations[1]["iteration"], 2);
        assert_eq!(
            iterations[1]["reports"]["response_checksum_validation"]["status"],
            "validated"
        );
        write_report(dir.path(), &outcome, None).await.unwrap();
        let document: Value = serde_json::from_slice(
            &fs::read(dir.path().join("engine-report.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(document["iterations"].as_array().unwrap().len(), 1);
    }

    async fn read_report(dir: &Path) -> Value {
        serde_json::from_slice(&fs::read(dir.join("engine-report.json")).await.unwrap()).unwrap()
    }

    // Each executed iteration keeps an entry so the document's iteration count
    // matches the run. An iteration without completed downloads has no checksum
    // section; a run that wrote one for it, or skipped it, would fail these
    // assertions.
    #[tokio::test]
    async fn iterations_without_downloads_keep_entries_without_checksum_sections() {
        let dir = tempfile::tempdir().unwrap();
        let outcomes = [
            validated(ChecksumAlgorithm::Crc64Nvme, "whole-object"),
            ResponseValidation::unknown(0),
        ];
        write_report(dir.path(), &outcomes, None).await.unwrap();
        let iterations = read_report(dir.path()).await["iterations"].clone();
        assert_eq!(iterations.as_array().unwrap().len(), 2);
        assert_eq!(
            iterations[0]["reports"]["response_checksum_validation"]["status"],
            "validated"
        );
        assert_eq!(iterations[1], json!({"iteration": 2, "reports": {}}));
    }

    // External iteration 2 completes no downloads after iteration 1 reported
    // validation. Iteration 1's entry must survive and iteration 2 must still
    // appear, so the document covers both executed iterations.
    #[tokio::test]
    async fn external_iteration_without_downloads_preserves_earlier_entries() {
        let dir = tempfile::tempdir().unwrap();
        let outcome = [validated(ChecksumAlgorithm::Crc64Nvme, "whole-object")];
        write_report(dir.path(), &outcome, NonZeroU32::new(1))
            .await
            .unwrap();
        write_report(
            dir.path(),
            &[ResponseValidation::unknown(0)],
            NonZeroU32::new(2),
        )
        .await
        .unwrap();
        let iterations = read_report(dir.path()).await["iterations"].clone();
        assert_eq!(iterations.as_array().unwrap().len(), 2);
        assert_eq!(
            iterations[0]["reports"]["response_checksum_validation"]["status"],
            "validated"
        );
        assert_eq!(iterations[1], json!({"iteration": 2, "reports": {}}));
    }

    // A report left by an earlier run in the same directory must not stand as
    // evidence for a run that completed no downloads.
    #[tokio::test]
    async fn run_without_downloads_replaces_an_earlier_report() {
        let dir = tempfile::tempdir().unwrap();
        let outcome = [validated(ChecksumAlgorithm::Crc64Nvme, "whole-object")];
        write_report(dir.path(), &outcome, None).await.unwrap();
        write_report(dir.path(), &[ResponseValidation::unknown(0)], None)
            .await
            .unwrap();
        assert_eq!(
            read_report(dir.path()).await["iterations"],
            json!([{"iteration": 1, "reports": {}}])
        );
    }

    #[tokio::test]
    async fn malformed_external_reports_are_not_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine-report.json");
        fs::write(&path, b"not json").await.unwrap();
        let outcome = [ResponseValidation::unknown(1)];
        assert!(write_report(dir.path(), &outcome, NonZeroU32::new(1))
            .await
            .is_err());
        assert_eq!(fs::read(path).await.unwrap(), b"not json");
        assert!(write_report(dir.path(), &[], NonZeroU32::new(1))
            .await
            .is_err());
    }

    #[test]
    fn empty_or_malformed_reports_are_rejected() {
        assert!(ResponseValidation::default()
            .report(NonZeroU32::new(1).unwrap())
            .is_err());
        assert!(merge_iterations(json!({"schema_version": 2, "iterations": []}), vec![]).is_err());
        assert!(
            merge_iterations(json!({"schema_version": 1, "iterations": [{}]}), vec![]).is_err()
        );
    }
}
