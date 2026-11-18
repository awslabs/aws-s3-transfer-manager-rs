/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Exercises report generation through the copy runner's download paths.

use super::*;
use aws_smithy_http_client::test_util::{ReplayEvent, StaticReplayClient};
use aws_smithy_types::body::SdkBody;
use serde_json::Value;

fn client() -> aws_s3_transfer::Client {
    client_with_validation(true, "hello")
}

fn client_with_validation(enabled: bool, body: &'static str) -> aws_s3_transfer::Client {
    let event = |head: bool| {
        let mut response = http::Response::builder()
            .status(200)
            .header("content-length", "5")
            .header("etag", "test-etag")
            .header("x-amz-checksum-crc32", "NhCmhg==")
            .header("x-amz-checksum-type", "FULL_OBJECT");
        if !head {
            response = response.header("content-range", "bytes 0-4/5");
        }
        ReplayEvent::new(
            http::Request::builder()
                .uri("https://unused")
                .body(SdkBody::empty())
                .unwrap(),
            response
                .body(if head {
                    SdkBody::empty()
                } else {
                    SdkBody::from(body)
                })
                .unwrap(),
        )
    };
    let shared = aws_config::SdkConfig::builder()
        .region(aws_config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_s3::config::SharedCredentialsProvider::new(
            aws_sdk_s3::config::Credentials::for_tests(),
        ))
        .http_client(StaticReplayClient::new(if enabled {
            vec![event(true), event(false)]
        } else {
            vec![event(false)]
        }))
        .response_checksum_validation(if enabled {
            aws_smithy_types::checksum_config::ResponseChecksumValidation::WhenSupported
        } else {
            aws_smithy_types::checksum_config::ResponseChecksumValidation::WhenRequired
        })
        .behavior_version(BehaviorVersion::latest())
        .build();
    aws_s3_transfer::Client::new(
        Config::builder()
            .s3_config(&shared)
            .runtime_config(RuntimeConfig::multi_thread_tokio())
            .build()
            .unwrap(),
    )
}

#[tokio::test]
async fn stream_and_file_reports_use_completed_integrity_results() {
    for streaming in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let dest = if streaming {
            PathBuf::from("/dev/null")
        } else {
            dir.path().join("out.bin")
        };
        let args = Args::parse_from([
            "cp",
            "s3://bucket/key",
            dest.to_str().unwrap(),
            "--output",
            "json",
            "--output-dir",
            dir.path().to_str().unwrap(),
        ]);
        transfer(client(), &args, Direction::Download)
            .await
            .unwrap();
        let document: Value = serde_json::from_slice(
            &fs::read(dir.path().join("engine-report.json"))
                .await
                .unwrap(),
        )
        .unwrap();
        let report = &document["iterations"][0]["reports"]["response_checksum_validation"];
        assert_eq!(report["status"], "validated");
        assert_eq!(report["algorithm"], "crc32");
        assert_eq!(report["coverage"], "whole-object");
        assert_eq!(report["transfers"]["validated"], 1);
        if !streaming {
            assert_eq!(fs::read(dest).await.unwrap(), b"hello");
        }
    }
}

#[tokio::test]
async fn manifest_download_retains_the_single_object_outcome() {
    let entries = [ManifestEntry {
        key: "key".into(),
        local: "out.bin".into(),
        size: 5,
    }];
    let (bytes, validation) =
        do_manifest_download(&client(), "bucket", &entries, Path::new("/dev/null"))
            .await
            .unwrap();
    assert_eq!(bytes, 5);
    let dir = tempfile::tempdir().unwrap();
    validation::write(dir.path().to_str().unwrap(), &[validation])
        .await
        .unwrap();
    let document: Value = serde_json::from_slice(
        &fs::read(dir.path().join("engine-report.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        document["iterations"][0]["reports"]["response_checksum_validation"]["status"],
        "validated",
    );
}

#[tokio::test]
async fn disabled_validation_is_reported_without_inference_from_transfer_success() {
    let (bytes, outcome) = do_single_download(
        &client_with_validation(false, "hello"),
        "bucket",
        "key",
        Path::new("/dev/null"),
    )
    .await
    .unwrap();
    assert_eq!(bytes, 5);
    let dir = tempfile::tempdir().unwrap();
    validation::write(dir.path().to_str().unwrap(), &[outcome])
        .await
        .unwrap();
    let document: Value = serde_json::from_slice(
        &fs::read(dir.path().join("engine-report.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    let report = &document["iterations"][0]["reports"]["response_checksum_validation"];
    assert_eq!(report["status"], "not-validated");
    assert_eq!(report["transfers"]["not_validated"], 1);
    assert!(report.get("algorithm").is_none());
}

#[tokio::test]
async fn corrupted_download_does_not_publish_a_success_report() {
    let dir = tempfile::tempdir().unwrap();
    let args = Args::parse_from([
        "cp",
        "s3://bucket/key",
        "/dev/null",
        "--output",
        "json",
        "--output-dir",
        dir.path().to_str().unwrap(),
    ]);
    assert!(transfer(
        client_with_validation(true, "jello"),
        &args,
        Direction::Download
    )
    .await
    .is_err());
    assert!(!dir.path().join("engine-report.json").exists());
}

// A listing with no objects completes no downloads. The transfer succeeds, so
// `transfer` must return Ok, and the iteration's entry carries no checksum
// section because a section must count at least one transfer.
#[tokio::test]
async fn download_without_completed_objects_reports_no_checksum_section() {
    let replay = StaticReplayClient::new(vec![ReplayEvent::new(
        http::Request::builder()
            .uri("https://unused")
            .body(SdkBody::empty())
            .unwrap(),
        http::Response::builder()
            .status(200)
            .body(SdkBody::from(
                r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bucket</Name><Prefix>empty/</Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>"#,
            ))
            .unwrap(),
    )]);
    let shared = aws_config::SdkConfig::builder()
        .region(aws_config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_s3::config::SharedCredentialsProvider::new(
            aws_sdk_s3::config::Credentials::for_tests(),
        ))
        .http_client(replay.clone())
        .behavior_version(BehaviorVersion::latest())
        .build();
    let tm = aws_s3_transfer::Client::new(
        Config::builder()
            .s3_config(&shared)
            .runtime_config(RuntimeConfig::multi_thread_tokio())
            .build()
            .unwrap(),
    );
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("dl");
    let args = Args::parse_from([
        "cp",
        "--recursive",
        "s3://bucket/empty/",
        &format!("{}/", dest.display()),
        "--output",
        "json",
        "--output-dir",
        dir.path().to_str().unwrap(),
    ]);
    transfer(tm, &args, Direction::Download).await.unwrap();
    assert_eq!(replay.actual_requests().count(), 1);
    assert!(dir.path().join("iterations.json").exists());
    let document: Value = serde_json::from_slice(
        &fs::read(dir.path().join("engine-report.json"))
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        document["iterations"],
        serde_json::json!([{"iteration": 1, "reports": {}}])
    );
}
