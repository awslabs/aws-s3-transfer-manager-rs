/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Append uploads: request checks, the target read from HeadObject, and the PutObject fields
//! that send it.

use std::fmt;

use aws_sdk_s3::operation::head_object::builders::HeadObjectFluentBuilder;
use aws_sdk_s3::operation::put_object::builders::PutObjectFluentBuilder;

use crate::error::Error;
use crate::io::SizeHint;
use crate::model::ChecksumAlgorithm;
use crate::operation::checksum_members::ChecksumMembers;
use crate::operation::upload::UploadInput;
use crate::types::{BucketType, ChecksumStrategy};

/// The write offset, ETag and checksum algorithm an append's PutObject is sent with.
#[derive(Debug, Clone)]
pub(crate) struct AppendTarget {
    /// The object's size: where the append is written.
    pub(crate) write_offset_bytes: i64,
    /// The object's ETag, sent as `If-Match`. Unset for an object the append creates.
    pub(crate) e_tag: Option<String>,
    /// The object's checksum algorithm, which the append's checksum must use.
    pub(crate) checksum_algorithm: ChecksumAlgorithm,
}

/// Copy the fields of `UploadInput` that address the object to `HeadObjectFluentBuilder`, for
/// reading the target of an append upload.
pub(crate) fn copy_fields_to_head_object_request(
    upload_input: &UploadInput,
    head_object_builder: HeadObjectFluentBuilder,
) -> HeadObjectFluentBuilder {
    crate::sdk_v1::copy_upload_input_fields_to_head_object(upload_input, head_object_builder)
        .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled)
}

/// Sets the write offset, `If-Match` and checksum algorithm of `target` on `put_object_builder`.
pub(crate) fn apply_append_target(
    put_object_builder: PutObjectFluentBuilder,
    target: &AppendTarget,
) -> PutObjectFluentBuilder {
    put_object_builder
        .write_offset_bytes(target.write_offset_bytes)
        .set_if_match(target.e_tag.clone())
        .checksum_algorithm(crate::sdk_v1::checksum_algorithm_to_sdk(
            &target.checksum_algorithm,
        ))
}

/// An append upload the transfer cannot send as given.
#[derive(Debug)]
pub(crate) enum AppendViolation {
    /// `write_offset_bytes` is set without `append(true)`.
    OffsetWithoutAppend,
    /// The body is a `PartStream` or has no upper bound.
    BodyNotSinglePut,
    /// The bucket is not an S3 Express One Zone directory bucket.
    NotDirectoryBucket,
}

impl fmt::Display for AppendViolation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OffsetWithoutAppend => {
                write!(formatter, "write_offset_bytes requires append(true)")
            }
            Self::BodyNotSinglePut => write!(
                formatter,
                "an append upload is sent as one PutObject, so its body must have a known upper \
                 bound and must not be a PartStream"
            ),
            Self::NotDirectoryBucket => write!(
                formatter,
                "append is supported only for S3 Express One Zone directory buckets"
            ),
        }
    }
}

impl std::error::Error for AppendViolation {}

/// Checks that `upload_input` sets up an append correctly, and returns whether a HeadObject is
/// needed to read the target values it left unset. Always `Ok(false)` for an upload that is not
/// an append.
pub(crate) fn validate_append(
    upload_input: &UploadInput,
    size_hint: SizeHint,
    mpu_only: bool,
    bucket_type: BucketType,
) -> Result<bool, AppendViolation> {
    if !upload_input.append {
        return match upload_input.write_offset_bytes {
            Some(_) => Err(AppendViolation::OffsetWithoutAppend),
            None => Ok(false),
        };
    }
    // S3 rejects a write offset on a general purpose bucket, but an S3-compatible server may
    // ignore the header and replace the object, so the bucket type is checked here.
    if bucket_type != BucketType::Express {
        return Err(AppendViolation::NotDirectoryBucket);
    }
    if mpu_only || size_hint.upper().is_none() {
        return Err(AppendViolation::BodyNotSinglePut);
    }
    Ok(upload_input.write_offset_bytes.is_none()
        || upload_input.if_match.is_none()
        || upload_input.checksum_strategy.is_none())
}

/// Returns the append target from the request and HeadObject's `result`, filling the values the
/// request left unset from the object. A set value that differs from the object, or a non-zero
/// offset or an `If-Match` for a missing object, fails with `ErrorKind::InputInvalid`. A missing
/// object (`NotFound`) is otherwise created at offset 0 with no ETag.
pub(crate) fn append_target_from_head(
    request: &UploadInput,
    result: Result<aws_sdk_s3::operation::head_object::HeadObjectOutput, Error>,
) -> Result<AppendTarget, Error> {
    // The HeadObject request ID goes into input errors so the request can be traced.
    let (head, request_id) = match result {
        Ok(head) => {
            let head = crate::sdk_v1::object_metadata_from_head_object(&head);
            let request_id = head.request_id().map(str::to_owned);
            (Some(head), request_id)
        }
        Err(error) if error.code() == Some("NotFound") => {
            (None, error.request_id().map(str::to_owned))
        }
        Err(error) => return Err(error),
    };
    let request_id = request_id.as_deref().unwrap_or("unknown");
    let default_algorithm = || ChecksumStrategy::default().algorithm().clone();

    // The object's size, ETag and algorithm. A missing object has none of them; an existing one
    // without a stored checksum is treated as CRC64NVME.
    let (size, e_tag, algorithm) = match &head {
        Some(head) => (
            head.content_length().ok_or_else(|| {
                crate::error::invalid_service_response_ids(
                    "HeadObject",
                    head.request_id(),
                    head.extended_request_id(),
                    None,
                    "HeadObject response has no Content-Length",
                )
            })?,
            head.e_tag(),
            Some(
                head.stored_checksum()
                    .map_or_else(default_algorithm, |(algorithm, _)| algorithm),
            ),
        ),
        None => (0, None, None),
    };
    let requested = request
        .checksum_strategy()
        .map(|strategy| strategy.algorithm());

    let mismatch = |field: &str, set: &dyn std::fmt::Debug, found: &dyn std::fmt::Debug| {
        Err(crate::error::invalid_input(format!(
            "append {field} {set:?} does not match the object's {found:?} \
             (HeadObject request ID {request_id})"
        )))
    };
    let offset_mismatch = request
        .write_offset_bytes()
        .filter(|&offset| offset != size);
    let if_match_mismatch = request
        .if_match()
        .filter(|&if_match| e_tag != Some(if_match));
    if head.is_none() && (offset_mismatch.is_some() || if_match_mismatch.is_some()) {
        return Err(crate::error::invalid_input(format!(
            "append sets write_offset_bytes or if_match for an object that does not exist \
             (HeadObject request ID {request_id})"
        )));
    }
    if let Some(offset) = offset_mismatch {
        return mismatch("write_offset_bytes", &offset, &size);
    }
    if let Some(if_match) = if_match_mismatch {
        return mismatch("if_match", &if_match, &e_tag);
    }
    if let (Some(requested), Some(object)) = (requested, &algorithm) {
        if requested != object {
            return mismatch("checksum algorithm", requested, object);
        }
    }

    Ok(AppendTarget {
        write_offset_bytes: size,
        e_tag: e_tag.map(str::to_owned),
        checksum_algorithm: algorithm
            .or_else(|| requested.cloned())
            .unwrap_or_else(default_algorithm),
    })
}

#[cfg(test)]
pub(super) mod test_util {
    use aws_sdk_s3::operation::head_object::HeadObjectOutput;

    use crate::io::InputStream;
    use crate::operation::upload::UploadInput;

    /// A directory bucket name: append is accepted only for directory buckets.
    pub(crate) const APPEND_BUCKET: &str = "logs--use1-az4--x-s3";

    /// An append of `world` to `APPEND_BUCKET` with no target set.
    pub(crate) fn append_request() -> crate::operation::upload::UploadInputBuilder {
        UploadInput::builder()
            .bucket(APPEND_BUCKET)
            .key("app.log")
            .append(true)
            .body(InputStream::from(b"world".to_vec()))
    }

    /// HeadObject's answer for a `size`-byte object with ETag `e_tag` and a CRC32C checksum.
    pub(crate) fn head_object_output(size: i64, e_tag: &str) -> HeadObjectOutput {
        HeadObjectOutput::builder()
            .content_length(size)
            .e_tag(e_tag)
            .checksum_crc32_c("AAAAAA==")
            .build()
    }
}

#[cfg(test)]
mod tests {
    use super::test_util::{append_request, head_object_output};
    use super::*;
    use crate::io::InputStream;
    use crate::types::checksum::Crc32C;
    use aws_sdk_s3::operation::head_object::HeadObjectOutput;

    /// Which of the target values an append request sets.
    #[derive(Clone, Copy)]
    struct TargetSet {
        offset: bool,
        if_match: bool,
        algorithm: bool,
    }

    fn append_input(append: Option<bool>, target: TargetSet) -> UploadInput {
        let mut builder = UploadInput::builder()
            .bucket("logs--use1-az4--x-s3")
            .key("app.log")
            .body(InputStream::from(b"line\n".to_vec()))
            .set_append(append);
        if target.offset {
            builder = builder.write_offset_bytes(5);
        }
        if target.if_match {
            builder = builder.if_match("\"etag\"");
        }
        if target.algorithm {
            builder = builder.checksum_strategy(ChecksumStrategy::full_object(Crc32C));
        }
        builder.build().expect("valid upload input")
    }

    const NONE_SET: TargetSet = TargetSet {
        offset: false,
        if_match: false,
        algorithm: false,
    };
    const ALL_SET: TargetSet = TargetSet {
        offset: true,
        if_match: true,
        algorithm: true,
    };

    /// A HeadObject runs first exactly when an append leaves at least one of the offset, ETag and
    /// algorithm unset. A regression that sends HeadObject for a fully addressed append, or skips
    /// it for a partial one, flips one row.
    #[test]
    fn test_append_needs_head_object_unless_the_whole_target_is_set() {
        for offset in [false, true] {
            for if_match in [false, true] {
                for algorithm in [false, true] {
                    let target = TargetSet {
                        offset,
                        if_match,
                        algorithm,
                    };
                    let head_object_first = validate_append(
                        &append_input(Some(true), target),
                        SizeHint::exact(5),
                        false,
                        BucketType::Express,
                    )
                    .expect("a valid append");
                    assert_eq!(
                        head_object_first,
                        !(offset && if_match && algorithm),
                        "offset={offset} if_match={if_match} algorithm={algorithm}"
                    );
                }
            }
        }
    }

    /// An upload that is not an append never sends HeadObject, whatever its other inputs.
    #[test]
    fn test_non_append_upload_needs_no_head_object() {
        for append in [None, Some(false)] {
            let input = append_input(append, NONE_SET);
            assert!(
                !validate_append(&input, SizeHint::exact(5), false, BucketType::Standard)
                    .expect("a plain upload is valid")
            );
        }
    }

    /// A write offset makes S3 append, so setting one without `append(true)` is rejected rather
    /// than silently turning a plain upload into an append.
    #[test]
    fn test_write_offset_without_append_is_rejected() {
        let mut input = append_input(None, NONE_SET);
        input.write_offset_bytes = Some(5);
        assert!(matches!(
            validate_append(&input, SizeHint::exact(5), false, BucketType::Express),
            Err(AppendViolation::OffsetWithoutAppend)
        ));
    }

    /// An S3-compatible server may ignore the write offset and replace the object, so an append to
    /// a bucket that is not a directory bucket is rejected before any request.
    #[test]
    fn test_append_to_a_general_purpose_bucket_is_rejected() {
        assert!(matches!(
            validate_append(
                &append_input(Some(true), ALL_SET),
                SizeHint::exact(5),
                false,
                BucketType::Standard,
            ),
            Err(AppendViolation::NotDirectoryBucket)
        ));
    }

    /// An append is one PutObject: a body with a known upper bound is accepted; a body with no
    /// upper bound or a `PartStream` is rejected before any request.
    #[test]
    fn test_append_body_must_fit_one_put_object() {
        let input = append_input(Some(true), ALL_SET);
        let check =
            |size_hint, mpu_only| validate_append(&input, size_hint, mpu_only, BucketType::Express);
        assert!(check(SizeHint::exact(5), false).is_ok());
        assert!(matches!(
            check(SizeHint::default(), false),
            Err(AppendViolation::BodyNotSinglePut)
        ));
        assert!(matches!(
            check(SizeHint::exact(5), true),
            Err(AppendViolation::BodyNotSinglePut)
        ));
    }

    fn target_from(
        request: crate::operation::upload::UploadInputBuilder,
        head: Result<HeadObjectOutput, Error>,
    ) -> Result<AppendTarget, Error> {
        append_target_from_head(&request.build().expect("valid upload input"), head)
    }

    fn assert_input_invalid(result: Result<AppendTarget, Error>) {
        let error = result.expect_err("the request does not match the object");
        assert_eq!(error.kind(), &crate::error::ErrorKind::InputInvalid);
        assert_eq!(error.code(), None);
    }

    /// With no target set, the offset, `If-Match` and algorithm all come from HeadObject: the
    /// object's size, its ETag and the algorithm of its stored checksum.
    #[test]
    fn test_append_target_takes_unset_values_from_the_object() {
        let target = target_from(append_request(), Ok(head_object_output(5, "\"e1\"")))
            .expect("target resolves");
        assert_eq!(target.write_offset_bytes, 5);
        assert_eq!(target.e_tag.as_deref(), Some("\"e1\""));
        assert_eq!(target.checksum_algorithm, ChecksumAlgorithm::Crc32C);
    }

    /// A value the request set that matches the object is kept, and the rest are filled in.
    #[test]
    fn test_append_target_keeps_set_values_that_match_the_object() {
        let request = append_request().write_offset_bytes(5).checksum_strategy(
            crate::types::ChecksumStrategy::full_object(crate::types::checksum::Crc32C),
        );
        let target =
            target_from(request, Ok(head_object_output(5, "\"e1\""))).expect("target resolves");
        assert_eq!(target.write_offset_bytes, 5);
        assert_eq!(target.e_tag.as_deref(), Some("\"e1\""));
        assert_eq!(target.checksum_algorithm, ChecksumAlgorithm::Crc32C);
    }

    /// Each set value that differs from the object is an input error, raised before PutObject is
    /// sent, not an S3 error.
    #[test]
    fn test_append_target_rejects_each_set_value_that_differs_from_the_object() {
        let object = || Ok(head_object_output(5, "\"e1\""));
        assert_input_invalid(target_from(
            append_request().write_offset_bytes(4),
            object(),
        ));
        assert_input_invalid(target_from(append_request().if_match("\"e0\""), object()));
        assert_input_invalid(target_from(
            append_request().checksum_strategy(crate::types::ChecksumStrategy::full_object(
                crate::types::checksum::Crc32,
            )),
            object(),
        ));
    }

    /// A missing object is created by the append: offset 0, no `If-Match`, and the request's
    /// algorithm, or the transfer manager's default algorithm when the request sets none.
    #[test]
    fn test_append_target_for_a_missing_object_creates_it() {
        let missing = || Err(Error::test_service_error("NotFound"));
        let target = target_from(append_request(), missing()).expect("target resolves");
        assert_eq!(target.write_offset_bytes, 0);
        assert_eq!(target.e_tag, None);
        assert_eq!(
            &target.checksum_algorithm,
            crate::types::ChecksumStrategy::default().algorithm()
        );

        let request = append_request().checksum_strategy(
            crate::types::ChecksumStrategy::full_object(crate::types::checksum::Crc32C),
        );
        let target = target_from(request, missing()).expect("target resolves");
        assert_eq!(target.checksum_algorithm, ChecksumAlgorithm::Crc32C);
    }

    /// A request that expects an existing object, by a non-zero offset or an `If-Match`, fails
    /// as an input error when the object is missing, instead of creating it.
    #[test]
    fn test_append_target_for_a_missing_object_rejects_an_offset_or_etag() {
        let missing = || Err(Error::test_service_error("NotFound"));
        assert_input_invalid(target_from(
            append_request().write_offset_bytes(5),
            missing(),
        ));
        assert_input_invalid(target_from(append_request().if_match("\"e1\""), missing()));
    }

    /// A HeadObject response without `Content-Length` gives no offset to append at, so it fails
    /// instead of appending at offset 0 over an existing object.
    #[test]
    fn test_append_target_rejects_a_head_object_without_content_length() {
        let head = HeadObjectOutput::builder().e_tag("\"e1\"").build();
        let error = target_from(append_request(), Ok(head)).expect_err("no size to append at");
        assert_eq!(error.kind(), &crate::error::ErrorKind::ServiceError);
        assert_eq!(error.code(), None);
    }

    /// A HeadObject failure other than a missing object is returned unchanged.
    #[test]
    fn test_append_target_returns_other_head_object_errors_unchanged() {
        let error = target_from(
            append_request(),
            Err(Error::test_service_error("AccessDenied")),
        )
        .expect_err("HeadObject failed");
        assert_eq!(error.code(), Some("AccessDenied"));
    }
}
