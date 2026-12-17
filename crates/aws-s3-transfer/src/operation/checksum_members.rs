/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! [`ChecksumMembers`]: the S3 checksum members of a response, read in one order.

use crate::model::ChecksumAlgorithm;

/// The order [`ChecksumMembers::stored_checksum`] checks algorithms in: SDK validation priority
/// (CRC64NVME, CRC32C, CRC32, SHA-1, SHA-256), then the algorithms the SDK does not validate.
const STORED_CHECKSUM_ORDER: [ChecksumAlgorithm; 10] = [
    ChecksumAlgorithm::Crc64Nvme,
    ChecksumAlgorithm::Crc32C,
    ChecksumAlgorithm::Crc32,
    ChecksumAlgorithm::Sha1,
    ChecksumAlgorithm::Sha256,
    ChecksumAlgorithm::Sha512,
    ChecksumAlgorithm::Md5,
    ChecksumAlgorithm::Xxhash64,
    ChecksumAlgorithm::Xxhash3,
    ChecksumAlgorithm::Xxhash128,
];

/// Metadata with one S3 checksum member per algorithm, such as a HeadObject or PutObject
/// response.
pub(crate) trait ChecksumMembers {
    /// The value of the checksum member for `algorithm`, if present.
    fn checksum_value(&self, algorithm: &ChecksumAlgorithm) -> Option<&str>;

    /// Returns the first checksum member present, in [`STORED_CHECKSUM_ORDER`], and its algorithm.
    /// The value is not decoded or validated.
    fn stored_checksum(&self) -> Option<(ChecksumAlgorithm, &str)> {
        STORED_CHECKSUM_ORDER.into_iter().find_map(|algorithm| {
            self.checksum_value(&algorithm)
                .map(|value| (algorithm, value))
        })
    }
}

macro_rules! checksum_members {
    ($ty:ty) => {
        impl ChecksumMembers for $ty {
            fn checksum_value(&self, algorithm: &ChecksumAlgorithm) -> Option<&str> {
                match algorithm {
                    ChecksumAlgorithm::Crc32 => self.checksum_crc32.as_deref(),
                    ChecksumAlgorithm::Crc32C => self.checksum_crc32_c.as_deref(),
                    ChecksumAlgorithm::Crc64Nvme => self.checksum_crc64_nvme.as_deref(),
                    ChecksumAlgorithm::Md5 => self.checksum_md5.as_deref(),
                    ChecksumAlgorithm::Sha1 => self.checksum_sha1.as_deref(),
                    ChecksumAlgorithm::Sha256 => self.checksum_sha256.as_deref(),
                    ChecksumAlgorithm::Sha512 => self.checksum_sha512.as_deref(),
                    ChecksumAlgorithm::Xxhash128 => self.checksum_xxhash128.as_deref(),
                    ChecksumAlgorithm::Xxhash3 => self.checksum_xxhash3.as_deref(),
                    ChecksumAlgorithm::Xxhash64 => self.checksum_xxhash64.as_deref(),
                    _ => None,
                }
            }
        }
    };
}

checksum_members!(crate::model::ObjectMetadata);
checksum_members!(aws_sdk_s3::operation::put_object::PutObjectOutput);
