/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

// Reached only by its own tests until the comparison wires it up.
#[allow(dead_code)] // TODO(sync): the comparison applies these rules to both sides
pub(crate) mod filter;
// Nothing outside this module's own tests calls it until the comparison lands.
#[allow(dead_code)] // TODO(sync): the comparison reads both sides through this
pub(crate) mod stream;

// Translating between local relative paths and S3 object keys.
//
// The directory operations and key-ordered comparison both come here, and they do not agree on what
// a prefix is: one names a span of keys to take off, the other names a place that holds entries.
// Both notions live here, and `strip_key_prefix` and `relative_key` are where they part.

use std::borrow::Cow;
use std::path::{Component, Path, PathBuf, MAIN_SEPARATOR, MAIN_SEPARATOR_STR};

use path_clean::PathClean;

use crate::error;

// S3 uses this delimiter when a caller sets none.
pub(crate) const DEFAULT_DELIMITER: &str = "/";

// `BucketRoot` names the place in a bucket that holds a sync run's keys. The run's keys are
// relative to that place, so each request puts the root back on before it names an object. A
// request that sent a relative key would reach for an object at the bucket's top level.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BucketRoot {
    bucket: String,
    root: String,
}

impl BucketRoot {
    pub(crate) fn new(bucket: impl Into<String>, prefix: Option<&str>) -> Self {
        Self {
            bucket: bucket.into(),
            root: stream::root_prefix(prefix).into_owned(),
        }
    }

    pub(crate) fn bucket(&self) -> &str {
        &self.bucket
    }

    // Return the object that a relative key names under this root.
    pub(crate) fn object_key(&self, key: &str) -> String {
        format!("{}{}", self.root, key)
    }
}

// Derive the S3 object key for a file at `relative_filename` inside the walk root.
//
// The key is formed by optionally prepending a prefix and substituting the
// path separator with a custom delimiter if one is configured. When the
// custom delimiter appears inside `relative_filename`, derivation fails with
// an invalid-input error.
pub(crate) fn derive_object_key<'a>(
    relative_filename: &'a str,
    object_key_prefix: Option<&str>,
    object_key_delimiter: Option<&str>,
) -> Result<Cow<'a, str>, error::Error> {
    if let Some(delim) = object_key_delimiter {
        if delim != DEFAULT_DELIMITER && relative_filename.contains(delim) {
            return Err(error::invalid_input(format!(
                "a custom delimiter `{delim}` should not appear in `{relative_filename}`"
            )));
        }
    }

    let delim = object_key_delimiter.unwrap_or(DEFAULT_DELIMITER);

    let relative_filename = if delim == MAIN_SEPARATOR_STR {
        Cow::Borrowed(relative_filename)
    } else {
        Cow::Owned(relative_filename.replace(MAIN_SEPARATOR, delim))
    };

    let object_key = if let Some(prefix) = object_key_prefix {
        if prefix.ends_with(delim) {
            Cow::Owned(format!("{prefix}{relative_filename}"))
        } else {
            Cow::Owned(format!("{prefix}{delim}{relative_filename}"))
        }
    } else {
        relative_filename
    };

    Ok(object_key)
}

// The part of `key` below `prefix`, for building a local path under a download's destination.
//
// A download of `s3://bucket/data` writes `data/a.txt` to `a.txt`, so the prefix here names a span
// of keys: it comes off any key that starts with those letters and holds a delimiter somewhere, so
// `data/z` becomes `z` and `datab/x` becomes `b/x`. A sync needs `relative_key`, which treats the
// prefix as a place, where `datab/x` is not under `data/` and has no relative key at all. The two
// also disagree on order: `data/z` sorts before `datab/x`, while `b/x` sorts before `z`.
pub(crate) fn strip_key_prefix<'a>(
    key: &'a str,
    prefix: Option<&str>,
    delimiter: Option<&str>,
) -> &'a str {
    let prefix = prefix.unwrap_or("");
    let delim = delimiter.unwrap_or(DEFAULT_DELIMITER);

    if key.is_empty() || prefix.is_empty() || !key.starts_with(prefix) || !key.contains(delim) {
        return key;
    }

    let stripped = &key[prefix.len()..];

    if prefix.ends_with(delim) || !stripped.starts_with(delim) {
        return stripped;
    }

    // By the delimiter's own length. A delimiter is caller-supplied and arbitrary, so one byte is
    // right only for a single-byte one: two bytes leave half of it on the key, and slicing inside a
    // multi-byte character panics.
    &stripped[delim.len()..]
}

// `key` with the bucket's delimiter swapped for the platform's path separator, so a key becomes a
// relative path.
//
//     ("a|b|c.txt", Some("|"), "/")   ->  "a/b/c.txt"
//     ("a/b/c.txt", Some("/"), "/")   ->  "a/b/c.txt"    borrowed, the two agree
//     ("a/b/c.txt", None,      "/")   ->  "a/b/c.txt"    borrowed, no delimiter configured
//     ("a/b/c.txt", Some("/"), "\\")  ->  "a\\b\\c.txt"   Windows
//
// Only a caller-configured delimiter that differs from the separator allocates, so every key on
// Unix with the default delimiter is borrowed.
pub(crate) fn replace_delim<'a>(
    key: &'a str,
    delimiter: Option<&str>,
    path_separator: &str,
) -> Cow<'a, str> {
    match delimiter {
        Some(delim) if delim != path_separator => {
            let replaced = key.replace(delim, path_separator);
            Cow::Owned(replaced)
        }
        _ => Cow::Borrowed(key),
    }
}

// Turn an S3 key into a checked path below the destination root.
//
// TODO(sync): Path cleaning and filesystem case folding can map different keys to one local path. A
// collision must follow the failure policy.
pub(crate) fn local_key_path(
    root_dir: &Path,
    key: &str,
    prefix: Option<&str>,
    delimiter: Option<&str>,
) -> Result<PathBuf, crate::error::Error> {
    let stripped = strip_key_prefix(key, prefix, delimiter);
    let relative_path = replace_delim(stripped, delimiter, std::path::MAIN_SEPARATOR_STR);

    let local_path = root_dir.join(relative_path.as_ref()).clean();
    validate_path(root_dir, &local_path, key)?;

    Ok(local_path)
}

// Return the file a relative key names below `root`, or refuse the key. The path must stay below
// the root, and it must still spell the key after path cleaning. Cleaning turns `a//b` and
// `a/./b` into `a/b`, so either key would act on the file of the key `a/b`. A key ending in the
// delimiter, such as `photos/2019/`, names a directory. Its path names the file of the key
// `photos/2019`.
//
// Only the key is cleaned. The root stays as spelled, so the system resolves the root the same way
// for the walk and for this path. Cleaning `data/via/..` would drop `via/..`, even when `via` is a
// link.
//
// Sync uses this function. `download_objects` keeps `local_key_path`.
pub(crate) fn local_path_strict(root: &Path, key: &str) -> Result<PathBuf, error::Error> {
    if key.ends_with(DEFAULT_DELIMITER) {
        return Err(error::Error::new(
            error::ErrorKind::InputInvalid,
            format!("the key '{key}' names a place rather than a file"),
        ));
    }
    let rest = local_key_path(Path::new("."), key, None, None)?;
    let spelled = rest
        .to_str()
        .is_some_and(|rest| rest == key.replace(DEFAULT_DELIMITER, MAIN_SEPARATOR_STR));
    if !spelled {
        return Err(error::Error::new(
            error::ErrorKind::InputInvalid,
            format!("the key '{key}' names the file of a different key"),
        ));
    }
    Ok(root.join(rest))
}

// Return the part of `path` below `root`. The root itself and paths outside the root return `None`.
//
// `local_key_path` already cleans the derived path. Callers pass the root as written, so this
// function cleans the root too.
//
// A normal first component admits the path. `.` and `..` components, roots, and drive prefixes stay
// outside the root.
pub(crate) fn below_root<'p>(root: &Path, path: &'p Path) -> Option<&'p Path> {
    let root = root.clean();
    let rest = if root == Path::new(".") {
        path
    } else {
        path.strip_prefix(root).ok()?
    };
    matches!(rest.components().next(), Some(Component::Normal(_))).then_some(rest)
}

fn validate_path(root_dir: &Path, local_path: &Path, key: &str) -> Result<(), crate::error::Error> {
    if below_root(root_dir, local_path).is_none() {
        return Err(error::Error::new(
            error::ErrorKind::InputInvalid,
            format!(
                "Unable to download key: '{key}', its relative path resolves \
                 outside the target destination directory"
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_root_written_the_long_way_round_still_holds_its_keys() {
        for root in ["/tmp/./root", "/tmp/other/../root", "/tmp/root/"] {
            assert_eq!(
                local_key_path(Path::new(root), "a/b", None, None)
                    .unwrap_or_else(|e| panic!("root {root:?} rejected a key inside it: {e}")),
                Path::new("/tmp/root/a/b"),
            );
        }
    }

    #[test]
    fn the_working_directory_holds_its_keys() {
        for root in [".", "./", "./."] {
            assert_eq!(
                local_key_path(Path::new(root), "a.txt", None, None)
                    .unwrap_or_else(|e| panic!("root {root:?} rejected a key inside it: {e}")),
                Path::new("a.txt"),
            );
            assert_eq!(
                local_key_path(Path::new(root), "nested/b.txt", None, None)
                    .unwrap_or_else(|e| panic!("root {root:?} rejected a nested key: {e}")),
                Path::new("nested/b.txt"),
            );
        }
        assert!(local_key_path(Path::new("."), "../escape.txt", None, None).is_err());
    }

    #[test]
    fn a_key_that_names_an_absolute_path_escapes_the_working_directory() {
        for key in [
            "/etc/passwd",
            "/tmp/elsewhere.txt",
            "//double/slash",
            "/",
            "/nested/under/root.txt",
        ] {
            let got = local_key_path(Path::new("."), key, None, None);
            assert!(
                got.is_err(),
                "key {key:?} resolved to {:?}, outside the working directory",
                got.ok(),
            );
        }
    }

    #[test]
    fn a_key_that_names_an_absolute_path_escapes_a_named_root() {
        for root in ["/tmp/root", "relative/root"] {
            let got = local_key_path(Path::new(root), "/etc/passwd", None, None);
            assert!(
                got.is_err(),
                "root {root:?} accepted an absolute key, resolving it to {:?}",
                got.ok(),
            );
        }
    }

    #[test]
    fn a_key_resolving_to_the_root_itself_has_no_local_path() {
        let root = Path::new("/tmp/root");
        for key in [".", "a/..", "./.", "a/b/../.."] {
            assert!(
                local_key_path(root, key, None, None).is_err(),
                "key {key:?} resolved to the root itself and was accepted"
            );
        }
        assert_eq!(
            local_key_path(root, "a/../b", None, None).expect("inside the root"),
            Path::new("/tmp/root/b")
        );
    }

    use super::*;

    #[test]
    fn a_bucket_root_puts_its_place_back_on_each_key() {
        assert_eq!(BucketRoot::new("b", None).object_key("a.txt"), "a.txt");
        assert_eq!(
            BucketRoot::new("b", Some("data")).object_key("a.txt"),
            "data/a.txt"
        );
        assert_eq!(
            BucketRoot::new("b", Some("data/")).object_key("a.txt"),
            "data/a.txt"
        );
        assert_eq!(BucketRoot::new("b", Some("data")).bucket(), "b");
    }

    #[test]
    fn a_key_naming_a_place_still_derives_a_path() {
        assert_eq!(
            local_key_path(Path::new("/tmp/root"), "photos/2019/", None, None)
                .expect("a key naming a place"),
            Path::new("/tmp/root/photos/2019")
        );
    }

    #[test]
    fn test_strip_key_prefix() {
        let cases: &[(&str, Option<&str>, Option<&str>, &str)] = &[
            ("no-delim", None, None, "no-delim"),
            ("no-delim", Some(""), None, "no-delim"),
            (
                "delim/with/separator",
                Some(""),
                None,
                "delim/with/separator",
            ),
            ("", Some("no-delim"), None, ""),
            ("no-delim", Some("no-delim"), None, "no-delim"),
            ("delim/", Some("delim"), None, ""),
            ("not-in-key", Some("prefix"), None, "not-in-key"),
            // A prefix here names a span of keys, so it comes off a key that merely starts with
            // those letters. A sync cannot use this, which is why `relative_key` exists.
            ("datab/x", Some("data"), None, "b/x"),
            // And a key with no delimiter anywhere keeps its whole name.
            ("datafile", Some("data"), None, "datafile"),
            ("notes/2021/1.txt", Some("notes/2021"), None, "1.txt"),
            ("notes/2021/1.txt", Some("notes/2021/"), None, "1.txt"),
            (
                "top-level/sub-folder/1.txt",
                Some("top-"),
                None,
                "level/sub-folder/1.txt",
            ),
            (
                "someInnerFolder/another/file1.txt",
                Some("someInner"),
                None,
                "Folder/another/file1.txt",
            ),
            (
                "someInnerF/another/file1.txt",
                Some("someInner"),
                None,
                "F/another/file1.txt",
            ),
            (
                "someInner/another/file1.txt",
                Some("someInner"),
                None,
                "another/file1.txt",
            ),
            (
                "someInner/another/file1.txt",
                Some("someInner/a"),
                None,
                "nother/file1.txt",
            ),
        ];
        for (key, prefix, delim, expected) in cases {
            let actual = strip_key_prefix(key, *prefix, *delim);
            assert_eq!(
                *expected, actual,
                "key={key:?} prefix={prefix:?} delim={delim:?}"
            );
        }
    }

    // FR-Root-4 lets a caller write the root with or without its trailing delimiter, so the prefix
    // reaching here often does not end in one — which is the only shape that gets as far as taking
    // the delimiter off. The sibling test below always passes a prefix that ends in it, so it
    // returns early and never exercises this.
    #[test]
    fn a_prefix_without_its_delimiter_still_strips_one_delimiter() {
        for delim in ["/", "//", "\\", "|", "delim", "§"] {
            let key = format!("notes{delim}2021{delim}1.txt");
            let expected = format!("2021{delim}1.txt");
            assert_eq!(
                strip_key_prefix(&key, Some("notes"), Some(delim)),
                expected,
                "delim={delim:?}"
            );
        }
    }

    #[test]
    fn test_strip_key_prefix_delims() {
        for delim in ["/", "//", "\\", "|", "delim"] {
            let prefix = format!("notes{delim}2021{delim}");
            let key = format!("notes{delim}2021{delim}1.txt");
            let actual = strip_key_prefix(&key, Some(&prefix), Some(delim));
            assert_eq!("1.txt", actual, "delim={delim:?}");
        }
    }

    #[test]
    fn a_root_spelled_with_or_without_a_trailing_separator_gives_the_same_key() {
        // `s3://bucket/notes` and `s3://bucket/notes/` name the same place, so both
        // spellings have to reduce to the same relative key. If they did not, the two
        // sides being compared would disagree about which entries pair up, and every
        // entry would look either missing or extra.
        assert_eq!(
            strip_key_prefix("notes/2021/1.txt", Some("notes/2021"), None),
            strip_key_prefix("notes/2021/1.txt", Some("notes/2021/"), None),
        );
        assert_eq!(
            "1.txt",
            strip_key_prefix("notes/2021/1.txt", Some("notes/2021"), None)
        );

        // Same for the prefix a local file's key is built with.
        assert_eq!(
            derive_object_key("2023/Jan/1.png", Some("foobar"), None).unwrap(),
            derive_object_key("2023/Jan/1.png", Some("foobar/"), None).unwrap(),
        );
        assert_eq!(
            "foobar/2023/Jan/1.png",
            derive_object_key("2023/Jan/1.png", Some("foobar"), None).unwrap()
        );
    }

    #[cfg(target_family = "unix")]
    #[test]
    fn test_derive_object_key() {
        assert_eq!(
            "2023/Jan/1.png",
            derive_object_key("2023/Jan/1.png", None, None).unwrap()
        );
        assert_eq!(
            "foobar/2023/Jan/1.png",
            derive_object_key("2023/Jan/1.png", Some("foobar"), None).unwrap()
        );
        assert_eq!(
            "foobar/2023/Jan/1.png",
            derive_object_key("2023/Jan/1.png", Some("foobar/"), None).unwrap()
        );
        assert_eq!(
            "2023-Jan-1.png",
            derive_object_key("2023/Jan/1.png", None, Some("-")).unwrap()
        );
        assert_eq!(
            "foobar-2023-Jan-1.png",
            derive_object_key("2023/Jan/1.png", Some("foobar"), Some("-")).unwrap()
        );
        assert_eq!(
            "foobar-2023-Jan-1.png",
            derive_object_key("2023/Jan/1.png", Some("foobar-"), Some("-")).unwrap()
        );
        assert_eq!(
            "foobar--2023-Jan-1.png",
            derive_object_key("2023/Jan/1.png", Some("foobar--"), Some("-")).unwrap()
        );
        assert_eq!(
            "2023/MYLONGDELIMJan/MYLONGDELIM1.png",
            derive_object_key("2023/Jan/1.png", None, Some("/MYLONGDELIM")).unwrap()
        );
        {
            use std::error::Error as _;
            let err = derive_object_key("2023/Jan-1.png", None, Some("-"))
                .err()
                .unwrap();
            assert_eq!(
                "a custom delimiter `-` should not appear in `2023/Jan-1.png`",
                format!("{}", err.source().unwrap())
            );
        }

        // Should not replace the path separator in prefix with a custom delimiter
        assert_eq!(
            "foo/bar-2023-Jan-1.png",
            derive_object_key("2023/Jan/1.png", Some("foo/bar"), Some("-")).unwrap()
        );

        // Should not fail if the user specifies the default delimiter as a custom delimiter
        assert_eq!(
            "2023/Jan/1.png",
            derive_object_key("2023/Jan/1.png", None, Some(DEFAULT_DELIMITER)).unwrap()
        );
    }

    #[cfg(target_family = "windows")]
    #[test]
    fn test_derive_object_key() {
        assert_eq!(
            "2023/Jan/1.png",
            derive_object_key("2023\\Jan\\1.png", None, None).unwrap()
        );
    }
}
