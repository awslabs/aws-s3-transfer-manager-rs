/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::fs::Metadata;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use same_file::Handle;

use super::error::{WalkError, WalkErrorKind};
use crate::io::fs::{special_file_type, FileType};

/// A directory queued for traversal, carrying the chain of ancestor directories
/// needed for per-path symlink cycle detection.
struct PendingDir {
    path: PathBuf,
    depth: usize,
    /// All directories on the path from the walk root to (and including) this
    /// directory's parent. Used to detect cycles: before entering a symlinked
    /// directory, we check whether its target appears in this chain.
    ancestor_handles: Vec<Arc<Ancestor>>,
}

// One directory on a descent path. Its handle is opened the first time a link to a directory asks
// for it, so a tree without such links opens none. Children share the `Arc`, so each directory opens
// at most one handle.
struct Ancestor {
    path: PathBuf,
    handle: std::sync::OnceLock<Option<Handle>>,
}

impl Ancestor {
    fn lazy(path: PathBuf) -> Self {
        Self {
            path,
            handle: std::sync::OnceLock::new(),
        }
    }

    // Whether this directory is the one `target` names. A directory whose handle cannot be opened
    // matches nothing: the walk cannot read it either, so a link to it reaches no entries.
    fn is(&self, target: &Handle) -> bool {
        self.handle
            .get_or_init(|| Handle::from_path(&self.path).ok())
            .as_ref()
            .is_some_and(|handle| handle == target)
    }
}

// Result of reading a single directory: its entries in emission order, plus any
// non-fatal errors from reading them.
struct ReadDirResult {
    // Files and subdirectories interleaved, in emission order.
    children: Vec<Child>,
    // Non-fatal errors encountered reading individual entries.
    errors: Vec<WalkError>,
    // The read records every link it followed to a directory or a regular file.
    followed: Vec<FollowedLink>,
}

// How the walk is positioned. Which traversal a walk uses follows from its `SortOrder`: ordering
// the whole walk needs depth-first, and the other two orders are breadth-first.
enum Cursor {
    // Files of a directory are emitted before descending. Subdirectories wait
    // in a queue, which is what makes them claimable.
    Breadth {
        pending_dirs: VecDeque<PendingDir>,
        ready_files: VecDeque<FsEntry>,
    },
    // Depth-first, so a subtree is descended at the position where it sorts rather than after
    // its parent's files. Each frame is a partially consumed directory.
    Depth {
        stack: Vec<VecDeque<Child>>,
    },
}

// One entry of a directory: a file to yield, or a subdirectory to descend
// into. Kept in a single list so sorting interleaves them, which is what
// lets a nested key be emitted between two sibling files.
enum Child {
    File(FsEntry),
    Dir(PendingDir),
}

impl Child {
    // Only `SortOrder::WithinDirectory` sorts by path, so this follows that variant behind the
    // feature rather than sitting unused in a shipped build.
    #[cfg(any(test, feature = "test-util"))]
    fn path(&self) -> &Path {
        match self {
            Child::File(e) => &e.path,
            Child::Dir(d) => &d.path,
        }
    }

    // Name bytes plus whether this is a directory, for `cmp_key_form`.
    fn sort_name(&self) -> (&[u8], bool) {
        match self {
            Child::File(e) => (name_bytes(&e.path), false),
            Child::Dir(d) => (name_bytes(&d.path), true),
        }
    }
}

fn name_bytes(path: &Path) -> &[u8] {
    path.file_name()
        .map(|n| n.as_encoded_bytes())
        .unwrap_or(b"")
}

// A directory that could not be opened. At the walk root this is fatal, since nothing can be
// enumerated; deeper it is not, but it stays distinct from entry-level failures so a consumer can
// tell that a subtree went unenumerated.
//
// Opening is in the name because the root case turns on it. A directory whose read fails partway
// through has already handed out names, and calling that fatal ends a run that was working — so
// that site reports a lost range at every depth and does not come here.
// A single entry that could not be read. Never fatal: one name failing says nothing about the rest
// of the walk, and a fatal kind here discards every entry already read.
//
// `ENOTDIR` is the reason this exists. It means a component of the path stopped being a directory,
// so the failure is not about this name at all — the directory holding it can no longer be
// enumerated, which is a lost range under the parent rather than one key under this name.
fn entry_error_kind(e: &std::io::Error) -> WalkErrorKind {
    match WalkError::classify_io(e) {
        WalkErrorKind::NotADirectory => WalkErrorKind::DirectoryUnreadable,
        other => other,
    }
}

fn dir_open_error_kind(e: &std::io::Error, depth: usize) -> WalkErrorKind {
    if depth == 0 {
        match WalkError::classify_io(e) {
            WalkErrorKind::NotADirectory => WalkErrorKind::NotADirectory,
            _ => WalkErrorKind::SourceUnreadable,
        }
    } else {
        WalkErrorKind::DirectoryUnreadable
    }
}

// Order two children as `ListObjectsV2` orders the keys they produce: a
// directory sorts as if its name ended in '/' (0x2F), so `a.txt` precedes
// `a/c`. Names within a directory never contain '/', so one trailing byte
// decides it.
fn cmp_key_form(a: &Child, b: &Child) -> Ordering {
    let (an, ad) = a.sort_name();
    let (bn, bd) = b.sort_name();
    let n = an.len().min(bn.len());
    match an[..n].cmp(&bn[..n]) {
        Ordering::Equal => {
            let at = an.get(n).copied().or(ad.then_some(b'/'));
            let bt = bn.get(n).copied().or(bd.then_some(b'/'));
            at.cmp(&bt)
        }
        ord => ord,
    }
}

// `PathFiltered` records what the path filter did to an entry's own name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PathFiltered {
    Kept,
    // The walk yields an excluded entry for a link only. A consumer that reads absence from the
    // stream then learns that the link hides the keys under its name.
    Excluded,
}

// `FollowedLink` records a symlink the walk followed, by what the link points at. When the target
// sits inside the root, each file the link reaches arrives under two paths.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FollowedLink {
    Directory(PathBuf),
    File(PathBuf),
}

/// One thing a filesystem walk found.
///
/// Carries the absolute path, the path relative to the walk root, what the filesystem said is
/// there, whether a symlink was resolved to reach it, and the metadata if any was read.
///
/// A walk yields regular files, and whatever else it was asked to report: a socket, a symlink it
/// left alone. Directories are traversed and not yielded, so a consumer sees the files under one
/// and never the one itself.
#[derive(Debug)]
pub struct FsEntry {
    path: PathBuf,
    file_type: FileType,
    // True when the walk arrived here through a symlink it resolved, so this describes what the
    // link points at. False for a path reached directly, and for a link left alone — which
    // `file_type` reports as `Symlink`. A `Symlink` entry with this set is a link the walk followed
    // into a directory: the walk yields the link's own name, and descends into it as well.
    followed_symlink: bool,
    path_filtered: PathFiltered,
    // The walk root, shared by every entry it produces. `relative_path` is a suffix of
    // `path`, so storing it separately would put a second copy of the whole path in
    // memory for every entry held — and a key-ordered walk holds the unconsumed
    // children of every directory on its descent path at once.
    root: Arc<Path>,
    metadata: Option<Metadata>,
}

impl FsEntry {
    pub(crate) fn path_filtered(&self) -> PathFiltered {
        self.path_filtered
    }

    /// Absolute path to the file on the local filesystem.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Path of the file relative to the walk root.
    ///
    /// For a walk rooted at `/src/foo` that discovers `/src/foo/a/b.txt`,
    /// the relative path is `a/b.txt`. Useful for deriving destination keys
    /// for uploads.
    pub fn relative_path(&self) -> &Path {
        self.path.strip_prefix(&self.root).unwrap_or(&self.path)
    }

    /// What the filesystem said is here.
    pub fn file_type(&self) -> FileType {
        self.file_type
    }

    /// Whether the walk arrived here through a symlink it resolved.
    pub fn followed_symlink(&self) -> bool {
        self.followed_symlink
    }

    /// File metadata, when the walk read any.
    ///
    /// `None` when nothing was read here: a symlink left alone, or a path the filesystem
    /// refused to describe. When the entry came of following a symlink, this describes what the
    /// link points at.
    pub fn metadata(&self) -> Option<&Metadata> {
        self.metadata.as_ref()
    }
}

type FilterFn = Arc<dyn Fn(&FsEntry) -> bool + Send + Sync>;
// Consulted with a path relative to the root, before any metadata is read.
type PathFilterFn = Arc<dyn Fn(&Path) -> bool + Send + Sync>;

/// How a walk orders the entries it produces.
///
/// The default is [`Native`](SortOrder::Native).
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SortOrder {
    /// Whatever order the filesystem gave, which is not guaranteed to be stable between runs.
    #[default]
    Native,

    /// Each directory's entries ordered among themselves, lexicographically by path.
    ///
    /// The traversal stays breadth-first, so a directory's files come out before its
    /// subdirectories are descended, and entries are not ordered against entries elsewhere in
    /// the tree. [`try_claim_subtree`](FsWalk::try_claim_subtree) stays available, and claims come
    /// in the same order every run — which is the only thing this order is for, so it sits behind
    /// the `test-util` feature instead of shipping.
    #[cfg(any(test, feature = "test-util"))]
    WithinDirectory,

    /// Every entry ordered against every other, lexicographically by the key it would produce.
    ///
    /// A directory is compared as if its name ended in `/`, which is what places `a.txt` before
    /// `a/c`: `a.` sorts before `a/`. Note that this is not the order of the paths themselves,
    /// where `a` would sort before `a.txt`.
    ///
    /// A merge against a bucket listing needs this, since it reads "absent from the other side"
    /// from position alone. General-purpose buckets list keys this way.
    ///
    /// Two costs come with it. [`try_claim_subtree`](FsWalk::try_claim_subtree) is unavailable,
    /// because ordered emission has to descend before it can know what comes next. And
    /// time-to-first-entry grows, because subtrees sorting ahead of a sibling file must be read
    /// first.
    WholeWalk,
}

/// Configuration for walking a local directory tree.
///
/// Describes what to look for and how (depth, symlink policy, sorting,
/// filtering). The walk root is supplied separately via [`FsWalkContext`]
/// when starting a walk.
///
/// Use [`FsWalker::builder`] to construct an instance.
///
/// # Traversal model
///
/// The walker reads one directory at a time, and which order it emits in decides how the rest is
/// held: [`SortOrder::Native`] queues subdirectories for later reads, while
/// [`SortOrder::WholeWalk`] keeps the directories of the current descent path open so a subtree can
/// be emitted where it sorts.
///
/// Regular files always produce an [`FsEntry`]. A socket, FIFO, device or symlink left unfollowed
/// produces one too when the walker is asked for them, so a consumer can see that the name is
/// taken. Directories are traversed and never yielded, so a consumer sees the files under one and
/// never the one itself.
///
/// # Symlink cycle handling
///
/// When `follow_symlinks` is enabled, the walker detects symlink cycles
/// by tracking the chain of directories on the current descent path. A
/// symlink whose target resolves to a directory already on that path
/// (including the current directory itself) is reported as a non-fatal
/// error with kind `SymlinkCycle` and the walk continues without entering
/// the cyclic link.
///
/// Non-cyclic duplicate symlinks (two different symlinks pointing to the
/// same target) are not deduplicated. Both are followed and the target's
/// content is yielded twice. If deduplication is desired, apply it at a
/// higher layer.
///
/// # Cloning
///
/// `FsWalker` is cheap to clone: all configuration fields are small values
/// and the optional filter is stored as `Arc<dyn Fn>`. Clone a configured
/// walker to reuse it across multiple operations without re-specifying the
/// configuration.
// TODO(walker): `dir_filter: Option<Box<dyn Fn(&FsEntry) -> bool>>` — subtree
//   prune predicate. Biggest perf improvement for bulk ops on trees with large
//   excluded subtrees (.git/, node_modules/).
// TODO(walker): `min_depth: usize` — skip entries above this depth.
// TODO(walker): `use_gitignore: bool` — integrate the `ignore` crate for
//   opt-in .gitignore support.
// TODO(walker): `normalize_unicode: Option<NormalizationForm>` — NFC/NFD
//   normalization of filenames before deriving relative paths / S3 keys.
// TODO(walker): `same_file_system: bool` — refuse to cross filesystem
//   boundaries during recursion.
#[derive(Clone)]
pub struct FsWalker {
    follow_symlinks: bool,
    max_depth: usize,
    sort_order: SortOrder,
    include_special_files: bool,
    canonicalize_root: bool,
    root_as_named: bool,
    links_only: bool,
    filter: Option<FilterFn>,
    path_filter: Option<PathFilterFn>,
}

impl std::fmt::Debug for FsWalker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FsWalker")
            .field("follow_symlinks", &self.follow_symlinks)
            .field("max_depth", &self.max_depth)
            .field("sort_order", &self.sort_order)
            .field("canonicalize_root", &self.canonicalize_root)
            .finish()
    }
}

impl FsWalker {
    /// Create a builder for configuring an `FsWalker`.
    #[must_use]
    pub fn builder() -> FsWalkerBuilder {
        FsWalkerBuilder::default()
    }

    /// Start a walk with the given execution context.
    ///
    /// Returns an [`FsWalk`] that yields file entries via
    /// [`next`](FsWalk::next). The walk begins by validating the root
    /// directory from the context; invalid roots produce a fatal error
    /// on the first call to `next`.
    #[must_use]
    pub fn walk(self, ctx: FsWalkContext) -> FsWalk {
        let mut root = ctx.root;
        let mut pending_errors = VecDeque::new();
        let mut done = false;

        if self.canonicalize_root {
            match std::fs::canonicalize(&root) {
                Ok(canonical) => root = canonical,
                Err(e) => {
                    pending_errors.push_back(WalkError::new(
                        Some(root.clone()),
                        WalkErrorKind::SourceUnreadable,
                        Box::new(e),
                    ));
                    done = true;
                }
            }
        } else if self.root_as_named {
            // A root that is a link to nothing exists, and it is no directory. Asking with
            // `lstat` keeps it from reading as a directory nobody has created yet.
            let is_link =
                std::fs::symlink_metadata(&root).is_ok_and(|md| md.file_type().is_symlink());
            if is_link
                && std::fs::metadata(&root).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
            {
                pending_errors.push_back(WalkError::new(
                    Some(root.clone()),
                    WalkErrorKind::NotADirectory,
                    Box::from("the root is a link that points at nothing"),
                ));
                done = true;
            }
        } else if !self.follow_symlinks {
            match std::fs::symlink_metadata(&root) {
                Ok(md) if md.file_type().is_symlink() => {
                    pending_errors.push_back(WalkError::new(
                        Some(root.clone()),
                        WalkErrorKind::NotADirectory,
                        Box::from("source root is a symlink; enable follow_symlinks or canonicalize_root to walk through it"),
                    ));
                    done = true;
                }
                Ok(_) => {}
                Err(_) => {
                    // Root doesn't exist / isn't accessible; let the first
                    // directory read report the fatal error.
                }
            }
        }

        // A link to a directory that holds the root would walk the root again, and the files beside
        // it too. The loop check reads the descent path, so the directories above the root join it.
        let ancestor_handles = if self.root_as_named && self.follow_symlinks && !done {
            above_root(&root)
        } else {
            Vec::new()
        };
        let root_dir = PendingDir {
            path: root.clone(),
            depth: 0,
            ancestor_handles,
        };
        // Matched over every order rather than tested against one, so an order added later has to
        // say which traversal it needs instead of silently taking the breadth-first one.
        let cursor = match self.sort_order {
            SortOrder::WholeWalk if done => Cursor::Depth { stack: Vec::new() },
            SortOrder::WholeWalk => Cursor::Depth {
                stack: vec![VecDeque::from([Child::Dir(root_dir)])],
            },
            SortOrder::Native if done => Cursor::Breadth {
                pending_dirs: VecDeque::new(),
                ready_files: VecDeque::new(),
            },
            #[cfg(any(test, feature = "test-util"))]
            SortOrder::WithinDirectory if done => Cursor::Breadth {
                pending_dirs: VecDeque::new(),
                ready_files: VecDeque::new(),
            },
            SortOrder::Native => Cursor::Breadth {
                pending_dirs: VecDeque::from([root_dir]),
                ready_files: VecDeque::new(),
            },
            #[cfg(any(test, feature = "test-util"))]
            SortOrder::WithinDirectory => Cursor::Breadth {
                pending_dirs: VecDeque::from([root_dir]),
                ready_files: VecDeque::new(),
            },
        };

        tracing::debug!(
            ?root,
            follow_symlinks = self.follow_symlinks,
            max_depth = self.max_depth,
            sort_order = ?self.sort_order,
            "fs walk started",
        );

        let root: Arc<Path> = root.into();

        FsWalk {
            config: Arc::new(self),
            root,
            cursor,
            pending_errors,
            done,
            followed: Vec::new(),
        }
    }
}

/// Builder for [`FsWalker`].
///
/// All fields have sensible defaults: non-recursive, symlinks not followed,
/// unsorted, no filter, `canonicalize_root` disabled.
#[derive(Clone, Default)]
pub struct FsWalkerBuilder {
    follow_symlinks: bool,
    max_depth: usize,
    sort_order: SortOrder,
    include_special_files: bool,
    canonicalize_root: bool,
    root_as_named: bool,
    links_only: bool,
    filter: Option<FilterFn>,
    path_filter: Option<PathFilterFn>,
}

impl std::fmt::Debug for FsWalkerBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FsWalkerBuilder")
            .field("follow_symlinks", &self.follow_symlinks)
            .field("max_depth", &self.max_depth)
            .field("sort_order", &self.sort_order)
            .field("canonicalize_root", &self.canonicalize_root)
            .finish()
    }
}

impl FsWalkerBuilder {
    /// Control whether symbolic links are followed.
    ///
    /// When `false` (default), symlinks are skipped entirely. When `true`,
    /// symlinks are resolved: file symlinks yield entries, directory
    /// symlinks are traversed (subject to `max_depth` and cycle detection),
    /// and broken symlinks produce non-fatal errors.
    #[must_use]
    pub fn follow_symlinks(mut self, follow: bool) -> Self {
        self.follow_symlinks = follow;
        self
    }

    /// Shortcut for setting recursion depth.
    ///
    /// `recursive(true)` sets `max_depth` to `usize::MAX` (walk the full
    /// tree). `recursive(false)` sets it to `0` (only the root directory's
    /// immediate contents). Default is non-recursive.
    #[must_use]
    pub fn recursive(mut self, recursive: bool) -> Self {
        self.max_depth = if recursive { usize::MAX } else { 0 };
        self
    }

    /// Set the maximum directory depth to traverse.
    ///
    /// Depth semantics:
    /// - `0` (default): read only the root directory's immediate contents.
    ///   Subdirectories are skipped.
    /// - `1`: descend into one level of subdirectories from the root.
    /// - `N`: descend up to N levels of subdirectories from the root.
    ///
    /// Example with tree:
    ///
    /// ```text
    /// root/
    /// ├── top.txt         ← depth 0
    /// └── a/              ← depth 0
    ///     ├── mid.txt     ← depth 1
    ///     └── b/          ← depth 1
    ///         └── deep.txt ← depth 2
    /// ```
    ///
    /// - `max_depth(0)` yields `top.txt`
    /// - `max_depth(1)` yields `top.txt, a/mid.txt`
    /// - `max_depth(2)` yields `top.txt, a/mid.txt, a/b/deep.txt`
    ///
    /// Depth counts subdirectory levels below the root. The root's
    /// immediate contents are always yielded regardless of this setting.
    #[must_use]
    pub fn max_depth(mut self, depth: usize) -> Self {
        self.max_depth = depth;
        self
    }

    /// How to order the entries this walk produces. See [`SortOrder`].
    #[must_use]
    pub fn sort(mut self, order: SortOrder) -> Self {
        self.sort_order = order;
        self
    }

    // Yield an entry for a path holding something no transfer could move: a socket, a FIFO, a
    // device, a symlink left unfollowed. Off by default, because a caller that only uploads what
    // it finds has no use for them, and a tree can hold thousands. A consumer that infers absence
    // from the stream needs them, since a name it never hears about reads as a name that is free.
    pub(crate) fn include_special_files(mut self, include: bool) -> Self {
        self.include_special_files = include;
        self
    }

    // Start at the root the caller named, even when the root is a link and links are not followed.
    // The follow setting covers the entries inside the root. With following on, a link to a
    // directory that holds the root counts as a loop, so the walk never climbs above the root.
    pub(crate) fn root_as_named(mut self, as_named: bool) -> Self {
        self.root_as_named = as_named;
        self
    }

    // Read the tree only for its links. The walk follows links as configured and records each one it
    // follows, and it yields no entries and reads no file's metadata. A sync download's link scan
    // needs nothing more, and a `stat` per file would double its cost.
    #[cfg(not(any(test, feature = "test-util")))]
    pub(crate) fn links_only(mut self, links_only: bool) -> Self {
        self.links_only = links_only;
        self
    }

    /// Read the tree only for its links: yield no entries and read no file's metadata.
    ///
    /// Public only for the benchmarks, behind the `test-util` feature.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn links_only(mut self, links_only: bool) -> Self {
        self.links_only = links_only;
        self
    }

    /// Resolve the walk root via `std::fs::canonicalize` before walking.
    ///
    /// When `true`, the root path is canonicalized (symlinks resolved,
    /// relative components removed) before the walk begins. This allows
    /// walking through a symlinked root directory even when
    /// `follow_symlinks` is `false`. If canonicalization fails (e.g. the
    /// path does not exist), the walk produces a fatal error.
    ///
    /// When `false` (default), the root is used as-is. A symlinked root
    /// with `follow_symlinks=false` produces a fatal error.
    #[must_use]
    pub fn canonicalize_root(mut self, canonicalize: bool) -> Self {
        self.canonicalize_root = canonicalize;
        self
    }

    /// Set a filter predicate applied to each discovered file.
    ///
    /// The predicate is called after a file's metadata has been read but
    /// before it is yielded. Returning `false` drops the entry silently.
    /// The filter does not apply to directories. Directory traversal is
    /// controlled by `max_depth` and `follow_symlinks`.
    ///
    /// **The filter does not prune subtrees.** A file-level filter that
    /// rejects everything under a given subdirectory still causes the
    /// walker to descend into and stat every file in that subtree. For
    /// performance on trees with large excludable subtrees (e.g. `.git/`,
    /// `node_modules/`), compose multiple walks rooted at smaller subtrees.
    #[must_use]
    pub fn filter(mut self, f: impl Fn(&FsEntry) -> bool + Send + Sync + 'static) -> Self {
        self.filter = Some(Arc::new(f));
        self
    }

    // Reject entries by relative path, before their metadata is read.
    //
    // Unlike `filter`, which sees a fully built `FsEntry`, this is consulted first,
    // so a rejected file is never stat'd and anything that went wrong reading it is
    // never reported. That is the difference between "excluded" and "excluded but it
    // still warned about a file the caller said to ignore".
    //
    // Directories are not offered to it: skipping one would skip everything beneath,
    // and a rule written for a file's key says nothing about the keys under a folder
    // of a similar name.
    //
    // The filter judges each name on its own, so a link it rejects can still hide keys under its
    // name. The walk yields such a link marked `PathFiltered::Excluded`, with no metadata.
    pub(crate) fn path_filter(mut self, f: impl Fn(&Path) -> bool + Send + Sync + 'static) -> Self {
        self.path_filter = Some(Arc::new(f));
        self
    }

    /// Build the [`FsWalker`] configuration.
    #[must_use]
    pub fn build(self) -> FsWalker {
        FsWalker {
            follow_symlinks: self.follow_symlinks,
            max_depth: self.max_depth,
            sort_order: self.sort_order,
            include_special_files: self.include_special_files,
            canonicalize_root: self.canonicalize_root,
            root_as_named: self.root_as_named,
            links_only: self.links_only,
            filter: self.filter,
            path_filter: self.path_filter,
        }
    }
}

impl Default for FsWalker {
    /// A default walker: non-recursive, does not follow symlinks, no filter.
    /// Equivalent to `FsWalker::builder().build()`.
    fn default() -> Self {
        FsWalker::builder().build()
    }
}

/// Execution context for an [`FsWalker`], providing the walk root.
#[derive(Debug, Clone)]
pub struct FsWalkContext {
    root: PathBuf,
}

impl FsWalkContext {
    /// Create a builder for an `FsWalkContext`.
    #[must_use]
    pub fn builder() -> FsWalkContextBuilder {
        FsWalkContextBuilder { root: None }
    }
}

/// Builder for [`FsWalkContext`].
#[derive(Debug, Default)]
pub struct FsWalkContextBuilder {
    root: Option<PathBuf>,
}

impl FsWalkContextBuilder {
    /// Set the root directory to walk.
    ///
    /// This field is required.
    #[must_use]
    pub fn root(mut self, root: impl Into<PathBuf>) -> Self {
        self.root = Some(root.into());
        self
    }

    /// Build the [`FsWalkContext`].
    ///
    /// # Panics
    ///
    /// Panics if `root` has not been set.
    #[must_use]
    pub fn build(self) -> FsWalkContext {
        FsWalkContext {
            root: self.root.expect("required field `root` should be set"),
        }
    }
}

/// A running filesystem walk, yielding file entries.
///
/// Created by [`FsWalker::walk`]. The walk is pull-based: each call to
/// [`next`](Self::next) drives the walk forward, reading directories as
/// needed and buffering discovered files.
///
/// Errors encountered during the walk are interleaved with successful
/// entries. Fatal errors terminate the walk; non-fatal errors do not.
///
/// Parallel enumeration is supported via [`try_claim_subtree`](Self::try_claim_subtree),
/// which splits off an independent `FsWalk` for a pending subdirectory. The caller
/// controls when and how many subtrees to claim, enabling backpressure-aware fan-out
/// without hidden coordination.
pub struct FsWalk {
    config: Arc<FsWalker>,
    root: Arc<Path>,
    cursor: Cursor,
    pending_errors: VecDeque<WalkError>,
    done: bool,
    // A `next` call records here every link it follows to a directory or a file of any kind, whether
    // it returns an entry or an error. The call clears the record first, so a walk holds one call's
    // links at most.
    followed: Vec<FollowedLink>,
}

impl std::fmt::Debug for FsWalk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FsWalk")
            .field("root", &self.root)
            .field("done", &self.done)
            .finish()
    }
}

impl FsWalk {
    /// Return the next entry from the walk.
    ///
    /// Returns:
    /// - `Some(Ok(entry))` for a file that passed the filter.
    /// - `Some(Err(err))` for a fatal or non-fatal error. Fatal errors
    ///   are followed by `None` on the next call; non-fatal errors are
    ///   followed by more results as the walk continues.
    /// - `None` when the walk is complete.
    pub async fn next(&mut self) -> Option<Result<FsEntry, WalkError>> {
        self.followed.clear();
        let mut read_a_directory = false;
        loop {
            if let Some(err) = self.pending_errors.pop_front() {
                if err.is_fatal() {
                    // Nothing further can be enumerated, so anything still queued would be part of a
                    // view this error already says is incomplete.
                    self.done = true;
                } else {
                    tracing::warn!(
                        path = ?err.path(),
                        kind = ?err.kind(),
                        "skipping entry",
                    );
                }
                return Some(Err(err));
            }
            if self.done {
                return None;
            }

            let dir = match &mut self.cursor {
                Cursor::Breadth {
                    pending_dirs,
                    ready_files,
                } => {
                    if let Some(entry) = ready_files.pop_front() {
                        return Some(Ok(entry));
                    }
                    match pending_dirs.pop_front() {
                        Some(dir) => dir,
                        None => {
                            self.done = true;
                            return None;
                        }
                    }
                }
                Cursor::Depth { stack } => {
                    // Work the newest frame, so a subtree is emitted where it
                    // sorts rather than after its parent's files.
                    let child = loop {
                        match stack.last_mut() {
                            None => break None,
                            Some(frame) => match frame.pop_front() {
                                Some(child) => break Some(child),
                                None => {
                                    stack.pop();
                                }
                            },
                        }
                    };
                    match child {
                        None => {
                            self.done = true;
                            return None;
                        }
                        Some(Child::File(entry)) => return Some(Ok(entry)),
                        Some(Child::Dir(dir)) => dir,
                    }
                }
            };

            match self.read_dir(&dir.path, dir.depth, &dir.ancestor_handles) {
                Ok(result) => {
                    self.pending_errors.extend(result.errors);
                    self.followed.extend(result.followed);
                    match &mut self.cursor {
                        Cursor::Breadth {
                            pending_dirs,
                            ready_files,
                        } => {
                            for child in result.children {
                                match child {
                                    Child::File(entry) => ready_files.push_back(entry),
                                    Child::Dir(dir) => pending_dirs.push_back(dir),
                                }
                            }
                        }
                        Cursor::Depth { stack } => stack.push(result.children.into()),
                    }
                }
                Err(err) => {
                    if err.is_fatal() {
                        self.done = true;
                    }
                    return Some(Err(err));
                }
            }

            // Reading a directory blocks, and this loop keeps reading until it has a file to
            // return: down the leftmost chain under depth-first order, and through any directory
            // holding no files under breadth-first. Yielding from the second read onward keeps one
            // call from holding the runtime for all of them, and leaves a call that reads a single
            // directory costing what it always did. One read still blocks for as long as the
            // directory is wide, which no yield placed between reads can bound.
            if std::mem::replace(&mut read_a_directory, true) {
                tokio::task::yield_now().await;
            }
        }
    }

    // Read up to `budget` directories of a links-only walk in native order, and record the links
    // they hold. Return true once the walk has read the whole tree. A links-only walk yields no
    // entries, so `next` would read the whole tree in one call. This bounds one call to a batch
    // of directories. A directory the walk cannot open is skipped, and `take_unopened` returns
    // its error.
    //
    // The call does not yield between directories, because the budget already bounds it. On the
    // transfer manager's current-thread runtimes a yield polls the I/O driver, and that costs
    // about 13 µs, as much as reading a small directory.
    #[cfg(not(any(test, feature = "test-util")))]
    pub(crate) fn read_dirs(&mut self, budget: usize) -> bool {
        self.read_dir_batch(budget)
    }

    /// Read up to `budget` directories of a links-only walk, and return whether the walk is done.
    ///
    /// Public only for the benchmarks, behind the `test-util` feature.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn read_dirs(&mut self, budget: usize) -> bool {
        self.read_dir_batch(budget)
    }

    fn read_dir_batch(&mut self, budget: usize) -> bool {
        self.followed.clear();
        self.pending_errors.clear();
        for _ in 0..budget {
            if self.done {
                return true;
            }
            let Cursor::Breadth { pending_dirs, .. } = &mut self.cursor else {
                unreachable!("a links-only walk reads in native order");
            };
            // Take the directory added last, so the walk goes deep first. The list then holds the
            // unread directories of each directory on the current path, and not a whole level of
            // the tree.
            let Some(dir) = pending_dirs.pop_back() else {
                self.done = true;
                return true;
            };
            let result = match self.read_dir(&dir.path, dir.depth, &dir.ancestor_handles) {
                Ok(result) => result,
                Err(err) => {
                    self.pending_errors.push_back(err);
                    continue;
                }
            };
            self.followed.extend(result.followed);
            let Cursor::Breadth { pending_dirs, .. } = &mut self.cursor else {
                unreachable!("a links-only walk reads in native order");
            };
            for child in result.children {
                if let Child::Dir(dir) = child {
                    pending_dirs.push_back(dir);
                }
            }
        }
        false
    }

    /// Whether the walk has finished (no more entries will be produced).
    pub fn is_done(&self) -> bool {
        self.done
    }

    /// Try to claim an independent subtree for parallel walking.
    ///
    /// Returns a new `FsWalk` that will walk one pending directory (and its
    /// descendants) independently. The parent walk continues with the remaining
    /// pending directories and will not yield entries from the claimed subtree.
    ///
    /// Returns `None` when splitting would not produce parallelism:
    ///
    /// - The walk is `done`.
    /// - The walk has fewer than two pending directories. Splitting hands the
    ///   only pending directory to the child and leaves the parent exhausted —
    ///   the child does the same work the parent would have done, and no
    ///   concurrency is gained. Advance the walk via [`next`](Self::next) until
    ///   the walk has discovered additional subdirectories, then try again.
    ///
    /// Entries yielded from the claimed subtree have `relative_path` computed
    /// against the original walk root, not the subtree root. Both walks share
    /// the same configuration (filters, depth limits, symlink policy).
    ///
    /// The claimed subtree and the parent walk can be advanced concurrently on
    /// different threads. There is no shared mutable state between them.
    ///
    /// Subtrees are claimed in the order [`next`](Self::next) would have visited
    /// them.
    ///
    /// Always returns `None` for a [`SortOrder::WholeWalk`]
    /// walk: emitting in that order requires descending into a subtree before a
    /// sibling that sorts after it can be emitted, so by the time entries come
    /// out there is little left to hand off, and handing off the next-needed
    /// subtree would stall the consumer waiting for it.
    pub fn try_claim_subtree(&mut self) -> Option<FsWalk> {
        let pending_dirs = match &mut self.cursor {
            Cursor::Breadth { pending_dirs, .. } => pending_dirs,
            Cursor::Depth { .. } => return None,
        };
        if self.done || pending_dirs.len() < 2 {
            return None;
        }
        let claimed = pending_dirs.pop_front()?;
        Some(FsWalk {
            config: Arc::clone(&self.config),
            root: Arc::clone(&self.root),
            cursor: Cursor::Breadth {
                pending_dirs: VecDeque::from([claimed]),
                ready_files: VecDeque::new(),
            },
            pending_errors: VecDeque::new(),
            done: false,
            followed: Vec::new(),
        })
    }

    /// Returns `true` if this walk has no more entries to yield.
    ///
    /// A walk is exhausted when it has no pending directories, no buffered files,
    /// and no buffered errors. Equivalent to `next()` having returned (or being
    /// about to return) `None`.
    pub fn is_exhausted(&self) -> bool {
        if self.done {
            return true;
        }
        let cursor_empty = match &self.cursor {
            Cursor::Breadth {
                pending_dirs,
                ready_files,
            } => pending_dirs.is_empty() && ready_files.is_empty(),
            Cursor::Depth { stack } => stack.iter().all(|f| f.is_empty()),
        };
        cursor_empty && self.pending_errors.is_empty()
    }

    /// Number of files already read and queued for yield. Diagnostic accessor.
    pub(crate) fn ready_files_len(&self) -> usize {
        match &self.cursor {
            Cursor::Breadth { ready_files, .. } => ready_files.len(),
            Cursor::Depth { stack } => stack
                .iter()
                .flatten()
                .filter(|c| matches!(c, Child::File(_)))
                .count(),
        }
    }

    /// Number of directories queued for read. Diagnostic accessor.
    pub(crate) fn pending_dirs_len(&self) -> usize {
        match &self.cursor {
            Cursor::Breadth { pending_dirs, .. } => pending_dirs.len(),
            Cursor::Depth { stack } => stack
                .iter()
                .flatten()
                .filter(|c| matches!(c, Child::Dir(_)))
                .count(),
        }
    }

    #[cfg(test)]
    pub(crate) fn followed_links(&self) -> &[FollowedLink] {
        &self.followed
    }

    // Take the links the last call followed. A second take before the next call returns none.
    pub(crate) fn take_followed(&mut self) -> Vec<FollowedLink> {
        std::mem::take(&mut self.followed)
    }

    // Take the errors of the directories the last `read_dirs` call could not open.
    pub(crate) fn take_unopened(&mut self) -> Vec<WalkError> {
        self.pending_errors.drain(..).collect()
    }

    fn read_dir(
        &self,
        dir: &Path,
        depth: usize,
        ancestor_handles: &[Arc<Ancestor>],
    ) -> Result<ReadDirResult, WalkError> {
        let entries = std::fs::read_dir(dir).map_err(|e| {
            let kind = dir_open_error_kind(&e, depth);
            WalkError::new(Some(dir.to_path_buf()), kind, Box::new(e))
        })?;

        // Ancestor chain for children of this directory. Only symlinked
        // directories can form a cycle, so when symlinks are not followed the
        // chain is never consulted and the open()+fstat is pure cost.
        let next_ancestors = if self.config.follow_symlinks {
            let mut chain = ancestor_handles.to_vec();
            chain.push(Arc::new(Ancestor::lazy(dir.to_path_buf())));
            chain
        } else {
            Vec::new()
        };

        let mut result = ReadDirResult {
            children: Vec::new(),
            errors: Vec::new(),
            followed: Vec::new(),
        };

        for entry in entries {
            let entry = match entry {
                Ok(e) => e,
                // The iterator may end on its next call, so how many of this directory's remaining
                // names never arrived is unknown. That is a range, and the error names the directory
                // rather than any one entry, so it has to report the kind a lost subtree reports.
                //
                // Never escalated for the root. Opening it failing means nothing can be enumerated,
                // but the iterator failing means it opened and gave out names first, and ending the
                // run over the rest would fail a transfer that had already uploaded files.
                Err(e) => {
                    let kind = WalkErrorKind::DirectoryUnreadable;
                    result
                        .errors
                        .push(WalkError::new(Some(dir.to_path_buf()), kind, Box::new(e)));
                    continue;
                }
            };

            let path = entry.path();
            let rejected = self.rejects_path(&path);
            let file_type = match entry.file_type() {
                Ok(ft) => ft,
                // Without a type there is no telling whether this name was a file or a directory, so
                // the honest report is the wider one: if it was a directory, everything under it
                // went unenumerated.
                //
                // Reported even when the filter excluded the name, because a rule on a name says
                // nothing about the keys under it — `exclude("img")` matches `img` and not
                // `img/a.txt`. An excluded entry stays silent, and this may be a directory, which
                // is not an entry.
                Err(e) => {
                    result.errors.push(WalkError::new(
                        Some(path),
                        WalkErrorKind::DirectoryUnreadable,
                        Box::new(e),
                    ));
                    continue;
                }
            };

            if file_type.is_symlink() {
                if !self.config.follow_symlinks {
                    if rejected {
                        self.push_excluded_link(&mut result.children, path);
                    } else if self.config.include_special_files {
                        // `DirEntry::metadata` would describe the link itself, so this entry carries
                        // no target metadata.
                        self.push_entry(&mut result.children, path, None, FileType::Symlink, false);
                    }
                    continue;
                }
                // The walk never resolves a link the filter excludes, with following on too. The
                // link stands as its marker, so sync never reads or writes through it.
                if rejected {
                    self.push_excluded_link(&mut result.children, path);
                    continue;
                }
                let metadata = match std::fs::metadata(&path) {
                    Ok(m) => m,
                    Err(e) => {
                        match e.kind() {
                            // A dangling link can still stand for a directory, such as one on an
                            // unmounted volume. The key stream costs the link as its name and every
                            // key under it. A target that runs through a file, such as `a.txt/`,
                            // reaches nothing too, and `stat` answers ENOTDIR for it.
                            std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory => {
                                result.errors.push(WalkError::new(
                                    Some(path),
                                    WalkErrorKind::BrokenSymlink,
                                    Box::new(e),
                                ));
                            }
                            // A link into an endless chain reaches nothing, as a dangling link does.
                            _ if is_endless_chain(&e) => {
                                result.errors.push(WalkError::new(
                                    Some(path),
                                    WalkErrorKind::BrokenSymlink,
                                    Box::new(e),
                                ));
                            }
                            // Anything else leaves the target's kind unknown, and a link to a
                            // directory would have filed a whole subtree under this name.
                            _ => {
                                result.errors.push(WalkError::new(
                                    Some(path),
                                    WalkErrorKind::DirectoryUnreadable,
                                    Box::new(e),
                                ));
                            }
                        }
                        continue;
                    }
                };

                if metadata.is_dir() {
                    // Cycle detection: check if the symlink target is already
                    // on the current descent path.
                    match Handle::from_path(&path) {
                        Ok(target_handle) => {
                            if next_ancestors.iter().any(|a| a.is(&target_handle)) {
                                // A loop reaches a directory, so the walk yields an entry at the
                                // loop's name, as it does for a link to a directory.
                                if self.config.include_special_files {
                                    self.push_entry(
                                        &mut result.children,
                                        path.clone(),
                                        None,
                                        FileType::Symlink,
                                        true,
                                    );
                                }
                                result.errors.push(WalkError::new(
                                    Some(path),
                                    WalkErrorKind::SymlinkCycle,
                                    Box::from("symlink target is an ancestor of the current path"),
                                ));
                                continue;
                            }
                            if depth < self.config.max_depth {
                                // The link's own name is taken, even though no file sits there. A
                                // consumer that reads absence from the stream hears about it, as it
                                // hears about a special file.
                                if self.config.include_special_files {
                                    self.push_entry(
                                        &mut result.children,
                                        path.clone(),
                                        None,
                                        FileType::Symlink,
                                        true,
                                    );
                                }
                                result.followed.push(FollowedLink::Directory(path.clone()));
                                result.children.push(Child::Dir(PendingDir {
                                    path,
                                    depth: depth + 1,
                                    ancestor_handles: next_ancestors.clone(),
                                }));
                            }
                        }
                        // The directory is not descended into, so its subtree goes unenumerated —
                        // the same cost as a directory that could not be read, and it has to report
                        // the same kind or a consumer reads the side as complete. Never the root,
                        // since this is a child of the directory being read, so
                        // `dir_open_error_kind`'s depth test would wrongly call a top-level link the
                        // walk root.
                        Err(e) => {
                            let kind = WalkErrorKind::DirectoryUnreadable;
                            result
                                .errors
                                .push(WalkError::new(Some(path), kind, Box::new(e)));
                        }
                    }
                } else if metadata.is_file() {
                    result.followed.push(FollowedLink::File(path.clone()));
                    self.push_entry(
                        &mut result.children,
                        path,
                        Some(metadata),
                        FileType::Regular,
                        true,
                    );
                } else {
                    // A link to a pipe, a socket or a device reaches a file, as a link to a
                    // regular file does, so the walk records it.
                    result.followed.push(FollowedLink::File(path.clone()));
                    if self.config.include_special_files {
                        // The link points at something no transfer could read. The entry says so,
                        // and the key stays accounted for.
                        //
                        // The type comes from the target's metadata, not from `file_type`, which
                        // describes the link. A link is never a socket or a FIFO itself, so reading
                        // the kind off it would report the wrong one for everything here.
                        let target_type = special_file_type(&metadata.file_type());
                        self.push_entry(
                            &mut result.children,
                            path,
                            Some(metadata),
                            target_type,
                            true,
                        );
                    }
                }
            } else if file_type.is_file() {
                if rejected || self.config.links_only {
                    continue;
                }
                // TODO(walker): read this when the entry is handed over, not when its directory is.
                // Ordering needs a name and a type, so a walk emitting in a listing's order stats
                // every file on the way down to the first key it can emit — on a chain of
                // directories that is the whole tree. Deferring it has to keep reporting a file that
                // cannot be read at its directory's position, ahead of every key inside, which is
                // what a comparison needs before it decides anything about those keys.
                let metadata = match std::fs::metadata(&path) {
                    Ok(m) => m,
                    Err(e) => {
                        // Named for the directory when the failure is about the path rather than the
                        // name: `ENOTDIR` says a component above this is no longer a directory, so
                        // reporting this file's path would name something that is not what failed.
                        let kind = entry_error_kind(&e);
                        let named = if kind == WalkErrorKind::DirectoryUnreadable {
                            dir.to_path_buf()
                        } else {
                            path
                        };
                        result
                            .errors
                            .push(WalkError::new(Some(named), kind, Box::new(e)));
                        continue;
                    }
                };
                self.push_entry(
                    &mut result.children,
                    path,
                    Some(metadata),
                    FileType::Regular,
                    false,
                );
            } else if file_type.is_dir() {
                if depth < self.config.max_depth {
                    result.children.push(Child::Dir(PendingDir {
                        path,
                        depth: depth + 1,
                        ancestor_handles: next_ancestors.clone(),
                    }));
                }
            } else if !rejected && self.config.include_special_files && !self.config.links_only {
                // A socket, FIFO, or device. Yielded so a consumer knows the name is taken: a
                // name absent from the stream reads as nothing being there, which is a
                // different fact. An excluded name is different again — nothing is going to
                // look at it, so it stays quiet.
                //
                // The `lstat` behind `file_type` already described it, and a `stat` here would
                // ask the same question a second time.
                match entry.metadata() {
                    Ok(metadata) => self.push_entry(
                        &mut result.children,
                        path,
                        Some(metadata),
                        special_file_type(&file_type),
                        false,
                    ),
                    // Nothing describes it, and the name is still taken.
                    Err(_) => self.push_entry(
                        &mut result.children,
                        path,
                        None,
                        special_file_type(&file_type),
                        false,
                    ),
                }
            }
        }

        // Likewise: an order added later has to name its comparator rather than inheriting whatever
        // order the filesystem gave.
        match self.config.sort_order {
            SortOrder::WholeWalk => result.children.sort_by(cmp_key_form),
            #[cfg(any(test, feature = "test-util"))]
            SortOrder::WithinDirectory => result.children.sort_by(|a, b| a.path().cmp(b.path())),
            SortOrder::Native => {}
        }

        tracing::trace!(
            ?dir,
            children = result.children.len(),
            errors = result.errors.len(),
            "directory read",
        );

        Ok(result)
    }

    // `followed` says whether the path reached here through a symlink this walk resolved, so an
    // entry describes what it points at.
    fn push_entry(
        &self,
        children: &mut Vec<Child>,
        path: PathBuf,
        metadata: Option<Metadata>,
        file_type: FileType,
        followed_symlink: bool,
    ) {
        if self.config.links_only {
            return;
        }
        let entry = FsEntry {
            path,
            file_type,
            followed_symlink,
            path_filtered: PathFiltered::Kept,
            root: Arc::clone(&self.root),
            metadata,
        };
        if self.config.filter.as_ref().is_none_or(|f| f(&entry)) {
            children.push(Child::File(entry));
        }
    }

    // Yield a link whose own name the path filter excluded. The entry skips the entry filter,
    // because the consumer drops the link before it acts on any entry. The walk skips the
    // metadata read, so a rejected name still costs zero `stat` calls.
    fn push_excluded_link(&self, children: &mut Vec<Child>, path: PathBuf) {
        if self.config.links_only {
            return;
        }
        children.push(Child::File(FsEntry {
            path,
            file_type: FileType::Symlink,
            followed_symlink: false,
            path_filtered: PathFiltered::Excluded,
            root: Arc::clone(&self.root),
            metadata: None,
        }));
    }

    // Whether the path filter rejects this entry. `push_file` is where rejection is
    // enforced; this is what lets the read path skip the `stat` first and stay quiet
    // about anything that failed on the way.
    fn rejects_path(&self, path: &Path) -> bool {
        self.config.path_filter.as_ref().is_some_and(|f| {
            let relative = path.strip_prefix(&self.root).unwrap_or(path);
            !f(relative)
        })
    }
}

// Handles for every directory above the root, both as the caller spelled it and with its links
// resolved, because a link can reach either chain. A directory the walk cannot open is left out.
fn above_root(root: &Path) -> Vec<Arc<Ancestor>> {
    let spelled = std::path::absolute(root).ok();
    let resolved = std::fs::canonicalize(root).ok();
    let mut above: Vec<Arc<Ancestor>> = Vec::new();
    for start in [spelled, resolved].into_iter().flatten() {
        for dir in start.ancestors().skip(1) {
            if !above.iter().any(|known| known.path == dir) {
                above.push(Arc::new(Ancestor::lazy(dir.to_path_buf())));
            }
        }
    }
    above
}

// Whether resolving a link failed because its chain of links never ends. The system gives up after
// about 40 links on Linux and 32 on macOS.
fn is_endless_chain(e: &std::io::Error) -> bool {
    #[cfg(unix)]
    {
        e.raw_os_error() == Some(nix::errno::Errno::ELOOP as i32)
    }
    #[cfg(not(unix))]
    {
        let _ = e;
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    /// Normalize path separators to `/` for cross-platform test assertions.
    fn norm(path: &std::path::Path) -> String {
        path.to_string_lossy()
            .replace(std::path::MAIN_SEPARATOR, "/")
    }

    async fn collect_entries(mut walk: FsWalk) -> (Vec<FsEntry>, Vec<WalkError>) {
        let mut entries = Vec::new();
        let mut errors = Vec::new();
        while let Some(result) = walk.next().await {
            match result {
                Ok(e) => entries.push(e),
                Err(e) => errors.push(e),
            }
        }
        (entries, errors)
    }

    fn walker() -> FsWalkerBuilder {
        FsWalker::builder()
    }

    fn ctx(root: impl Into<PathBuf>) -> FsWalkContext {
        FsWalkContext::builder().root(root).build()
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_flat_directory() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "a").unwrap();
        fs::write(dir.path().join("b.txt"), "b").unwrap();
        fs::write(dir.path().join("c.txt"), "c").unwrap();

        let walk = walker().build().walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty());
        assert_eq!(entries.len(), 3);

        let mut names: Vec<_> = entries
            .iter()
            .map(|e| e.relative_path().to_owned())
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec![
                PathBuf::from("a.txt"),
                PathBuf::from("b.txt"),
                PathBuf::from("c.txt"),
            ]
        );
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_recursive() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir(dir.path().join("sub")).unwrap();
        fs::write(dir.path().join("sub/nested.txt"), "").unwrap();
        fs::create_dir(dir.path().join("sub/deep")).unwrap();
        fs::write(dir.path().join("sub/deep/deep.txt"), "").unwrap();

        let walk = walker().recursive(true).build().walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty());
        assert_eq!(entries.len(), 3);

        let mut names: Vec<_> = entries.iter().map(|e| norm(e.relative_path())).collect();
        names.sort();
        assert_eq!(
            names,
            vec!["sub/deep/deep.txt", "sub/nested.txt", "top.txt"]
        );
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_non_recursive_skips_subdirs() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir(dir.path().join("sub")).unwrap();
        fs::write(dir.path().join("sub/hidden.txt"), "").unwrap();

        let walk = walker().build().walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty());
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].relative_path(), Path::new("top.txt"));
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_filter() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "").unwrap();
        fs::write(dir.path().join("b.log"), "").unwrap();
        fs::write(dir.path().join("c.txt"), "").unwrap();

        let walk = walker()
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "txt"))
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty());
        assert_eq!(entries.len(), 2);

        let mut names: Vec<_> = entries
            .iter()
            .map(|e| e.relative_path().to_owned())
            .collect();
        names.sort();
        assert_eq!(names, vec![PathBuf::from("a.txt"), PathBuf::from("c.txt")]);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_empty_directory() {
        let dir = tempdir().unwrap();
        let walk = walker().build().walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty());
        assert!(entries.is_empty());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_max_depth() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("d0.txt"), "").unwrap();
        fs::create_dir(dir.path().join("a")).unwrap();
        fs::write(dir.path().join("a/d1.txt"), "").unwrap();
        fs::create_dir(dir.path().join("a/b")).unwrap();
        fs::write(dir.path().join("a/b/d2.txt"), "").unwrap();
        fs::create_dir(dir.path().join("a/b/c")).unwrap();
        fs::write(dir.path().join("a/b/c/d3.txt"), "").unwrap();

        let walk = walker().max_depth(2).build().walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty());
        assert_eq!(entries.len(), 3);

        let mut names: Vec<_> = entries.iter().map(|e| norm(e.relative_path())).collect();
        names.sort();
        assert_eq!(names, vec!["a/b/d2.txt", "a/d1.txt", "d0.txt"]);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_relative_path_correctness() {
        let dir = tempdir().unwrap();
        fs::create_dir_all(dir.path().join("a/b")).unwrap();
        fs::write(dir.path().join("a/b/file.txt"), "").unwrap();

        let walk = walker().recursive(true).build().walk(ctx(dir.path()));
        let (entries, _) = collect_entries(walk).await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].relative_path(), Path::new("a/b/file.txt"));
        assert_eq!(entries[0].path(), dir.path().join("a/b/file.txt"));
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_follow_symlinks() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("real.txt"), "content").unwrap();
        std::os::unix::fs::symlink(dir.path().join("real.txt"), dir.path().join("link.txt"))
            .unwrap();

        let walk = walker().follow_symlinks(true).build().walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty());
        assert_eq!(entries.len(), 2);
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_no_follow_symlinks() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("real.txt"), "content").unwrap();
        std::os::unix::fs::symlink(dir.path().join("real.txt"), dir.path().join("link.txt"))
            .unwrap();

        let walk = walker()
            .follow_symlinks(false)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty());
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].relative_path(), Path::new("real.txt"));
    }

    // Opting in names the link, so a consumer that reads absence from the stream does
    // not take the name for free.
    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_reports_an_unfollowed_symlink_when_asked() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("real.txt"), "content").unwrap();
        std::os::unix::fs::symlink(dir.path().join("real.txt"), dir.path().join("link.txt"))
            .unwrap();

        let walk = walker()
            .follow_symlinks(false)
            .include_special_files(true)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        // The link arrives as an entry saying it is a link, so its name is accounted for while
        // nothing claims to describe what it points at. Nothing failed, so the error channel is
        // empty.
        assert!(
            errors.is_empty(),
            "a link left alone is not a failure: {errors:?}"
        );

        let mut seen: Vec<_> = entries
            .iter()
            .map(|e| (e.relative_path().to_owned(), e.file_type()))
            .collect();
        seen.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            seen,
            vec![
                (PathBuf::from("link.txt"), FileType::Symlink),
                (PathBuf::from("real.txt"), FileType::Regular),
            ]
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn a_link_the_path_filter_excludes_arrives_marked() {
        let dir = tempdir().unwrap();
        fs::create_dir(dir.path().join("real")).unwrap();
        std::os::unix::fs::symlink(dir.path().join("real"), dir.path().join("photos")).unwrap();
        std::os::unix::fs::symlink(dir.path().join("gone"), dir.path().join("dangling")).unwrap();
        let excluding = |p: &Path| p != Path::new("photos") && p != Path::new("dangling");

        for follow in [false, true] {
            let marked = walker()
                .follow_symlinks(follow)
                .include_special_files(true)
                .path_filter(excluding)
                .build()
                .walk(ctx(dir.path()));
            let (entries, errors) = collect_entries(marked).await;
            assert!(
                errors.is_empty(),
                "an excluded link reported a failure: {errors:?}"
            );
            assert!(
                entries.iter().all(|e| e.metadata().is_none()),
                "the walk read metadata for a name its path filter rejected"
            );
            let mut seen: Vec<_> = entries
                .iter()
                .map(|e| (norm(e.relative_path()), e.path_filtered()))
                .collect();
            seen.sort_by(|a, b| a.0.cmp(&b.0));
            // The walk never resolves an excluded link, so both links stand as markers with
            // following on or off.
            let expected: Vec<(String, PathFiltered)> = vec![
                ("dangling".to_string(), PathFiltered::Excluded),
                ("photos".to_string(), PathFiltered::Excluded),
            ];
            assert_eq!(seen, expected, "follow_symlinks({follow})");
        }
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_symlink_cycle_detection() {
        use tokio::time::{timeout, Duration};

        let dir = tempdir().unwrap();
        let dir_a = dir.path().join("a");
        let dir_b = dir.path().join("b");
        fs::create_dir(&dir_a).unwrap();
        fs::create_dir(&dir_b).unwrap();
        std::os::unix::fs::symlink(&dir_b, dir_a.join("link_to_b")).unwrap();
        std::os::unix::fs::symlink(&dir_a, dir_b.join("link_to_a")).unwrap();
        fs::write(dir_a.join("file_a.txt"), "").unwrap();
        fs::write(dir_b.join("file_b.txt"), "").unwrap();

        let walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .build()
            .walk(ctx(dir.path()));

        let result = timeout(Duration::from_secs(5), collect_entries(walk)).await;
        let (entries, errors) = result.expect("walk should terminate via cycle detection");

        assert!(!entries.is_empty());
        assert!(
            !errors.is_empty(),
            "expected cycle detection errors but got none"
        );
    }

    // A descent must not run to its end inside one poll. Depth-first order reaches the first file
    // only at the bottom of a chain, so every directory above it is read before the caller gets
    // anything back, and nothing else on the runtime gets to run either.
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn a_descent_does_not_run_to_its_end_in_one_poll() {
        let temp = tempfile::tempdir().unwrap();
        let deep = temp.path().join("a").join("b").join("c");
        std::fs::create_dir_all(&deep).unwrap();
        std::fs::write(deep.join("file.txt"), b"x").unwrap();

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WholeWalk)
            .build()
            .walk(ctx(temp.path()));

        {
            let mut first = tokio_test::task::spawn(walk.next());
            tokio_test::assert_pending!(first.poll(), "the chain should not be read in one poll");
        }

        // Dropping that poll loses nothing: what was read is held on the walk, so the file still
        // arrives.
        let entry = walk.next().await.unwrap().unwrap();
        assert!(entry.path().ends_with("file.txt"), "got {:?}", entry.path());
    }

    // A fatal error says nothing further can be enumerated, so the walk has to stop saying it. When
    // the root fails the walk ends anyway, having queued nothing — the case worth pinning is a fatal
    // error arriving while entries are still queued. A file's `stat` failing with `ENOTDIR` reaches
    // it, which takes a path component being replaced by a file between the directory read and the
    // stat; the error is injected here rather than raced for.
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn a_fatal_error_ends_the_walk_even_with_entries_queued() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join("a.txt"), b"a").unwrap();
        std::fs::write(temp.path().join("b.txt"), b"b").unwrap();

        let mut walk = walker().build().walk(ctx(temp.path()));
        assert!(
            matches!(walk.next().await, Some(Ok(_))),
            "the first file should arrive"
        );

        walk.pending_errors.push_back(WalkError::new(
            Some(temp.path().to_path_buf()),
            WalkErrorKind::SourceUnreadable,
            Box::new(std::io::Error::other("injected")),
        ));

        let err = walk.next().await.unwrap().unwrap_err();
        assert!(err.is_fatal(), "the injected error should be fatal");
        assert!(
            walk.next().await.is_none(),
            "a fatal error means nothing more can be enumerated, so no entry may follow it"
        );
    }

    // One name failing must never end the walk, whatever the reason. `ENOTDIR` is the case that used
    // to: a component of the path stopped being a directory, which `classify_io` calls fatal, so one
    // racing name threw away every entry already read. It is a lost range under the parent.
    #[test]
    fn one_unreadable_entry_never_ends_the_walk() {
        for err in [
            std::io::ErrorKind::NotADirectory,
            std::io::ErrorKind::PermissionDenied,
            std::io::ErrorKind::NotFound,
            std::io::ErrorKind::Other,
        ] {
            let kind = entry_error_kind(&std::io::Error::from(err));
            assert!(!kind.is_fatal(), "{err:?} became fatal as {kind:?}");
        }
        assert_eq!(
            entry_error_kind(&std::io::Error::from(std::io::ErrorKind::NotADirectory)),
            WalkErrorKind::DirectoryUnreadable,
            "a path component that stopped being a directory costs the range under it"
        );
    }

    // Failing to open the walk root means nothing can be enumerated, which is the one directory
    // failure that ends a run. One level down the same failure costs that subtree. Pinned because
    // the iterator site deliberately does not use this: by the time it fails, names have gone out.
    #[test]
    fn only_a_root_that_cannot_be_opened_ends_a_walk() {
        let denied = || std::io::Error::from(std::io::ErrorKind::PermissionDenied);

        assert_eq!(
            dir_open_error_kind(&denied(), 0),
            WalkErrorKind::SourceUnreadable
        );
        assert!(dir_open_error_kind(&denied(), 0).is_fatal());

        assert_eq!(
            dir_open_error_kind(&denied(), 1),
            WalkErrorKind::DirectoryUnreadable
        );
        assert!(!dir_open_error_kind(&denied(), 1).is_fatal());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_root_does_not_exist() {
        let mut walk = walker()
            .build()
            .walk(ctx("/this/path/does/not/exist/abc123xyz"));
        let first = walk.next().await;
        match first {
            Some(Err(ref err)) => {
                assert!(err.is_fatal(), "expected fatal error for missing root");
                assert_eq!(
                    err.kind(),
                    WalkErrorKind::SourceUnreadable,
                    "NotFound at the walk root should map to SourceUnreadable"
                );
            }
            other => panic!("expected fatal error for missing root, got {other:?}"),
        }
        assert!(walk.next().await.is_none());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_recursive_false_equals_max_depth_zero() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir(dir.path().join("sub")).unwrap();
        fs::write(dir.path().join("sub/inner.txt"), "").unwrap();

        let (a, _) = collect_entries(walker().recursive(false).build().walk(ctx(dir.path()))).await;
        let (b, _) = collect_entries(walker().max_depth(0).build().walk(ctx(dir.path()))).await;

        let mut a_names: Vec<_> = a.iter().map(|e| e.relative_path().to_owned()).collect();
        let mut b_names: Vec<_> = b.iter().map(|e| e.relative_path().to_owned()).collect();
        a_names.sort();
        b_names.sort();
        assert_eq!(a_names, b_names);
        assert_eq!(a_names, vec![PathBuf::from("top.txt")]);
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_broken_symlink_follow() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("real.txt"), "").unwrap();
        std::os::unix::fs::symlink("/nonexistent/target/xyz", dir.path().join("broken")).unwrap();

        let walk = walker().follow_symlinks(true).build().walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].relative_path(), Path::new("real.txt"));
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].path(), Some(dir.path().join("broken").as_path()));
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_broken_symlink_no_follow() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("real.txt"), "").unwrap();
        std::os::unix::fs::symlink("/nonexistent/target/xyz", dir.path().join("broken")).unwrap();

        let walk = walker()
            .follow_symlinks(false)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].relative_path(), Path::new("real.txt"));
        assert!(errors.is_empty());
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_symlink_to_file() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("real.txt"), "content").unwrap();
        std::os::unix::fs::symlink(dir.path().join("real.txt"), dir.path().join("link.txt"))
            .unwrap();

        let walk = walker().follow_symlinks(true).build().walk(ctx(dir.path()));
        let (entries, _) = collect_entries(walk).await;

        assert_eq!(entries.len(), 2);
        for e in &entries {
            assert!(e.metadata().is_some_and(|m| m.is_file()));
        }
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_symlink_chain() {
        let dir = tempdir().unwrap();
        let real = dir.path().join("real_dir");
        fs::create_dir(&real).unwrap();
        fs::write(real.join("deep.txt"), "").unwrap();
        std::os::unix::fs::symlink(&real, dir.path().join("b")).unwrap();
        std::os::unix::fs::symlink(dir.path().join("b"), dir.path().join("a")).unwrap();

        let walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .build()
            .walk(ctx(dir.path()));
        let (entries, _) = collect_entries(walk).await;

        let deep_entries: Vec<_> = entries
            .iter()
            .filter(|e| e.path().file_name().is_some_and(|n| n == "deep.txt"))
            .collect();
        assert!(
            !deep_entries.is_empty(),
            "expected deep.txt to be found via at least one path"
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_skips_special_files() {
        use std::os::unix::net::UnixListener;

        let dir = tempdir().unwrap();
        fs::write(dir.path().join("regular.txt"), "").unwrap();
        let _listener = UnixListener::bind(dir.path().join("socket.sock")).unwrap();

        let walk = walker().build().walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].relative_path(), Path::new("regular.txt"));
        assert!(errors.is_empty());
    }

    // Opting in names the socket. It yields no entry either way, and a consumer that
    // reads absence from the stream would otherwise take the name for free.
    // A link the walk follows, landing on something no transfer could read. Both facts are on the
    // one entry: what is there, and how the walk got to it. Reaching this needs following turned
    // on, which is why it is separate from the socket found directly.
    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn a_link_followed_to_a_special_file_reports_both() {
        use std::os::unix::net::UnixListener;

        let dir = tempdir().unwrap();
        let _listener = UnixListener::bind(dir.path().join("socket.sock")).unwrap();
        std::os::unix::fs::symlink(dir.path().join("socket.sock"), dir.path().join("link"))
            .unwrap();

        let walk = walker()
            .follow_symlinks(true)
            .include_special_files(true)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        assert!(errors.is_empty(), "nothing failed: {errors:?}");
        let mut seen: Vec<_> = entries
            .iter()
            .map(|e| {
                (
                    e.relative_path().to_owned(),
                    e.file_type(),
                    e.followed_symlink(),
                )
            })
            .collect();
        seen.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            seen,
            vec![
                // The link resolved, so the type is what it pointed at, not `Symlink`.
                (PathBuf::from("link"), FileType::Socket, true),
                (PathBuf::from("socket.sock"), FileType::Socket, false),
            ]
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_reports_special_files_when_asked() {
        use std::os::unix::net::UnixListener;

        let dir = tempdir().unwrap();
        fs::write(dir.path().join("regular.txt"), "").unwrap();
        let _listener = UnixListener::bind(dir.path().join("socket.sock")).unwrap();

        let walk = walker()
            .include_special_files(true)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        // The socket arrives as an entry saying what it is, at its own position, so a consumer
        // knows the name is taken. Nothing failed, so there is nothing on the error channel.
        assert!(errors.is_empty(), "a socket is not a failure: {errors:?}");

        let mut seen: Vec<_> = entries
            .iter()
            .map(|e| (e.relative_path().to_owned(), e.file_type()))
            .collect();
        seen.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            seen,
            vec![
                (PathBuf::from("regular.txt"), FileType::Regular),
                (PathBuf::from("socket.sock"), FileType::Socket),
            ]
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_subdirectory_permission_denied() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        let locked = dir.path().join("locked");
        fs::create_dir(&locked).unwrap();
        fs::write(locked.join("hidden.txt"), "").unwrap();
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();

        let can_read_denied = std::fs::read_dir(&locked).is_ok();
        if can_read_denied {
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
            return; // running as root
        }

        let walk = walker().recursive(true).build().walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();

        assert!(entries
            .iter()
            .any(|e| e.relative_path() == Path::new("top.txt")));
        assert!(
            !errors.is_empty(),
            "expected permission-denied error for unreadable subdir"
        );
        // The subtree went unenumerated, which a consumer inferring absence from
        // the stream has to be able to tell apart from an entry-level failure.
        assert!(
            errors
                .iter()
                .any(|e| e.kind() == WalkErrorKind::DirectoryUnreadable),
            "unreadable subdir must report DirectoryUnreadable, got {:?}",
            errors.iter().map(|e| e.kind()).collect::<Vec<_>>()
        );
        assert!(
            errors.iter().all(|e| !e.is_fatal()),
            "an unreadable subdir must not end the walk"
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_entry_failure_is_not_directory_scoped() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("ok.txt"), "").unwrap();
        std::os::unix::fs::symlink(dir.path().join("missing"), dir.path().join("broken")).unwrap();

        let walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        assert!(entries
            .iter()
            .any(|e| e.relative_path() == Path::new("ok.txt")));
        assert!(!errors.is_empty(), "expected a broken-symlink error");
        assert!(
            errors
                .iter()
                .all(|e| e.kind() != WalkErrorKind::DirectoryUnreadable),
            "an entry-level failure must not be reported as DirectoryUnreadable"
        );
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_source_is_file() {
        let dir = tempdir().unwrap();
        let file = dir.path().join("file.txt");
        fs::write(&file, "").unwrap();

        let mut walk = walker().build().walk(ctx(&file));
        let first = walk.next().await;
        assert!(
            matches!(first, Some(Err(_))),
            "expected fatal error when source is a file"
        );
        assert!(walk.next().await.is_none());
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_source_is_symlink_follow_enabled() {
        let dir = tempdir().unwrap();
        let real = dir.path().join("real");
        fs::create_dir(&real).unwrap();
        fs::write(real.join("a.txt"), "").unwrap();
        let link = dir.path().join("link_to_real");
        std::os::unix::fs::symlink(&real, &link).unwrap();

        let walk = walker().follow_symlinks(true).build().walk(ctx(&link));
        let (entries, errors) = collect_entries(walk).await;
        assert!(
            errors.is_empty(),
            "follow_symlinks=true should accept symlink root"
        );
        assert_eq!(entries.len(), 1);
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_source_is_symlink_follow_disabled() {
        let dir = tempdir().unwrap();
        let real = dir.path().join("real");
        fs::create_dir(&real).unwrap();
        fs::write(real.join("a.txt"), "").unwrap();
        let link = dir.path().join("link_to_real");
        std::os::unix::fs::symlink(&real, &link).unwrap();

        let walk = walker().follow_symlinks(false).build().walk(ctx(&link));
        let (entries, errors) = collect_entries(walk).await;
        assert!(
            entries.is_empty(),
            "walk should not descend into symlinked root when follow_symlinks=false"
        );
        assert_eq!(errors.len(), 1, "expected exactly one fatal error");
        assert_eq!(errors[0].path(), Some(link.as_path()));
        assert_eq!(errors[0].kind(), WalkErrorKind::NotADirectory);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_lexicographic_sort() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("zebra.txt"), "").unwrap();
        fs::write(dir.path().join("apple.txt"), "").unwrap();
        fs::write(dir.path().join("mango.txt"), "").unwrap();

        let walk = walker()
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let (entries, _) = collect_entries(walk).await;
        let names: Vec<_> = entries.iter().map(|e| norm(e.relative_path())).collect();
        assert_eq!(names, vec!["apple.txt", "mango.txt", "zebra.txt"]);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_recursive_sort_is_breadth_first_per_dir() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("c-file.txt"), "").unwrap();
        fs::write(dir.path().join("b-file.txt"), "").unwrap();
        fs::create_dir(dir.path().join("a-dir")).unwrap();
        fs::write(dir.path().join("a-dir/z.txt"), "").unwrap();
        fs::write(dir.path().join("a-dir/y.txt"), "").unwrap();

        let walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let (entries, _) = collect_entries(walk).await;
        let names: Vec<_> = entries.iter().map(|e| norm(e.relative_path())).collect();
        assert_eq!(
            names,
            vec!["b-file.txt", "c-file.txt", "a-dir/y.txt", "a-dir/z.txt"]
        );
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_unsorted_by_default() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "").unwrap();
        fs::write(dir.path().join("b.txt"), "").unwrap();
        fs::write(dir.path().join("c.txt"), "").unwrap();

        let walk = walker().build().walk(ctx(dir.path()));
        let (entries, _) = collect_entries(walk).await;
        let mut names: Vec<_> = entries
            .iter()
            .map(|e| e.relative_path().to_owned())
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec![
                PathBuf::from("a.txt"),
                PathBuf::from("b.txt"),
                PathBuf::from("c.txt"),
            ]
        );
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_unicode_filenames() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("café.txt"), "").unwrap();
        fs::write(dir.path().join("日本語.txt"), "").unwrap();
        fs::write(dir.path().join("🦀.txt"), "").unwrap();
        fs::write(dir.path().join("file with spaces.txt"), "").unwrap();

        let walk = walker()
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(
            errors.is_empty(),
            "unicode filenames should not produce errors"
        );
        assert_eq!(entries.len(), 4);

        let names: Vec<_> = entries.iter().map(|e| norm(e.relative_path())).collect();
        assert!(names.contains(&"café.txt".to_string()));
        assert!(names.contains(&"日本語.txt".to_string()));
        assert!(names.contains(&"🦀.txt".to_string()));
        assert!(names.contains(&"file with spaces.txt".to_string()));
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_large_directory() {
        let dir = tempdir().unwrap();
        for i in 0..10_000 {
            fs::write(dir.path().join(format!("file_{i:05}.txt")), "").unwrap();
        }

        let walk = walker().build().walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty());
        assert_eq!(entries.len(), 10_000);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_error_kind_not_a_directory() {
        let dir = tempdir().unwrap();
        let file = dir.path().join("notadir.txt");
        fs::write(&file, "").unwrap();

        let mut walk = walker().build().walk(ctx(&file));
        let first = walk.next().await;
        match first {
            Some(Err(err)) => {
                assert!(err.is_fatal(), "source-is-file should be fatal");
                assert_eq!(err.kind(), WalkErrorKind::NotADirectory);
            }
            other => panic!("expected fatal error, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_error_kind_symlink_cycle() {
        use tokio::time::{timeout, Duration};

        let dir = tempdir().unwrap();
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        fs::create_dir(&a).unwrap();
        fs::create_dir(&b).unwrap();
        std::os::unix::fs::symlink(&b, a.join("to_b")).unwrap();
        std::os::unix::fs::symlink(&a, b.join("to_a")).unwrap();

        let walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .build()
            .walk(ctx(dir.path()));
        let result = timeout(Duration::from_secs(5), collect_entries(walk)).await;
        let (_, errors) = result.expect("should terminate");

        assert!(
            errors
                .iter()
                .any(|e| e.kind() == WalkErrorKind::SymlinkCycle),
            "expected at least one SymlinkCycle error, got kinds: {:?}",
            errors.iter().map(|e| e.kind()).collect::<Vec<_>>()
        );
        assert!(errors.iter().all(|e| !e.is_fatal()));
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_error_kind_broken_symlink() {
        let dir = tempdir().unwrap();
        std::os::unix::fs::symlink("/nonexistent/target/xyz", dir.path().join("broken")).unwrap();

        let walk = walker().follow_symlinks(true).build().walk(ctx(dir.path()));
        let (_, errors) = collect_entries(walk).await;
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].kind(), WalkErrorKind::BrokenSymlink);
        assert!(!errors[0].is_fatal());
    }

    // --- NEW TESTS ---

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_fswalker_canonicalize_root() {
        let dir = tempdir().unwrap();
        let real = dir.path().join("real");
        fs::create_dir(&real).unwrap();
        fs::write(real.join("a.txt"), "").unwrap();
        let link = dir.path().join("link_to_real");
        std::os::unix::fs::symlink(&real, &link).unwrap();

        // canonicalize_root=true resolves the symlink and walks the target
        let walk = walker().canonicalize_root(true).build().walk(ctx(&link));
        let (entries, errors) = collect_entries(walk).await;
        assert!(
            errors.is_empty(),
            "canonicalize_root should resolve symlink root"
        );
        assert_eq!(entries.len(), 1);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_fswalker_canonicalize_root_nonexistent() {
        let mut walk = walker()
            .canonicalize_root(true)
            .build()
            .walk(ctx("/this/path/does/not/exist/abc123xyz"));
        let first = walk.next().await;
        assert!(
            matches!(first, Some(Err(ref e)) if e.is_fatal()),
            "expected fatal error for canonicalize of nonexistent root"
        );
        assert!(walk.next().await.is_none());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_fswalker_is_done() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "").unwrap();

        let mut walk = walker().build().walk(ctx(dir.path()));
        assert!(!walk.is_done(), "walk should not be done before iteration");
        while walk.next().await.is_some() {}
        assert!(walk.is_done(), "walk should be done after exhausting");
    }

    // --- Symlink scenario tests ---

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_symlink_self_loop() {
        let dir = tempdir().unwrap();
        let sub = dir.path().join("sub");
        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("file.txt"), "").unwrap();
        std::os::unix::fs::symlink(".", sub.join("self_link")).unwrap();

        let walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        assert!(
            entries
                .iter()
                .any(|e| e.relative_path().ends_with("file.txt")),
            "file.txt should be yielded"
        );
        assert!(
            errors
                .iter()
                .any(|e| e.kind() == WalkErrorKind::SymlinkCycle),
            "self-loop should be detected as SymlinkCycle"
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_symlink_siblings_same_target_both_traversed() {
        let dir = tempdir().unwrap();
        let shared = dir.path().join("shared");
        fs::create_dir(&shared).unwrap();
        fs::write(shared.join("file.txt"), "").unwrap();
        std::os::unix::fs::symlink(&shared, dir.path().join("link_a")).unwrap();
        std::os::unix::fs::symlink(&shared, dir.path().join("link_b")).unwrap();

        let walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        let file_count = entries
            .iter()
            .filter(|e| e.path().file_name().is_some_and(|n| n == "file.txt"))
            .count();
        assert_eq!(
            file_count, 3,
            "file.txt should appear 3 times (shared/, link_a/, link_b/)"
        );
        assert!(
            errors.is_empty(),
            "no errors expected for non-cyclic duplicates"
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_symlink_chain_not_cycle() {
        let dir = tempdir().unwrap();
        let real_dir = dir.path().join("real_dir");
        fs::create_dir(&real_dir).unwrap();
        fs::write(real_dir.join("file.txt"), "").unwrap();
        std::os::unix::fs::symlink(&real_dir, dir.path().join("b")).unwrap();
        std::os::unix::fs::symlink(dir.path().join("b"), dir.path().join("a")).unwrap();

        let walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        let file_count = entries
            .iter()
            .filter(|e| e.path().file_name().is_some_and(|n| n == "file.txt"))
            .count();
        assert_eq!(
            file_count, 3,
            "file.txt should appear 3 times (real_dir/, a/, b/)"
        );
        assert!(errors.is_empty(), "chain of symlinks is not a cycle");
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_symlink_deeper_cycle() {
        use tokio::time::{timeout, Duration};

        let dir = tempdir().unwrap();
        let a = dir.path().join("a");
        let b = dir.path().join("b");
        let c = dir.path().join("c");
        fs::create_dir(&a).unwrap();
        fs::create_dir(&b).unwrap();
        fs::create_dir(&c).unwrap();
        std::os::unix::fs::symlink(&b, a.join("to_b")).unwrap();
        std::os::unix::fs::symlink(&c, b.join("to_c")).unwrap();
        std::os::unix::fs::symlink(&a, c.join("to_a")).unwrap();

        let walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .build()
            .walk(ctx(dir.path()));
        let result = timeout(Duration::from_secs(5), collect_entries(walk)).await;
        let (_, errors) = result.expect("walk should terminate via cycle detection");

        assert!(
            errors
                .iter()
                .any(|e| e.kind() == WalkErrorKind::SymlinkCycle),
            "expected SymlinkCycle errors in A→B→C→A cycle"
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_real_dir_reachable_via_symlink_yields_twice() {
        let dir = tempdir().unwrap();
        let real_dir = dir.path().join("real_dir");
        fs::create_dir(&real_dir).unwrap();
        fs::write(real_dir.join("file.txt"), "").unwrap();
        std::os::unix::fs::symlink(&real_dir, dir.path().join("link_to_real")).unwrap();

        let walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;

        let file_count = entries
            .iter()
            .filter(|e| e.path().file_name().is_some_and(|n| n == "file.txt"))
            .count();
        assert_eq!(
            file_count, 2,
            "file.txt should appear twice (real_dir/ and link_to_real/)"
        );
        assert!(
            errors.is_empty(),
            "non-cyclic duplicate should not produce errors"
        );
    }

    // A call records every link it follows to a directory or a file, across every directory it
    // reads. A call that returns an error keeps its record. The walk records no cycle and no link the
    // path filter excludes. The next call starts a new record.
    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn each_call_records_the_links_it_followed() {
        let dir = tempdir().unwrap();
        let root = dir.path().join("root");
        let outside = dir.path().join("outside");
        fs::create_dir_all(root.join("a/b")).unwrap();
        fs::create_dir(&outside).unwrap();
        fs::write(root.join("a/b/x.txt"), "x").unwrap();
        let link = |target: &Path, name: &str| {
            std::os::unix::fs::symlink(target, root.join(name)).unwrap();
        };
        link(&outside, "l0");
        link(&outside, "a/l1");
        link(&outside, "a/b/l2");
        link(&root.join("a/b/x.txt"), "y.txt");
        link(&root.join("a/b/x.txt"), "z.txt");
        link(&root, "self");

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WholeWalk)
            .follow_symlinks(true)
            .path_filter(|p| p != Path::new("z.txt"))
            .build()
            .walk(ctx(&root));
        let recorded = |walk: &FsWalk| {
            let mut names: Vec<String> = walk
                .followed_links()
                .iter()
                .map(|link| match link {
                    FollowedLink::Directory(p) => {
                        format!("{}/", norm(p.strip_prefix(&root).unwrap()))
                    }
                    FollowedLink::File(p) => norm(p.strip_prefix(&root).unwrap()),
                })
                .collect();
            names.sort();
            names
        };

        // The first call reads the root and returns the cycle that `self` makes.
        let first = walk.next().await.unwrap();
        assert_eq!(first.unwrap_err().kind(), WalkErrorKind::SymlinkCycle);
        assert_eq!(recorded(&walk), ["l0/", "y.txt"]);

        // The second call reads `a`, `a/b`, and the target of `a/b/l2` before it returns a file.
        let second = walk.next().await.unwrap().unwrap();
        assert_eq!(norm(second.relative_path()), "a/b/x.txt");
        assert_eq!(recorded(&walk), ["a/b/l2/", "a/l1/"]);
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_cycle_deep_in_subtree() {
        use tokio::time::{timeout, Duration};

        let dir = tempdir().unwrap();
        // Clean subtree
        fs::create_dir(dir.path().join("clean")).unwrap();
        fs::write(dir.path().join("clean/a.txt"), "").unwrap();
        // Dirty subtree with x↔y cycle
        fs::create_dir_all(dir.path().join("dirty/x")).unwrap();
        fs::create_dir(dir.path().join("dirty/y")).unwrap();
        std::os::unix::fs::symlink(dir.path().join("dirty/y"), dir.path().join("dirty/x/to_y"))
            .unwrap();
        std::os::unix::fs::symlink(dir.path().join("dirty/x"), dir.path().join("dirty/y/to_x"))
            .unwrap();

        let walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .build()
            .walk(ctx(dir.path()));
        let result = timeout(Duration::from_secs(5), collect_entries(walk)).await;
        let (entries, errors) = result.expect("walk should terminate");

        assert!(
            entries
                .iter()
                .any(|e| e.relative_path() == Path::new("clean/a.txt")),
            "clean subtree should be walked"
        );
        assert!(
            errors
                .iter()
                .any(|e| e.kind() == WalkErrorKind::SymlinkCycle),
            "dirty subtree should produce SymlinkCycle"
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_broken_symlink_at_root_with_follow() {
        let dir = tempdir().unwrap();
        let broken_link = dir.path().join("broken_root");
        std::os::unix::fs::symlink("/nonexistent/target/xyz", &broken_link).unwrap();

        let mut walk = walker()
            .follow_symlinks(true)
            .build()
            .walk(ctx(&broken_link));
        let first = walk.next().await;
        match first {
            Some(Err(err)) => assert!(err.is_fatal(), "broken symlink root should be fatal"),
            other => panic!("expected fatal error, got {other:?}"),
        }
        assert!(walk.next().await.is_none());
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_broken_symlink_at_root_with_canonicalize() {
        let dir = tempdir().unwrap();
        let broken_link = dir.path().join("broken_root");
        std::os::unix::fs::symlink("/nonexistent/target/xyz", &broken_link).unwrap();

        let mut walk = walker()
            .canonicalize_root(true)
            .build()
            .walk(ctx(&broken_link));
        let first = walk.next().await;
        match first {
            Some(Err(err)) => assert!(
                err.is_fatal(),
                "canonicalize of broken symlink should be fatal"
            ),
            other => panic!("expected fatal error, got {other:?}"),
        }
        assert!(walk.next().await.is_none());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_filter_receives_correct_relative_path() {
        let dir = tempdir().unwrap();
        fs::create_dir(dir.path().join("sub")).unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::write(dir.path().join("sub/nested.txt"), "").unwrap();

        let collected = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let collected_clone = std::sync::Arc::clone(&collected);

        let walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .filter(move |entry| {
                collected_clone
                    .lock()
                    .unwrap()
                    .push(entry.relative_path().to_owned());
                true
            })
            .build()
            .walk(ctx(dir.path()));
        let _ = collect_entries(walk).await;

        let mut paths = collected.lock().unwrap().clone();
        paths.sort();
        assert_eq!(
            paths,
            vec![PathBuf::from("sub/nested.txt"), PathBuf::from("top.txt")]
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_symlink_metadata_is_target() {
        let dir = tempdir().unwrap();
        let content = "hello world, this is test content";
        fs::write(dir.path().join("real.txt"), content).unwrap();
        std::os::unix::fs::symlink(dir.path().join("real.txt"), dir.path().join("link.txt"))
            .unwrap();

        let walk = walker()
            .follow_symlinks(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty());

        let link_entry = entries
            .iter()
            .find(|e| e.relative_path() == Path::new("link.txt"))
            .expect("link.txt should be yielded");
        assert_eq!(
            link_entry.metadata().map(|m| m.len()),
            Some(content.len() as u64),
            "symlink metadata should reflect target file size"
        );
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_max_depth_explicit_boundaries() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir(dir.path().join("a")).unwrap();
        fs::write(dir.path().join("a/mid.txt"), "").unwrap();
        fs::create_dir(dir.path().join("a/b")).unwrap();
        fs::write(dir.path().join("a/b/deep.txt"), "").unwrap();
        fs::create_dir(dir.path().join("a/b/c")).unwrap();
        fs::write(dir.path().join("a/b/c/bottom.txt"), "").unwrap();

        // max_depth(0): only root contents
        let (e, _) = collect_entries(
            walker()
                .max_depth(0)
                .sort(SortOrder::WithinDirectory)
                .build()
                .walk(ctx(dir.path())),
        )
        .await;
        let names: Vec<_> = e.iter().map(|e| norm(e.relative_path())).collect();
        assert_eq!(names, vec!["top.txt"]);

        // max_depth(1): root + one level
        let (e, _) = collect_entries(
            walker()
                .max_depth(1)
                .sort(SortOrder::WithinDirectory)
                .build()
                .walk(ctx(dir.path())),
        )
        .await;
        let mut names: Vec<_> = e.iter().map(|e| norm(e.relative_path())).collect();
        names.sort();
        assert_eq!(names, vec!["a/mid.txt", "top.txt"]);

        // max_depth(2): root + two levels
        let (e, _) = collect_entries(
            walker()
                .max_depth(2)
                .sort(SortOrder::WithinDirectory)
                .build()
                .walk(ctx(dir.path())),
        )
        .await;
        let mut names: Vec<_> = e.iter().map(|e| norm(e.relative_path())).collect();
        names.sort();
        assert_eq!(names, vec!["a/b/deep.txt", "a/mid.txt", "top.txt"]);

        // max_depth(3): all files
        let (e, _) = collect_entries(
            walker()
                .max_depth(3)
                .sort(SortOrder::WithinDirectory)
                .build()
                .walk(ctx(dir.path())),
        )
        .await;
        let mut names: Vec<_> = e.iter().map(|e| norm(e.relative_path())).collect();
        names.sort();
        assert_eq!(
            names,
            vec!["a/b/c/bottom.txt", "a/b/deep.txt", "a/mid.txt", "top.txt"]
        );
    }

    #[cfg_attr(miri, ignore)]
    #[test]
    fn test_fswalker_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<FsWalker>();
        assert_send_sync::<FsWalk>();
        assert_send_sync::<FsWalkContext>();
        assert_send_sync::<FsWalkerBuilder>();
        assert_send_sync::<FsWalkContextBuilder>();
    }

    // --- try_claim_subtree / is_exhausted tests ---

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_try_claim_subtree_returns_none_on_empty_walk() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "").unwrap();

        let mut walk = walker().build().walk(ctx(dir.path()));
        while walk.next().await.is_some() {}
        assert!(walk.try_claim_subtree().is_none());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_try_claim_subtree_returns_none_on_done_walk() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "").unwrap();

        let mut walk = walker().build().walk(ctx(dir.path()));
        while walk.next().await.is_some() {}
        assert!(walk.is_done());
        assert!(walk.try_claim_subtree().is_none());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_is_exhausted_on_fresh_walk() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "").unwrap();

        let walk = walker().build().walk(ctx(dir.path()));
        // Root is pending, so not exhausted
        assert!(!walk.is_exhausted());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_is_exhausted_after_full_drain() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "").unwrap();

        let mut walk = walker().build().walk(ctx(dir.path()));
        while walk.next().await.is_some() {}
        assert!(walk.is_exhausted());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_is_exhausted_matches_next_none() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "").unwrap();
        fs::create_dir(dir.path().join("sub")).unwrap();
        fs::write(dir.path().join("sub/b.txt"), "").unwrap();

        let mut walk = walker().recursive(true).build().walk(ctx(dir.path()));
        // Before calling next, not exhausted (root is pending)
        assert!(!walk.is_exhausted());
        // Drain
        while walk.next().await.is_some() {}
        // After next() returns None, is_exhausted is true
        assert!(walk.is_exhausted());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_claim_subtree_after_root_read() {
        let dir = tempdir().unwrap();
        fs::create_dir(dir.path().join("sub1")).unwrap();
        fs::create_dir(dir.path().join("sub2")).unwrap();
        fs::create_dir(dir.path().join("sub3")).unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        // Read root: next() reads the root dir, populating pending_dirs with
        // sub1, sub2, sub3 and ready_files with top.txt. First call yields top.txt.
        let entry = walk.next().await.unwrap().unwrap();
        assert_eq!(entry.relative_path(), Path::new("top.txt"));

        // Pending_dirs has 3 entries; can claim while >= 2 remain.
        assert!(walk.try_claim_subtree().is_some()); // claims sub1, [sub2, sub3] remain
        assert!(walk.try_claim_subtree().is_some()); // claims sub2, [sub3] remains
        assert!(walk.try_claim_subtree().is_none()); // only sub3 left, no split
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_parent_does_not_yield_from_claimed_subtree() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir(dir.path().join("sub")).unwrap();
        fs::write(dir.path().join("sub/child.txt"), "").unwrap();
        fs::create_dir(dir.path().join("other")).unwrap();
        fs::write(dir.path().join("other/keep.txt"), "").unwrap();

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        // Read root to populate pending_dirs with [other, sub] (sorted).
        let _ = walk.next().await; // yields top.txt

        // Claim "other" (first in pending_dirs after sort).
        let claimed = walk.try_claim_subtree().unwrap();

        // Parent should yield only entries from "sub", not from "other".
        let (parent_entries, _) = collect_entries(walk).await;
        let parent_paths: Vec<_> = parent_entries
            .iter()
            .map(|e| norm(e.relative_path()))
            .collect();
        assert_eq!(parent_paths, vec!["sub/child.txt"]);

        // Claimed walk yields entries from "other".
        let (claimed_entries, _) = collect_entries(claimed).await;
        let claimed_paths: Vec<_> = claimed_entries
            .iter()
            .map(|e| norm(e.relative_path()))
            .collect();
        assert_eq!(claimed_paths, vec!["other/keep.txt"]);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_claimed_subtree_yields_all_descendants() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir_all(dir.path().join("sub/deep")).unwrap();
        fs::write(dir.path().join("sub/a.txt"), "").unwrap();
        fs::write(dir.path().join("sub/deep/b.txt"), "").unwrap();
        // Sibling subdir to allow claiming "sub".
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let _ = walk.next().await; // yields top.txt; pending_dirs = [sub, zz_unrelated]

        let claimed = walk.try_claim_subtree().unwrap(); // claims sub
        let (entries, _) = collect_entries(claimed).await;
        let mut names: Vec<_> = entries.iter().map(|e| norm(e.relative_path())).collect();
        names.sort();
        assert_eq!(names, vec!["sub/a.txt", "sub/deep/b.txt"]);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_relative_path_consistent_across_parent_and_claim() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("root_file.txt"), "").unwrap();
        fs::create_dir_all(dir.path().join("c/d")).unwrap();
        fs::write(dir.path().join("c/d/file.txt"), "").unwrap();
        // Sibling subdir to allow claiming.
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let _ = walk.next().await; // yields root_file.txt; pending_dirs = [c, zz_unrelated]

        let claimed = walk.try_claim_subtree().unwrap(); // claims c
        let (entries, _) = collect_entries(claimed).await;
        assert_eq!(entries.len(), 1);
        // relative_path is from original root, not from "c"
        assert_eq!(entries[0].relative_path(), Path::new("c/d/file.txt"));
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_nested_claim() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir_all(dir.path().join("a/b")).unwrap();
        fs::create_dir(dir.path().join("a/sibling")).unwrap();
        fs::write(dir.path().join("a/mid.txt"), "").unwrap();
        fs::write(dir.path().join("a/b/deep.txt"), "").unwrap();
        fs::write(dir.path().join("a/sibling/keep.txt"), "").unwrap();
        // Sibling at root to allow claiming "a".
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let _ = walk.next().await; // yields top.txt; pending_dirs = [a, zz_unrelated]

        let mut claimed_a = walk.try_claim_subtree().unwrap(); // claims a
                                                               // Read "a": yields mid.txt, pending_dirs gets [b, sibling]
        let entry = claimed_a.next().await.unwrap().unwrap();
        assert_eq!(entry.relative_path(), Path::new("a/mid.txt"));

        // Now claim "b" from claimed_a (sorted: b before sibling).
        let claimed_b = claimed_a.try_claim_subtree().unwrap();
        let (b_entries, _) = collect_entries(claimed_b).await;
        assert_eq!(b_entries.len(), 1);
        assert_eq!(b_entries[0].relative_path(), Path::new("a/b/deep.txt"));

        // claimed_a still has "sibling" left.
        let (rest, _) = collect_entries(claimed_a).await;
        let rest_paths: Vec<_> = rest.iter().map(|e| norm(e.relative_path())).collect();
        assert_eq!(rest_paths, vec!["a/sibling/keep.txt"]);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_parallel_vs_serial_yields_same_entries() {
        use std::collections::HashSet;

        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir(dir.path().join("a")).unwrap();
        fs::write(dir.path().join("a/a1.txt"), "").unwrap();
        fs::write(dir.path().join("a/a2.txt"), "").unwrap();
        fs::create_dir(dir.path().join("b")).unwrap();
        fs::write(dir.path().join("b/b1.txt"), "").unwrap();
        fs::create_dir(dir.path().join("b/c")).unwrap();
        fs::write(dir.path().join("b/c/c1.txt"), "").unwrap();

        // Serial
        let walk = walker().recursive(true).build().walk(ctx(dir.path()));
        let (serial_entries, _) = collect_entries(walk).await;
        let serial_set: HashSet<_> = serial_entries
            .iter()
            .map(|e| norm(e.relative_path()))
            .collect();

        // Parallel: claim all subtrees
        let mut walk = walker().recursive(true).build().walk(ctx(dir.path()));
        let entry = walk.next().await.unwrap().unwrap(); // top.txt
        let mut parallel_set: HashSet<String> = HashSet::new();
        parallel_set.insert(norm(entry.relative_path()));

        // Claim all available subtrees and drain them
        let mut subtrees = Vec::new();
        while let Some(sub) = walk.try_claim_subtree() {
            subtrees.push(sub);
        }
        for sub in subtrees {
            let (entries, _) = collect_entries(sub).await;
            for e in entries {
                parallel_set.insert(norm(e.relative_path()));
            }
        }
        // Drain parent remainder
        let (remaining, _) = collect_entries(walk).await;
        for e in remaining {
            parallel_set.insert(norm(e.relative_path()));
        }

        assert_eq!(serial_set, parallel_set);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_filter_applied_in_claimed_subtrees() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::write(dir.path().join("top.log"), "").unwrap();
        fs::create_dir(dir.path().join("sub")).unwrap();
        fs::write(dir.path().join("sub/a.txt"), "").unwrap();
        fs::write(dir.path().join("sub/b.log"), "").unwrap();
        // Sibling subdir to allow claiming "sub".
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "txt"))
            .build()
            .walk(ctx(dir.path()));

        // Read root: yields top.txt (top.log filtered out).
        let entry = walk.next().await.unwrap().unwrap();
        assert_eq!(entry.relative_path(), Path::new("top.txt"));

        // Claim "sub" subtree.
        let claimed = walk.try_claim_subtree().unwrap();
        let (entries, _) = collect_entries(claimed).await;
        // Only a.txt should pass filter, b.log should be filtered.
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].relative_path(), Path::new("sub/a.txt"));
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_max_depth_honored_across_splits() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("d0.txt"), "").unwrap();
        fs::create_dir(dir.path().join("a")).unwrap();
        fs::write(dir.path().join("a/d1.txt"), "").unwrap();
        fs::create_dir(dir.path().join("a/b")).unwrap();
        fs::write(dir.path().join("a/b/d2.txt"), "").unwrap();
        fs::create_dir(dir.path().join("a/b/c")).unwrap();
        fs::write(dir.path().join("a/b/c/d3.txt"), "").unwrap();
        // Sibling subdir to allow claiming "a".
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        // max_depth=2: should yield d0.txt, a/d1.txt, a/b/d2.txt but NOT a/b/c/d3.txt.
        let mut walk = walker()
            .max_depth(2)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let entry = walk.next().await.unwrap().unwrap();
        assert_eq!(entry.relative_path(), Path::new("d0.txt"));

        // Claim subtree "a" (sorted before zz_unrelated).
        let claimed = walk.try_claim_subtree().unwrap();
        let (entries, _) = collect_entries(claimed).await;
        let mut names: Vec<_> = entries.iter().map(|e| norm(e.relative_path())).collect();
        names.sort();
        // a/d1.txt (depth 1) and a/b/d2.txt (depth 2) should be yielded.
        // a/b/c/d3.txt (depth 3) should NOT.
        assert_eq!(names, vec!["a/b/d2.txt", "a/d1.txt"]);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_sort_within_claimed_subtree() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir(dir.path().join("sub")).unwrap();
        fs::write(dir.path().join("sub/zebra.txt"), "").unwrap();
        fs::write(dir.path().join("sub/apple.txt"), "").unwrap();
        fs::write(dir.path().join("sub/mango.txt"), "").unwrap();
        // Sibling subdir to allow claiming "sub".
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let _ = walk.next().await; // top.txt; pending_dirs = [sub, zz_unrelated]

        let claimed = walk.try_claim_subtree().unwrap(); // claims sub
        let (entries, _) = collect_entries(claimed).await;
        let names: Vec<_> = entries.iter().map(|e| norm(e.relative_path())).collect();
        assert_eq!(
            names,
            vec!["sub/apple.txt", "sub/mango.txt", "sub/zebra.txt"]
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_symlink_cycle_detection_in_claimed_subtree() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        let sub = dir.path().join("sub");
        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("file.txt"), "").unwrap();
        // Create symlink back to root inside sub.
        std::os::unix::fs::symlink(dir.path(), sub.join("link_to_root")).unwrap();
        // Sibling subdir to allow claiming "sub".
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        let mut walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let _ = walk.next().await; // top.txt; pending_dirs = [sub, zz_unrelated]

        let claimed = walk.try_claim_subtree().unwrap(); // claims sub
        let (entries, errors) = collect_entries(claimed).await;

        // Should yield file.txt from sub.
        assert!(entries
            .iter()
            .any(|e| norm(e.relative_path()) == "sub/file.txt"));
        // Should detect cycle.
        assert!(
            errors
                .iter()
                .any(|e| e.kind() == WalkErrorKind::SymlinkCycle),
            "expected SymlinkCycle in claimed subtree"
        );
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_follow_symlinks_applies_to_claimed_subtrees() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        let sub = dir.path().join("sub");
        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("real.txt"), "").unwrap();
        std::os::unix::fs::symlink(sub.join("real.txt"), sub.join("link.txt")).unwrap();
        // Sibling subdir to allow claiming "sub".
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        let mut walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let _ = walk.next().await; // top.txt; pending_dirs = [sub, zz_unrelated]

        let claimed = walk.try_claim_subtree().unwrap(); // claims sub
        let (entries, errors) = collect_entries(claimed).await;
        assert!(errors.is_empty());
        // Both real.txt and link.txt should be yielded.
        assert_eq!(entries.len(), 2);
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_fatal_error_in_claimed_subtree_does_not_affect_parent() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir(dir.path().join("good")).unwrap();
        fs::write(dir.path().join("good/ok.txt"), "").unwrap();
        let bad = dir.path().join("bad");
        fs::create_dir(&bad).unwrap();
        fs::write(bad.join("hidden.txt"), "").unwrap();
        fs::set_permissions(&bad, fs::Permissions::from_mode(0o000)).unwrap();
        // Third sibling so we can claim "bad" and "good" while still leaving
        // a pending directory in the parent.
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        // Check if we can actually trigger permission denied (not running as root)
        let can_read = std::fs::read_dir(&bad).is_ok();
        if can_read {
            fs::set_permissions(&bad, fs::Permissions::from_mode(0o755)).unwrap();
            return; // running as root, skip test
        }

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let entry = walk.next().await.unwrap().unwrap();
        assert_eq!(entry.relative_path(), Path::new("top.txt"));

        // Claim "bad" subtree (sorted: bad comes before good)
        let mut claimed_bad = walk.try_claim_subtree().unwrap();
        // Claim "good" subtree
        let claimed_good = walk.try_claim_subtree().unwrap();

        // Bad subtree produces an error and then terminates
        let result = claimed_bad.next().await;
        assert!(matches!(result, Some(Err(_))));
        // After the error, the claimed walk is done
        assert!(claimed_bad.next().await.is_none());
        assert!(claimed_bad.is_done());

        // Good subtree should work fine, unaffected by bad subtree's error
        let (good_entries, good_errors) = collect_entries(claimed_good).await;
        assert!(good_errors.is_empty());
        assert_eq!(good_entries.len(), 1);
        assert_eq!(good_entries[0].relative_path(), Path::new("good/ok.txt"));

        // Restore permissions for cleanup
        fs::set_permissions(&bad, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_non_fatal_error_in_claimed_subtree() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        let sub = dir.path().join("sub");
        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("real.txt"), "").unwrap();
        std::os::unix::fs::symlink("/nonexistent/target/xyz", sub.join("broken")).unwrap();
        // Sibling subdir to allow claiming "sub".
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        let mut walk = walker()
            .recursive(true)
            .follow_symlinks(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let _ = walk.next().await; // top.txt; pending_dirs = [sub, zz_unrelated]

        let claimed = walk.try_claim_subtree().unwrap(); // claims sub
        let (entries, errors) = collect_entries(claimed).await;

        // Should yield real.txt.
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].relative_path(), Path::new("sub/real.txt"));
        // Should have non-fatal error for broken symlink.
        assert_eq!(errors.len(), 1);
        assert!(!errors[0].is_fatal());
        assert_eq!(errors[0].kind(), WalkErrorKind::BrokenSymlink);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_claim_when_ready_files_non_empty() {
        let dir = tempdir().unwrap();
        // Root has both files and subdirs.
        fs::write(dir.path().join("a.txt"), "").unwrap();
        fs::write(dir.path().join("b.txt"), "").unwrap();
        fs::create_dir(dir.path().join("sub")).unwrap();
        fs::write(dir.path().join("sub/c.txt"), "").unwrap();
        // Sibling subdir to allow claiming "sub".
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        // First next() reads root: files [a.txt, b.txt] go to ready_files,
        // [sub, zz_unrelated] go to pending_dirs. Returns a.txt.
        let entry = walk.next().await.unwrap().unwrap();
        assert_eq!(entry.relative_path(), Path::new("a.txt"));

        // Claim subtree - should NOT disturb ready_files (b.txt still there).
        let claimed = walk.try_claim_subtree().unwrap(); // claims sub

        // Parent should still yield b.txt next.
        let entry = walk.next().await.unwrap().unwrap();
        assert_eq!(entry.relative_path(), Path::new("b.txt"));

        // Claimed should yield c.txt.
        let (entries, _) = collect_entries(claimed).await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].relative_path(), Path::new("sub/c.txt"));
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_claim_empty_dir_subtree() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir(dir.path().join("empty")).unwrap();
        // Sibling subdir to allow claiming "empty".
        fs::create_dir(dir.path().join("zz_unrelated")).unwrap();

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let _ = walk.next().await; // top.txt; pending_dirs = [empty, zz_unrelated]

        let mut claimed = walk.try_claim_subtree().unwrap(); // claims empty
        assert!(claimed.next().await.is_none());
        assert!(claimed.is_exhausted());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_root_that_is_empty_dir() {
        let dir = tempdir().unwrap();

        let mut walk = walker().build().walk(ctx(dir.path()));
        assert!(walk.next().await.is_none());
        assert!(walk.is_exhausted());
        assert!(walk.try_claim_subtree().is_none());
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_try_claim_subtree_is_fifo_with_next() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("top.txt"), "").unwrap();
        fs::create_dir(dir.path().join("aaa")).unwrap();
        fs::write(dir.path().join("aaa/a.txt"), "").unwrap();
        fs::create_dir(dir.path().join("bbb")).unwrap();
        fs::write(dir.path().join("bbb/b.txt"), "").unwrap();
        fs::create_dir(dir.path().join("ccc")).unwrap();
        fs::write(dir.path().join("ccc/c.txt"), "").unwrap();
        // 4th sibling so we can claim 3 while always leaving >= 2 pending.
        fs::create_dir(dir.path().join("ddd")).unwrap();
        fs::write(dir.path().join("ddd/d.txt"), "").unwrap();

        // With sort, pending_dirs after root read will be [aaa, bbb, ccc, ddd].
        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let _ = walk.next().await; // top.txt

        // Claims should come in FIFO order (same as next() would visit).
        let claimed1 = walk.try_claim_subtree().unwrap();
        let claimed2 = walk.try_claim_subtree().unwrap();
        let claimed3 = walk.try_claim_subtree().unwrap();

        let (e1, _) = collect_entries(claimed1).await;
        let (e2, _) = collect_entries(claimed2).await;
        let (e3, _) = collect_entries(claimed3).await;

        assert_eq!(e1[0].relative_path(), Path::new("aaa/a.txt"));
        assert_eq!(e2[0].relative_path(), Path::new("bbb/b.txt"));
        assert_eq!(e3[0].relative_path(), Path::new("ccc/c.txt"));
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_mixed_claim_and_next_interleaved() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.txt"), "").unwrap();
        fs::write(dir.path().join("b.txt"), "").unwrap();
        fs::create_dir(dir.path().join("sub1")).unwrap();
        fs::write(dir.path().join("sub1/s1.txt"), "").unwrap();
        fs::create_dir(dir.path().join("sub2")).unwrap();
        fs::write(dir.path().join("sub2/s2.txt"), "").unwrap();
        fs::create_dir(dir.path().join("sub3")).unwrap();
        fs::write(dir.path().join("sub3/s3.txt"), "").unwrap();

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));

        // 1. First next() reads root: ready_files=[a.txt, b.txt], pending_dirs=[sub1, sub2, sub3]
        let e1 = walk.next().await.unwrap().unwrap();
        assert_eq!(e1.relative_path(), Path::new("a.txt"));

        // 2. Second next() yields b.txt from ready_files
        let e2 = walk.next().await.unwrap().unwrap();
        assert_eq!(e2.relative_path(), Path::new("b.txt"));

        // 3. After yielding root files, 3 pending subdirs remain
        assert!(!walk.is_exhausted());

        // 4. Third next() pops sub1 from pending_dirs, reads it, yields s1.txt
        let e3 = walk.next().await.unwrap().unwrap();
        assert_eq!(norm(e3.relative_path()), "sub1/s1.txt");

        // 5. try_claim_subtree() claims sub2 (next in BFS queue)
        let claimed = walk.try_claim_subtree().unwrap();

        // 6. Parent's next() skips sub2 (claimed), pops sub3, yields s3.txt
        let e4 = walk.next().await.unwrap().unwrap();
        assert_eq!(norm(e4.relative_path()), "sub3/s3.txt");

        // 7. Parent exhausted
        assert!(walk.next().await.is_none());

        // 8. Claimed walk yields s2.txt exactly once, then None
        let (claimed_entries, claimed_errors) = collect_entries(claimed).await;
        assert!(claimed_errors.is_empty());
        assert_eq!(claimed_entries.len(), 1);
        assert_eq!(norm(claimed_entries[0].relative_path()), "sub2/s2.txt");

        // 9. Total entries: exactly the 5 files, no duplicates, no missing
        let all: Vec<_> = [
            norm(e1.relative_path()),
            norm(e2.relative_path()),
            norm(e3.relative_path()),
            norm(e4.relative_path()),
            norm(claimed_entries[0].relative_path()),
        ]
        .into_iter()
        .collect();
        assert_eq!(
            all,
            vec![
                "a.txt",
                "b.txt",
                "sub1/s1.txt",
                "sub3/s3.txt",
                "sub2/s2.txt"
            ]
        );
        let as_set: std::collections::HashSet<_> = all.into_iter().collect();
        assert_eq!(as_set.len(), 5);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_parallel_walks_run_concurrently() {
        use std::collections::HashSet;

        let dir = tempdir().unwrap();
        // Build a moderate tree: 3 subdirs, each with 2 nested subdirs, each with files
        for i in 0..3 {
            let sub = dir.path().join(format!("dir{i}"));
            fs::create_dir(&sub).unwrap();
            for j in 0..3 {
                fs::write(sub.join(format!("file{j}.txt")), "").unwrap();
            }
            for j in 0..2 {
                let nested = sub.join(format!("nested{j}"));
                fs::create_dir(&nested).unwrap();
                for k in 0..3 {
                    fs::write(nested.join(format!("deep{k}.txt")), "").unwrap();
                }
            }
        }
        // Root-level files
        for i in 0..3 {
            fs::write(dir.path().join(format!("root{i}.txt")), "").unwrap();
        }
        // Total: 3 root files + 3 dirs * (3 files + 2 nested * 3 files) = 3 + 3*9 = 30 files

        // Serial walk for reference
        let serial_walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        let (serial_entries, _) = collect_entries(serial_walk).await;
        let serial_set: HashSet<String> = serial_entries
            .iter()
            .map(|e| norm(e.relative_path()))
            .collect();
        assert_eq!(serial_set.len(), 30);

        // Parallel walk: prime, claim all subtrees, spawn concurrently
        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));
        // Prime: first next() reads root, populating pending_dirs
        let first = walk.next().await.unwrap().unwrap();
        let first_path = norm(first.relative_path());

        // Claim all available subtrees
        let mut claimed = Vec::new();
        while let Some(sub) = walk.try_claim_subtree() {
            claimed.push(sub);
        }

        // Spawn parent and all claimed subtrees concurrently
        let parent_task = tokio::spawn(async move { collect_entries(walk).await });
        let sub_tasks: Vec<_> = claimed
            .into_iter()
            .map(|sub| tokio::spawn(async move { collect_entries(sub).await }))
            .collect();

        // Await all concurrently
        let (parent_entries, _) = parent_task.await.expect("parent task panicked");
        let sub_results: Vec<_> = futures_util::future::join_all(sub_tasks).await;

        // Combine all entries
        let mut parallel_set: HashSet<String> = HashSet::new();
        parallel_set.insert(first_path);
        for e in &parent_entries {
            parallel_set.insert(norm(e.relative_path()));
        }
        for result in sub_results {
            let (entries, _) = result.expect("subtree task panicked");
            for e in &entries {
                parallel_set.insert(norm(e.relative_path()));
            }
        }

        assert_eq!(
            parallel_set, serial_set,
            "concurrent walks must yield the same entries as serial walk"
        );
    }

    // A links-only walk yields nothing and still records every link it follows, in both kinds.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_links_only_walk_records_links_and_yields_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::create_dir(root.join("real")).unwrap();
        std::fs::write(root.join("real/a.txt"), b"x").unwrap();
        std::os::unix::fs::symlink(root.join("real"), root.join("dlink")).unwrap();
        std::os::unix::fs::symlink(root.join("real/a.txt"), root.join("flink")).unwrap();
        let mut walk = FsWalker::builder()
            .recursive(true)
            .follow_symlinks(true)
            .include_special_files(true)
            .links_only(true)
            .build()
            .walk(FsWalkContext::builder().root(root).build());
        let mut yielded = 0;
        let mut followed = Vec::new();
        while let Some(next) = walk.next().await {
            next.expect("the walk does not fail");
            yielded += 1;
            followed.extend(walk.followed_links().iter().map(|l| format!("{l:?}")));
        }
        followed.extend(walk.followed_links().iter().map(|l| format!("{l:?}")));
        assert_eq!(yielded, 0, "a links-only walk yielded entries");
        assert_eq!(
            followed.len(),
            2,
            "the walk did not record both links: {followed:?}"
        );
    }

    // A links-only walk holds the unread directories of each directory on its current path. The
    // tree here is 100 directories wide and 2 deep. The path holds the root and one directory
    // below it, so the walk holds at most 99 + 100 directories, and never all 10,000.
    #[cfg(unix)]
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn a_links_only_scan_queues_about_as_many_directories_as_the_tree_is_deep() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for i in 0..100 {
            for j in 0..100 {
                std::fs::create_dir_all(root.join(format!("d{i:03}/e{j:03}"))).unwrap();
            }
        }
        let mut walk = FsWalker::builder()
            .recursive(true)
            .follow_symlinks(true)
            .include_special_files(true)
            .links_only(true)
            .sort(SortOrder::Native)
            .build()
            .walk(FsWalkContext::builder().root(root).build());
        let mut most = 0;
        loop {
            let done = walk.read_dirs(64);
            if let Cursor::Breadth { pending_dirs, .. } = &walk.cursor {
                most = most.max(pending_dirs.len());
            }
            if done {
                break;
            }
        }
        assert!(most < 200, "the queue peaked at {most}");
    }

    // The oracle the other ordering tests compare against goes through `to_string_lossy`, so it
    // cannot express a name that is not valid UTF-8 — both such names become the same string. The
    // comparator works on bytes, which is what keeps two names differing only in their invalid bytes
    // apart, so it is compared here against the byte order directly.
    #[cfg(unix)]
    #[test]
    fn the_comparator_orders_names_that_are_not_valid_utf8_by_byte() {
        use std::os::unix::ffi::OsStrExt;

        let child = |bytes: &[u8]| {
            Child::Dir(PendingDir {
                path: PathBuf::from(std::ffi::OsStr::from_bytes(bytes)),
                depth: 1,
                ancestor_handles: Vec::new(),
            })
        };

        // 0xFE and 0xFF cannot begin a valid UTF-8 sequence, and `to_string_lossy` maps both to the
        // replacement character, so a lossy comparison reads them as equal.
        let lower = child(b"a-\xfe.txt");
        let upper = child(b"a-\xff.txt");
        assert_eq!(cmp_key_form(&lower, &upper), Ordering::Less);
        assert_eq!(cmp_key_form(&upper, &lower), Ordering::Greater);
        assert_eq!(
            lower.path().to_string_lossy(),
            upper.path().to_string_lossy(),
            "the oracle cannot tell these apart, which is why this test exists"
        );
    }

    // --- whole-walk order tests ---

    // Entries must be emitted in UTF-8 byte order, as ListObjectsV2 returns keys.
    fn assert_whole_walk_order(entries: &[FsEntry]) {
        let emitted: Vec<String> = entries.iter().map(|e| norm(e.relative_path())).collect();
        let mut expected = emitted.clone();
        expected.sort();
        assert_eq!(emitted, expected, "walk must emit keys in UTF-8 byte order");
    }

    fn emitted(entries: &[FsEntry]) -> Vec<String> {
        entries.iter().map(|e| norm(e.relative_path())).collect()
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_whole_walk_places_nested_before_sibling() {
        let dir = tempdir().unwrap();
        fs::create_dir(dir.path().join("a")).unwrap();
        fs::write(dir.path().join("a/c"), "").unwrap();
        fs::write(dir.path().join("az.txt"), "").unwrap();

        let walk = walker()
            .recursive(true)
            .sort(SortOrder::WholeWalk)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty(), "unexpected errors: {errors:?}");

        // 'z' (0x7A) > '/' (0x2F), so the nested key comes first.
        assert_eq!(emitted(&entries), vec!["a/c", "az.txt"]);
        assert_whole_walk_order(&entries);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_whole_walk_orders_a_shared_prefix() {
        let dir = tempdir().unwrap();
        fs::create_dir(dir.path().join("test")).unwrap();
        fs::write(dir.path().join("test/inner.txt"), "").unwrap();
        fs::write(dir.path().join("test-123.txt"), "").unwrap();
        fs::write(dir.path().join("test.txt"), "").unwrap();
        fs::write(dir.path().join("test0.txt"), "").unwrap();

        let walk = walker()
            .recursive(true)
            .sort(SortOrder::WholeWalk)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty(), "unexpected errors: {errors:?}");

        // Divergent bytes: '-' 0x2D, '.' 0x2E, '/' 0x2F, '0' 0x30.
        assert_eq!(
            emitted(&entries),
            vec!["test-123.txt", "test.txt", "test/inner.txt", "test0.txt"]
        );
        assert_whole_walk_order(&entries);
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_whole_walk_orders_across_depths() {
        let dir = tempdir().unwrap();
        fs::create_dir_all(dir.path().join("b/c")).unwrap();
        fs::write(dir.path().join("b/c/d.txt"), "").unwrap();
        fs::write(dir.path().join("b/z.txt"), "").unwrap();
        fs::write(dir.path().join("b.txt"), "").unwrap();
        fs::write(dir.path().join("ba.txt"), "").unwrap();

        let walk = walker()
            .recursive(true)
            .sort(SortOrder::WholeWalk)
            .build()
            .walk(ctx(dir.path()));
        let (entries, errors) = collect_entries(walk).await;
        assert!(errors.is_empty(), "unexpected errors: {errors:?}");

        assert_eq!(
            emitted(&entries),
            vec!["b.txt", "b/c/d.txt", "b/z.txt", "ba.txt"]
        );
        assert_whole_walk_order(&entries);
    }

    // Random tree; returns the file count. Fragments bracket '/' (0x2F) in byte
    // order, where interleaving matters. ASCII only until NFC/NFD is settled.
    fn build_random_tree(rng: &mut fastrand::Rng, root: &Path, depth: usize) -> usize {
        const FRAGMENTS: &[&str] = &[
            "a", "a.txt", "a-1", "a+1", "a 1", "a%1", "a#1", "a0", "az", "b", "b.dat", "bz",
        ];
        let mut files = 0;
        for _ in 0..rng.usize(1..=6) {
            let path = root.join(FRAGMENTS[rng.usize(..FRAGMENTS.len())]);
            if path.exists() {
                continue;
            }
            if depth > 0 && rng.bool() {
                fs::create_dir(&path).unwrap();
                files += build_random_tree(rng, &path, depth - 1);
            } else {
                fs::write(&path, "").unwrap();
                files += 1;
            }
        }
        files
    }

    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_whole_walk_order_holds_for_random_trees() {
        for seed in 0..32u64 {
            let mut rng = fastrand::Rng::with_seed(seed);
            let dir = tempdir().unwrap();
            let expected = build_random_tree(&mut rng, dir.path(), 3);

            let walk = walker()
                .recursive(true)
                .sort(SortOrder::WholeWalk)
                .build()
                .walk(ctx(dir.path()));
            let (entries, errors) = collect_entries(walk).await;
            assert!(
                errors.is_empty(),
                "seed {seed}: unexpected errors: {errors:?}"
            );
            assert_eq!(entries.len(), expected, "seed {seed}: wrong entry count");

            let keys = emitted(&entries);
            let mut sorted = keys.clone();
            sorted.sort();
            assert_eq!(keys, sorted, "seed {seed}: emitted out of key order");
        }
    }

    // Directories are read on demand, so removing an entry from a directory the
    // walk has not reached yet must not disturb it.
    #[cfg_attr(miri, ignore)]
    #[tokio::test]
    async fn test_walk_entry_removed_before_its_directory_is_read() {
        let dir = tempdir().unwrap();
        for sub in ["a", "b"] {
            fs::create_dir(dir.path().join(sub)).unwrap();
            for name in ["1", "2", "3"] {
                fs::write(dir.path().join(sub).join(name), "").unwrap();
            }
        }

        let mut walk = walker()
            .recursive(true)
            .sort(SortOrder::WithinDirectory)
            .build()
            .walk(ctx(dir.path()));

        // The first entry comes from `a`, so `b` is still unread.
        let first = walk.next().await.unwrap().unwrap();
        assert!(norm(first.relative_path()).starts_with("a/"));
        fs::remove_file(dir.path().join("b/2")).unwrap();

        let mut keys = vec![norm(first.relative_path())];
        while let Some(result) = walk.next().await {
            keys.push(norm(result.expect("walk must not fail").relative_path()));
        }
        keys.sort();
        assert_eq!(keys, vec!["a/1", "a/2", "a/3", "b/1", "b/3"]);
    }
}
