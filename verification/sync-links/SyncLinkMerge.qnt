// -*- mode: Bluespec; -*-
// A model of the merge in walk.rs Walk::next, and where each act the merge decides lands on disk.
// It covers links.md cases A, B, C and I, and the part of case L about the excluded link itself.
// Scenario "own_name" adds cases G and K, which cover what a link at a key's own name counts as
// on a download. SyncLinkDeletes.qnt covers the delete queue and the
// link scan.
//
// Each action points to the Rust code it describes. Paths are under aws-sdk-s3-transfer-manager/src/.
//
// A key is a pair (top, sub). Sub 0 is the top-level name itself, such as `photos`, and sub 1 is
// one key under it, such as `photos/y.jpg`. Keys sort by top, then by sub, as byte order does for these
// names. Each link to a folder points at a folder outside the root, and that folder holds the
// sub-1 file when content[top] is true. Lists start at index 0.
//
// The model leaves out the delete queue and the link scan's timing. Here the scan is done before
// the merge starts. The model also leaves out a link to a target inside the root, a link to a
// regular file, refused removals, a removed link changing the disk within the run, names like
// `link.txt` that sort between `link` and `link/`, read failures other than a link that `stat`
// answers ENOTDIR, a link to a socket, FIFO or device, and the walk errors the run records as
// failures. A `case` link yields nothing at its own spelling, so the model checks only the write
// half of case I. No act the path check applies to lands under a link the merge does not hold, so
// the check before a local delete or an upload read never stops an act here. Only the check
// before a download write does.
module SyncLinkMerge {
  const T: int                // how many top-level names the tree has
  const Scenario: str         // "none", or "own_name": what a link at a key's own name counts as
  const Variants: Set[str]    // the broken variants of the code to apply; Set() for none

  pure val Tops = 1.to(T)
  pure def Mut(v: str): bool = Variants.contains(v)
  pure val Own = Scenario == "own_name"

  // What stands at a top-level name in the local folder:
  //   none, file, dir   nothing, a regular file, a real folder
  //   link              a link to a folder outside the root
  //   excl              a link the filter excludes, to a folder outside the root
  //   case              a link whose name differs from the bucket's only by case. The walk yields
  //                     nothing at the bucket's name.
  // Scenario "own_name" adds these kinds:
  //   loop              a link to a folder that holds the root
  //   dangling          a link to nothing
  //   endless           a link into an endless chain of links, as unix reports it with ELOOP
  //   enotdir           a link through a file, such as `a.txt/`, which `stat` answers ENOTDIR
  pure val LinkKinds = Set("link", "excl", "case", "loop", "dangling", "endless", "enotdir")
  pure val ReachesNothing = Set("dangling", "endless", "enotdir")

  type Key = (int, int)
  // An entry has a key and an Obstruction. The Obstruction is "none", "unfollowed", "excluded" or
  // "linkdir".
  type Entry = { key: Key, ob: str }
  type Act = { op: str, key: Key }

  var way: str              // "upload" (local to bucket) or "download" (bucket to local)
  var follow: bool          // the follow setting
  var delMode: bool         // delete mode
  var mode: str             // the comparison mode: "default", or "no_overwrite"
  var kind: int -> str      // what stands at each local top-level name
  var content: int -> bool  // the folder at or behind each name holds the sub-1 file
  var bucket: Set[Key]      // the bucket's keys
  var src: List[Entry]      // the source stream, in key order
  var dst: List[Entry]      // the destination stream, in key order
  var si: int               // the source head: the index of the next source entry
  var di: int               // the destination head
  var sgap: Set[Key]        // the keys the source side holds (Side.gap)
  var dgap: Set[Key]        // the keys the destination side holds
  var acts: Set[Act]        // the reads, writes and deletes the run performed
  var done: bool            // the merge paired every key

  pure def E(t: int, s: int, ob: str): Entry = { key: (t, s), ob: ob }
  pure def Kid(t: int, c: int -> bool): List[Entry] = if (c.get(t)) [E(t, 1, "none")] else []
  // A hold on a name covers the name and every key under it. A hold below a name, as walk.rs
  // Stretches::below, leaves the name itself free.
  pure def NameAndBelow(t: int): Set[Key] = Set((t, 0), (t, 1))
  pure def Below(t: int): Set[Key] = Set((t, 1))

  // What the local walk yields at name t, in io/walk/fs.rs FsWalk::read_dir and io/key/stream.rs.
  // With following off, a link is one entry, UnfollowedLink. With following on, a link to a folder
  // is a LinkToDirectory entry, and the walk goes inside. A link the filter excludes is an
  // ExcludedLink marker in both settings, and the walk never resolves it. With following on, a loop
  // and a link that reaches nothing become a walk error. The walk yields a LinkToDirectory entry at
  // a loop's name, and nothing at the name of a link that reaches nothing.
  pure def LocalOf(t: int, k: int -> str, c: int -> bool, f: bool): List[Entry] =
    if (k.get(t) == "file") [E(t, 0, "none")]
    else if (k.get(t) == "dir") Kid(t, c)
    else if (k.get(t) == "link") { if (f) [E(t, 0, "linkdir")].concat(Kid(t, c)) else [E(t, 0, "unfollowed")] }
    else if (k.get(t) == "excl") { if (f and Mut("resolve_excluded")) Kid(t, c) else [E(t, 0, "excluded")] }
    else if (k.get(t) == "loop") { if (f) [E(t, 0, "linkdir")] else [E(t, 0, "unfollowed")] }
    else if (k.get(t).in(ReachesNothing)) { if (f) [] else [E(t, 0, "unfollowed")] }
    else []

  // The hold a walk error leaves on the destination, in operation/sync/walk.rs cost_of. A loop and a
  // link that reaches nothing hold only the keys below the name. FsWalk::read_dir files a link that
  // stat answers ENOTDIR as a link that reaches nothing. The variant enotdir_unreadable files it
  // as an unreadable target, which holds the name too. The variant no_below_hold drops the hold on
  // the keys below.
  pure def WalkHold(t: int, k: int -> str): Set[Key] =
    if (k.get(t) == "enotdir" and Mut("enotdir_unreadable")) NameAndBelow(t)
    else if (Mut("no_below_hold")) Set()
    else if (k.get(t).in(Set("loop").union(ReachesNothing))) Below(t)
    else Set()

  // The bucket listing. The filter excludes a link's own name on both sides, so the bucket key at
  // an excluded name is not listed. Keys under it are.
  pure def BucketOf(t: int, k: int -> str, b: Set[Key]): List[Entry] =
    (if (b.contains((t, 0)) and k.get(t) != "excl") [E(t, 0, "none")] else [])
      .concat(if (b.contains((t, 1))) [E(t, 1, "none")] else [])

  pure def LocalList(k: int -> str, c: int -> bool, f: bool): List[Entry] =
    range(1, T + 1).foldl([], (acc, t) => acc.concat(LocalOf(t, k, c, f)))
  pure def BucketList(k: int -> str, b: Set[Key]): List[Entry] =
    range(1, T + 1).foldl([], (acc, t) => acc.concat(BucketOf(t, k, b)))

  val TypeOK = and {
    way.in(Set("upload", "download")),
    si.in(0.to(src.length())),
    di.in(0.to(dst.length())),
    sgap.subseteq(tuples(Tops, Set(0, 1))),
    dgap.subseteq(tuples(Tops, Set(0, 1))),
  }

  action init = {
    nondet w = Set("upload", "download").oneOf()
    nondet f = Set(false, true).oneOf()
    nondet d = Set(false, true).oneOf()
    nondet m = (if (Own) Set("default", "no_overwrite") else Set("default")).oneOf()
    // A link that matches only by case is a download risk. On an upload, the bucket key differs
    // byte for byte from every key the local side yields, so deleting it is an ordinary
    // destination-only delete. In scenario own_name, the links at a key's own name are download
    // cases.
    nondet k = setOfMaps(Tops,
      if (w == "download")
        Set("none", "file", "dir", "link", "excl", "case")
          .union(if (Own) Set("loop", "dangling", "endless", "enotdir") else Set())
      else
        Set("none", "file", "dir", "link", "excl")).oneOf()
    nondet c = setOfMaps(Tops, Set(false, true))
      .filter(c => Tops.forall(t => not(k.get(t).in(Set("dir", "link", "excl", "case"))) implies not(c.get(t)))).oneOf()
    nondet b = tuples(Tops, Set(0, 1)).powerset().oneOf()
    all {
      way' = w, follow' = f, delMode' = d, mode' = m, kind' = k, content' = c, bucket' = b,
      src' = if (w == "upload") LocalList(k, c, f) else BucketList(k, b),
      dst' = if (w == "upload") BucketList(k, b) else LocalList(k, c, f),
      si' = 0, di' = 0,
      // A download with following on and delete mode on holds the name of each link its link scan
      // follows, in walk.rs Walk::accept_link_scan. The scan never resolves an excluded link.
      sgap' = if (w == "download" and f and d)
        Tops.filter(t => k.get(t) == "link" or (k.get(t) == "excl" and Mut("resolve_excluded")))
          .map(t => NameAndBelow(t)).flatten()
        else Set(),
      // A download's destination with following on holds what its walk errors cost.
      dgap' = if (w == "download" and f) Tops.map(t => WalkHold(t, k)).flatten() else Set(),
      acts' = Set(),
      done' = false,
    }
  }

  //---------------------------------------------------------------------------------------------
  val SFin = si >= src.length()
  val DFin = di >= dst.length()
  val SH = src[si]
  val DH = dst[di]

  pure def Less(a: Key, b: Key): bool = a._1 < b._1 or (a._1 == b._1 and a._2 < b._2)

  // In walk.rs Walk::next, a side that ran out sorts last.
  val Ord =
    if (SFin) "gt" else if (DFin) "lt"
    else if (Less(SH.key, DH.key)) "lt"
    else if (SH.key == DH.key) "eq" else "gt"
  val Le = Ord.in(Set("lt", "eq"))
  val Ge = Ord.in(Set("gt", "eq"))

  // walk.rs release_passed_in drops the holds the merge passed. At key k, the merge has passed
  // every name that sorts before k's top-level name. A hold on the name k sits under stays.
  pure def Release(g: Set[Key], k: Key): Set[Key] = g.filter(h => h._1 >= k._1)

  // In walk.rs Side::take_holding, an unfollowed or excluded link holds every key under its name.
  pure def Holds(ob: str): bool =
    (ob == "unfollowed" and not(Mut("no_hold_unfollowed"))) or (ob == "excluded" and not(Mut("no_hold_excluded")))
  pure def TakeHolding(g: Set[Key], e: Entry): Set[Key] =
    if (Holds(e.ob)) Release(g, e.key).union(NameAndBelow(e.key._1)) else Release(g, e.key)

  // In walk.rs Side::missing, a side answers unknown for a key it holds, and absent for any other
  // key it lacks.
  pure def Answer(g: Set[Key], k: Key): str = if (Release(g, k).contains(k)) "unknown" else "absent"

  // The skips in Walk::next, in the order the code tries them. The merge skips past an excluded
  // link only at the merge position. The variant skip_eagerly skips past it at once.
  val G1 = not(SFin) and SH.ob == "excluded" and (Le or Mut("skip_eagerly"))
  // The variant pair_excluded_dst pairs a destination excluded link as a plain key.
  val G2 = not(DFin) and DH.ob == "excluded" and (Ge or Mut("skip_eagerly"))
    and not(Mut("pair_excluded_dst"))
  val G3 = not(SFin) and SH.ob == "linkdir" and Le
  // The variant no_skip_linkdir_dst pairs a destination link to a folder as a plain key.
  val G4 = not(DFin) and DH.ob == "linkdir" and Ord == "gt" and not(Mut("no_skip_linkdir_dst"))
  val Busy = not(done) and not(SFin and DFin)
  val NoSkip = not(G1) and not(G2) and not(G3) and not(G4)

  // A key's local path goes through a link when the key sits under a top-level name that is a link.
  def Through(k: Key): bool = k._2 > 0 and kind.get(k._1).in(LinkKinds)

  // operation/sync/transfer.rs link_on_path_of and walk/links.rs link_on_path. Just before each
  // local delete, and with following off before each local read and write, sync calls lstat on
  // each folder of the key's path. A link there skips the act, and the key reports skipped-unknown.
  def Checked(op: str): bool = not(Mut("no_path_check")) and (op == "delete_local" or not(follow))
  def ActOf(op: str, k: Key): Set[Act] =
    if (op == "none") Set()
    else if (op != "delete_bucket" and Checked(op) and Through(k)) Set()
    else Set({ op: op, key: k })

  // The model keeps only these parts of the comparison. A present source sends, an absent source
  // deletes in delete mode, and an unknown side takes no action. An upload has nothing to send for a link at
  // a key's own name. No-overwrite sends nothing when the destination has an entry at the key.
  action SkipSourceLink = all {
    Busy, G1,
    sgap' = TakeHolding(sgap, SH), si' = si + 1,
    way' = way, follow' = follow, delMode' = delMode, mode' = mode, kind' = kind, content' = content,
    bucket' = bucket, src' = src, dst' = dst, di' = di, dgap' = dgap, acts' = acts, done' = done,
  }

  action SkipDestinationLink = all {
    Busy, not(G1), G2,
    dgap' = TakeHolding(dgap, DH), di' = di + 1,
    way' = way, follow' = follow, delMode' = delMode, mode' = mode, kind' = kind, content' = content,
    bucket' = bucket, src' = src, dst' = dst, si' = si, sgap' = sgap, acts' = acts, done' = done,
  }

  action SkipSourceLinkToDir = all {
    Busy, not(G1), not(G2), G3,
    sgap' = Release(sgap, SH.key), si' = si + 1,
    way' = way, follow' = follow, delMode' = delMode, mode' = mode, kind' = kind, content' = content,
    bucket' = bucket, src' = src, dst' = dst, di' = di, dgap' = dgap, acts' = acts, done' = done,
  }

  action SkipDestinationLinkToDir = all {
    Busy, not(G1), not(G2), not(G3), G4,
    dgap' = Release(dgap, DH.key), di' = di + 1,
    way' = way, follow' = follow, delMode' = delMode, mode' = mode, kind' = kind, content' = content,
    bucket' = bucket, src' = src, dst' = dst, si' = si, sgap' = sgap, acts' = acts, done' = done,
  }

  // walk.rs take_source_only.
  action PairSourceOnly = {
    val e = SH
    val ans = Answer(dgap, e.key)
    val op =
      if (ans != "absent") "none"
      else if (way == "upload") { if (e.ob == "none") "read" else "none" }
      else "write"
    all {
      Busy, NoSkip, Ord == "lt",
      sgap' = TakeHolding(sgap, e),
      dgap' = Release(dgap, e.key),
      acts' = acts.union(ActOf(op, e.key)),
      si' = si + 1,
      way' = way, follow' = follow, delMode' = delMode, mode' = mode, kind' = kind, content' = content,
      bucket' = bucket, src' = src, dst' = dst, di' = di, done' = done,
    }
  }

  // walk.rs take_destination_only.
  action PairDestinationOnly = {
    val e = DH
    val ans = Answer(sgap, e.key)
    // The variant keep_unfollowed never deletes an unfollowed link.
    val op =
      if (e.ob == "unfollowed" and Mut("keep_unfollowed")) "none"
      else if (ans == "absent" and delMode) { if (way == "upload") "delete_bucket" else "delete_local" }
      else "none"
    all {
      Busy, NoSkip, Ord == "gt",
      dgap' = TakeHolding(dgap, e),
      sgap' = Release(sgap, e.key),
      acts' = acts.union(ActOf(op, e.key)),
      di' = di + 1,
      way' = way, follow' = follow, delMode' = delMode, mode' = mode, kind' = kind, content' = content,
      bucket' = bucket, src' = src, dst' = dst, si' = si, done' = done,
    }
  }

  // walk.rs take_both.
  action PairBoth = {
    val op =
      if (mode == "no_overwrite") "none"
      else if (way == "upload") { if (SH.ob == "none") "read" else "none" }
      else "write"
    all {
      Busy, NoSkip, Ord == "eq",
      sgap' = TakeHolding(sgap, SH),
      dgap' = TakeHolding(dgap, DH),
      acts' = acts.union(ActOf(op, SH.key)),
      si' = si + 1, di' = di + 1,
      way' = way, follow' = follow, delMode' = delMode, mode' = mode, kind' = kind, content' = content,
      bucket' = bucket, src' = src, dst' = dst, done' = done,
    }
  }

  action Finish = all {
    not(done), SFin, DFin,
    done' = true,
    way' = way, follow' = follow, delMode' = delMode, mode' = mode, kind' = kind, content' = content,
    bucket' = bucket, src' = src, dst' = dst, si' = si, di' = di, sgap' = sgap, dgap' = dgap, acts' = acts,
  }

  action Ended = all {
    done,
    way' = way, follow' = follow, delMode' = delMode, mode' = mode, kind' = kind, content' = content,
    bucket' = bucket, src' = src, dst' = dst, si' = si, di' = di, sgap' = sgap, dgap' = dgap,
    acts' = acts, done' = done,
  }

  action step = any {
    SkipSourceLink, SkipDestinationLink, SkipSourceLinkToDir, SkipDestinationLinkToDir,
    PairSourceOnly, PairDestinationOnly, PairBoth, Finish, Ended,
  }

  //---------------------------------------------------------------------------------------------
  // Rules.

  // A local path that reaches a regular file.
  def ResolvesToFile(k: Key): bool =
    (k._2 == 0 and kind.get(k._1) == "file")
      or (k._2 == 1 and kind.get(k._1).in(Set("dir").union(LinkKinds)) and content.get(k._1))

  // Cases A and B: an upload never deletes a bucket object whose local file exists.
  val NoDeleteOfALocalFile =
    way == "upload" implies acts.forall(a => a.op == "delete_bucket" implies not(ResolvesToFile(a.key)))

  // Cases C and L: delete mode never removes an excluded link.
  val NoDeleteOfAnExcludedLink = acts.forall(a =>
    (a.op == "delete_local" and a.key._2 == 0) implies kind.get(a.key._1) != "excl")

  // D2: an upload deletes no bucket key under a link it does not follow, whether or not the link's
  // target holds the file.
  val UploadDeletesNothingUnderAnUnfollowedLink =
    way == "upload" implies acts.forall(a =>
      (a.op == "delete_bucket" and a.key._2 > 0)
        implies not(kind.get(a.key._1) == "excl" or (kind.get(a.key._1) == "link" and not(follow))))

  // Cases C, I and L: sync deletes nothing through a link. It reads and writes through a link only
  // with following on, and never through an excluded link.
  val NoActThroughALink = acts.forall(a =>
    (a.op != "delete_bucket" and Through(a.key))
      implies (a.op.in(Set("read", "write")) and follow and kind.get(a.key._1).in(Set("link", "case"))))

  // The holds stay under their link. The merge still acts on every key that sits under no link.
  // No-overwrite leaves a key the destination already has.
  def LocalKeys(t: int): Set[Key] =
    if (kind.get(t) == "file") Set((t, 0))
    else if (kind.get(t) == "dir" and content.get(t)) Set((t, 1))
    else Set()

  val ActsOnKeysNobodyHolds = done implies and {
    way == "upload" implies and {
      Tops.forall(t => LocalKeys(t).forall(k =>
        (mode == "default" or not(bucket.contains(k))) implies acts.contains({ op: "read", key: k }))),
      delMode implies bucket.forall(k => kind.get(k._1) == "none" implies acts.contains({ op: "delete_bucket", key: k })),
    },
    way == "download" implies and {
      bucket.forall(k =>
        (kind.get(k._1).in(Set("none", "dir")) and (mode == "default" or not(LocalKeys(k._1).contains(k))))
          implies acts.contains({ op: "write", key: k })),
      delMode implies Tops.forall(t => LocalKeys(t).forall(k =>
        not(bucket.contains(k)) implies acts.contains({ op: "delete_local", key: k }))),
      // Case C: with following off, delete mode removes an unfollowed link the bucket
      // lacks at its own name.
      (delMode and not(follow)) implies Tops.forall(t =>
        (kind.get(t).in(LinkKinds.exclude(Set("excl", "case"))) and not(bucket.contains((t, 0))))
          implies acts.contains({ op: "delete_local", key: (t, 0) })),
    },
  }

  // D7: with following on, delete mode never removes a link to a folder, or a loop, at its own
  // name.
  val NoDeleteOfAFollowedLinkAtItsName =
    (way == "download" and follow) implies Tops.forall(t =>
      kind.get(t).in(Set("link", "loop")) implies not(acts.contains({ op: "delete_local", key: (t, 0) })))

  // own_name: what a download with no-overwrite must keep at a key's own name. A file and a link to a
  // folder count as something there, and so does a loop, which reaches a folder. With following
  // off, every link is an entry at its own name.
  def StandsAtName(t: int): bool =
    kind.get(t) == "file"
      or (follow and kind.get(t).in(Set("link", "loop")))
      or (not(follow) and kind.get(t).in(Set("link", "loop").union(ReachesNothing)))

  // own_name, cases G and K: a link at a key's own name counts the way links.md D1 and D7 say.
  //   - No-overwrite keeps whatever stands at the name, a loop included.
  //   - With following on, a download replaces a link that reaches nothing.
  val NoOverwriteKeepsWhatStands =
    (way == "download" and mode == "no_overwrite") implies Tops.forall(t =>
      StandsAtName(t) implies not(acts.contains({ op: "write", key: (t, 0) })))
  val ReplacesWhatReachesNothing =
    (done and way == "download" and follow) implies Tops.forall(t =>
      (kind.get(t).in(ReachesNothing) and bucket.contains((t, 0)))
        implies acts.contains({ op: "write", key: (t, 0) }))
  val OwnNameAsDesigned = and {
    NoOverwriteKeepsWhatStands,
    ReplacesWhatReachesNothing,
  }
}
