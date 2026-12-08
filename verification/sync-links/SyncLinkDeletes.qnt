// -*- mode: Bluespec; -*-
// A model of how a sync download with following on and delete mode on keeps local deletes away
// from files that a link reaches. It covers the merge, the link scan and the delete batches, in
// every order the scheduler can run these work items. SyncLinkMerge.qnt covers the merge itself
// and where each act lands on disk.
//
// Each action points to the Rust code it describes. Paths are under
// aws-sdk-s3-transfer-manager/src/operation/sync/.
//
// The state sits in 6 records, one per part of the run: tree, merge, walk, scan, dels and
// runState. Quint reserves the word run, so the record for the run's own flags is runState.
//
// Scenario "none" is the base model. Each other scenario adds one kind of tree or one cost that
// the base model leaves out.
//   unrecorded_links  links that the scan may miss: a link to a pipe or socket, and a link in a
//                     folder the scan cannot list. Sync records the first and gives up at the
//                     second.
//   root_via_link     a root spelled through a link and `..`. Each delete resolves the root
//                     as the walk did.
//   held_download     a kept delete fails a held download under the aborting policy. Sync
//                     stops the run there.
//   cost              the size of the scan's list of unread folders.
// SyncLinkMerge.qnt covers what a link at a key's own name counts as.
//
// The model leaves out changes another program makes to the tree after the run starts. Sync does
// not handle those. The model also leaves out refused deletes, transfers other than one held
// download, cancel, read failures, and the byte order of keys. For the folder unrecorded_links
// cannot list, the model keeps the scan's give-up and leaves out the walk's own read failure.
// Each name covers a set of keys that init picks. The code finds that set with the
// parent-directory check in names_cover.
module SyncLinkDeletes {
  const Keys: Set[int]         // destination-only local keys, in merge order: 1..N
  const LinkIds: Set[str]      // links that may stand in the tree
  const NameIds: Set[str]      // names a link can reach (its own name, its target)
  const Bound: int             // ALIASED_NAMES_HELD
  const LowWater: int          // MERGE_LOW_WATER
  const MergeBatch: int        // MERGE_BATCH
  const DeleteBatch: int       // the deleter's batch_size()
  const Scenario: str          // "none", "unrecorded_links", "root_via_link", "held_download" or "cost"
  const Variant: str           // "none", or a broken variant of the code; see Mutated(..)

  pure val N = Keys.size()
  pure def Mutated(v: str): bool = Variant == v
  pure def In(s: str): bool = Scenario == s

  type Tree = {
    links: Set[str],          // the links in the tree, chosen at init
    lnames: str -> Set[str],  // the names each link reaches
    cover: str -> Set[int],   // the keys under each name
    walkAt: str -> int,       // the merge position at which the walk follows each link
    kind: str -> str,         // unrecorded_links: "plain", "special" for a link to a pipe or socket, or "locked" for a link in a folder nobody can list
    rootSpell: str,           // root_via_link: "plain", or "link_dotdot" for a root such as data/via/..
    heldBehind: Set[int],     // held_download: keys with a download claimed and held behind their removal
    fanout: int,              // cost: folders per folder, two levels deep
    inBucket: Set[int],       // unrecorded_links: local keys the bucket also holds, so no delete
    lockedDir: bool,          // unrecorded_links: a folder nobody can list, with no link inside
  }
  type Merge = {
    pos: int,                 // the next key to pair, or N+1
    accounted: bool,          // the merge paired every key, as Progress::Accounted
    walkIn: str,              // "state" or "item": where merge.walk sits
    budget: int,              // keys left in the running merge work item
    decided: Set[int],        // deletes the running merge item decided, not queued yet
  }
  type Walk = {
    phase: str,               // Links: "Scanning" or "Scanned"
    walkNames: Set[str],      // Links::Scanning.names / Links::Scanned.names
    gap: Set[str],            // names the source side holds, as src.gap.under
    everything: bool,         // src.gap.everything, set by pass_link_bound
    aliasCount: int,          // Walk.alias_names
    pastBound: bool,          // Walk.past_link_bound
  }
  type Scan = {
    scanIn: str,              // "state", "item" or "taken": where State.link_scan sits
    scanRead: Set[str],       // the links the scan has read
    scanNames: Set[str],      // LinkScan.names
    tooMany: bool,            // LinkScan.too_many
    scanDone: bool,           // LinkScan.done
  }
  type Dels = {
    waiting: Set[int],        // Deletes.waiting
    held: bool,               // Deletes.held_for_links
    inFlight: Set[int],       // keys in delete batches sent and not answered
    deleted: Set[int],        // keys the deleter removed
  }
  type RunState = {
    failed: bool,             // held_download: the run recorded a failure
    stopped: bool,            // held_download: State::is_stopped
    sentAfterFail: bool,      // held_download: a delete went out after a failure, under Abort
    badSend: bool,            // unrecorded_links: a delete went out under a name the source already held
    done: bool,               // the run ended: check_terminal returned Done
  }

  var tree: Tree
  var merge: Merge
  var walk: Walk
  var scan: Scan
  var dels: Dels
  var runState: RunState

  def NamesOf(ls: Set[str]): Set[str] = ls.map(l => tree.lnames.get(l)).flatten()
  def CoveredBy(ns: Set[str]): Set[int] = ns.map(n => tree.cover.get(n)).flatten()

  // What the tree alone decides. A key under a name some link reaches must stay. Past the bound,
  // or with a folder the scan cannot list, every local delete stays.
  val AllNames = NamesOf(tree.links)
  val Protected = CoveredBy(AllNames)
  val TreePastBound = AllNames.size() > Bound
  val KeepAll =
    TreePastBound or tree.lockedDir or tree.links.exists(l => tree.kind.get(l) == "locked")
  val Expected: Set[int] = if (KeepAll) Set() else Keys.exclude(Protected).exclude(tree.inBucket)

  // unrecorded_links: which links the walk and the scan record as followed. fs.rs pushes a
  // FollowedLink for a link to a special file, as for a link to a regular file. Nobody follows a
  // link in a folder nobody can list.
  def Recorded(l: str): bool = tree.kind.get(l).in(Set("plain", "special"))
  val ScanSees = tree.links

  val TypeOK = and {
    tree.links.subseteq(LinkIds),
    merge.pos.in(1.to(N + 1)),
    merge.walkIn.in(Set("state", "item")),
    walk.phase.in(Set("Scanning", "Scanned")),
    scan.scanIn.in(Set("state", "item", "taken")),
    dels.waiting.subseteq(Keys),
    dels.inFlight.subseteq(Keys),
    dels.deleted.subseteq(Keys),
  }

  // Scenario cost does not depend on the tree, so it runs on one empty tree.
  pure val Small = Scenario == "cost"

  action init = {
    // Every small tree. A tree picks which links exist, what each reaches, and where the walk
    // finds each one.
    nondet links = LinkIds.powerset().oneOf()
    nondet lnames = setOfMaps(LinkIds, NameIds.powerset().exclude(Set(Set()))).oneOf()
    nondet cover = setOfMaps(NameIds, Keys.powerset()).oneOf()
    nondet walkAt = setOfMaps(LinkIds, 1.to(N + 1)).oneOf()
    nondet kind = setOfMaps(LinkIds, if (In("unrecorded_links")) Set("plain", "special", "locked") else Set("plain")).oneOf()
    nondet rootSpell = (if (In("root_via_link")) Set("plain", "link_dotdot") else Set("plain")).oneOf()
    nondet heldBehind = (if (In("held_download")) Keys.powerset() else Set(Set())).oneOf()
    nondet fanout = (if (In("cost")) Set(2, 3) else Set(2)).oneOf()
    // unrecorded_links also picks keys the bucket holds, so a run can have no delete waiting.
    nondet inBucket = (if (In("unrecorded_links")) Keys.powerset() else Set(Set())).oneOf()
    nondet lockedDir = (if (In("unrecorded_links")) Set(false, true) else Set(false)).oneOf()
    all {
      tree' = {
        links: if (Small) Set() else links,
        lnames: if (Small) LinkIds.mapBy(l => NameIds) else lnames,
        cover: if (Small) NameIds.mapBy(n => Set()) else cover,
        walkAt: if (Small) LinkIds.mapBy(l => 1) else walkAt,
        kind: kind,
        rootSpell: rootSpell,
        heldBehind: heldBehind,
        fanout: fanout,
        inBucket: inBucket,
        lockedDir: lockedDir,
      },
      merge' = { pos: 1, accounted: false, walkIn: "state", budget: 0, decided: Set() },
      // Walker::downloading: delete mode on and following on start a scan.
      walk' = { phase: "Scanning", walkNames: Set(), gap: Set(), everything: false, aliasCount: 0, pastBound: false },
      scan' = { scanIn: "state", scanRead: Set(), scanNames: Set(), tooMany: false, scanDone: false },
      // State::new: held_for_links is true while a scan exists.
      dels' = { waiting: Set(), held: true, inFlight: Set(), deleted: Set() },
      runState' = { failed: false, stopped: false, sentAfterFail: false, badSend: false, done: false },
    }
  }

  //---------------------------------------------------------------------------------------------
  // walk.rs Walk::add_alias_hold and pass_link_bound, applied to a set of names at once. Each new
  // name takes one slot. A name past the last slot passes the bound.
  // The result is (gap, everything, aliasCount, pastBound). At Settle, the scan read every link
  // the walk followed, so a union past the bound already set scan.tooMany, and the past-bound
  // branch here runs only from NoteFollowed.
  def HoldAll(ns: Set[str]): (Set[str], bool, int, bool) =
    if (walk.pastBound) (walk.gap, walk.everything, walk.aliasCount, walk.pastBound)
    else if (walk.aliasCount + ns.size() > Bound) (walk.gap.union(ns), true, Bound, true)
    else (walk.gap.union(ns), walk.everything, walk.aliasCount + ns.size(), walk.pastBound)

  // The keys the source side answers unknown for.
  def HeldKeys(g: Set[str], e: bool): Set[int] = if (e) Keys else CoveredBy(g)

  // state.rs State::settle_link_scan, run at the top of every poll_work. It needs the walk back
  // in state and the scan done. walk.rs Walk::accept_link_scan holds every name the scan and the
  // walk found. It returns those names, or None past the bound. keep_deletes keeps each waiting
  // delete under a returned name, and fails each download held behind a kept delete.
  val SettleReady = merge.walkIn == "state" and scan.scanIn == "state" and scan.scanDone

  action Settle = {
    val past0 = walk.pastBound or scan.tooMany
    val heldNames = walk.walkNames.union(scan.scanNames)
    val h =
      if (past0) (walk.gap, true, walk.aliasCount, true)
      else if (Mutated("accept_holds_nothing")) (walk.gap, walk.everything, walk.aliasCount, walk.pastBound)
      else HoldAll(heldNames)
    // accept_link_scan returns None past the bound: every delete stays.
    val kept = if (h._4) dels.waiting else dels.waiting.intersect(CoveredBy(heldNames))
    // held_download: fail_held records a failure for each held download.
    val fails = kept.intersect(tree.heldBehind) != Set()
    // The failure goes through keep_or_stop, so Abort stops the run. The variant no_abort records
    // the failure and keeps going.
    val stops = fails and not(Mutated("no_abort"))
    all {
      not(runState.done),
      SettleReady,
      walk' = {
        phase: "Scanned",
        walkNames: if (h._4) Set() else heldNames,
        gap: h._1,
        everything: h._2,
        aliasCount: h._3,
        pastBound: h._4,
      },
      dels' = { ...dels, waiting: if (stops) Set() else dels.waiting.exclude(kept), held: false },
      runState' = { ...runState, failed: runState.failed or fails, stopped: runState.stopped or stops },
      scan' = { ...scan, scanIn: "taken" },
      tree' = tree,
      merge' = merge,
    }
  }

  //---------------------------------------------------------------------------------------------
  // After settle, transfer.rs SyncTransfer::poll_work dispatches in this order:
  //   dispatch_scan, dispatch_merge, the children, dispatch_deletes, dispatch_cancel,
  //   dispatch_reap, check_terminal.
  // The model leaves out the children, cancel and reap. Each dispatch below is enabled only when
  // every earlier one hands out nothing. A stopped run hands out none of them.

  // transfer.rs dispatch_scan. The scan goes before the merge.
  val ScanCan = and {
    not(runState.stopped),
    scan.scanIn == "state",
    not(scan.scanDone),
    Mutated("scan_after_merge") implies merge.accounted,
  }

  // transfer.rs dispatch_merge. It pauses on a full delete batch. It also pauses when LowWater
  // deletes wait for the scan, which Deletes::held_for_links marks. The code has two more pauses,
  // on waiting transfers and on deletes in flight. The model leaves those out, because each ends
  // when its work returns.
  val MergeCan = and {
    not(runState.stopped),
    merge.walkIn == "state",
    not(merge.accounted),
    not(not(dels.held) and dels.waiting.size() >= DeleteBatch),
    not(dels.held and dels.waiting.size() >= LowWater),
  }

  // transfer.rs dispatch_deletes and state.rs Deletes::take_batch. Nothing goes out while the scan
  // holds the deletes. A part batch goes out only once the merge is accounted and back in state.
  val DeleteCan = and {
    not(runState.stopped),
    not(dels.held) or Mutated("send_before_scan"),
    dels.waiting != Set(),
    dels.waiting.size() >= DeleteBatch or (merge.accounted and merge.walkIn == "state"),
  }

  action DispatchScan = all {
    not(runState.done), not(SettleReady), ScanCan,
    scan' = { ...scan, scanIn: "item" },
    tree' = tree, merge' = merge, walk' = walk, dels' = dels, runState' = runState,
  }

  action DispatchMerge = all {
    not(runState.done), not(SettleReady), not(ScanCan), MergeCan,
    merge' = { ...merge, walkIn: "item", budget: MergeBatch },
    tree' = tree, walk' = walk, scan' = scan, dels' = dels, runState' = runState,
  }

  action DispatchDeletes = {
    val batchSize = if (dels.waiting.size() >= DeleteBatch) DeleteBatch else dels.waiting.size()
    nondet b = dels.waiting.powerset().filter(b => b != Set() and b.size() == batchSize).oneOf()
    all {
      not(runState.done), not(SettleReady), not(ScanCan), not(MergeCan), DeleteCan,
      dels' = { ...dels, waiting: dels.waiting.exclude(b), inFlight: dels.inFlight.union(b) },
      runState' = {
        ...runState,
        badSend: runState.badSend or b.intersect(HeldKeys(walk.gap, walk.everything)) != Set(),
        sentAfterFail: runState.sentAfterFail or runState.failed,
      },
      tree' = tree, merge' = merge, walk' = walk, scan' = scan,
    }
  }

  // state.rs is_execution_complete and transfer.rs check_terminal. A stopped run ends once its
  // work items return, and drops what waits. check_terminal runs at the end of poll_work, and also
  // at the end of each work item, where no settle runs first. So is_execution_complete waits until
  // settle took the scan. The variant end_before_settle leaves that check out.
  action Finish = all {
    not(runState.done), not(MergeCan), not(DeleteCan),
    merge.walkIn == "state",
    merge.accounted or runState.stopped,
    scan.scanIn == "taken" or (Mutated("end_before_settle") and scan.scanIn == "state"),
    dels.inFlight == Set(),
    runState.stopped or dels.waiting == Set(),
    dels' = { ...dels, waiting: Set() },
    runState' = { ...runState, done: true },
    tree' = tree, merge' = merge, walk' = walk, scan' = scan,
  }

  //---------------------------------------------------------------------------------------------
  // Work items, which run without the state lock.

  // walk.rs Walk::note_followed, for the links the walk follows before it pairs the key at
  // position p. While the scan reads, the walk records each name once, and the bound counts
  // names. After the scan, the walk holds each name the run does not hold yet. In the model the
  // scan reads every link the walk follows, so that branch finds no new name.
  // The result is (walkNames, gap, everything, aliasCount, pastBound).
  def NoteFollowed(p: int): (Set[str], Set[str], bool, int, bool) = {
    val ls = tree.links.filter(l => tree.walkAt.get(l) == p and Recorded(l))
    val ns = NamesOf(ls)
    if (ls == Set() or walk.pastBound)
      (walk.walkNames, walk.gap, walk.everything, walk.aliasCount, walk.pastBound)
    else if (walk.phase == "Scanning") {
      val wn = walk.walkNames.union(ns)
      // The variant count_links counts links toward the bound.
      val count =
        if (Mutated("count_links")) tree.links.filter(l => tree.walkAt.get(l) <= p).size()
        else wn.size()
      if (count > Bound) (Set(), walk.gap, true, walk.aliasCount, true)
      else (wn, walk.gap, walk.everything, walk.aliasCount, walk.pastBound)
    } else {
      val fresh = ns.exclude(walk.walkNames)
      val h = HoldAll(fresh)
      (walk.walkNames.union(fresh), h._1, h._2, h._3, h._4)
    }
  }

  // transfer.rs execute_advance_merge, one walk.next() at a time. The walk fills the destination
  // head, notes the links it followed, and pairs the key. A destination-only key the source does
  // not hold becomes a delete.
  action MergeStep = {
    val w = NoteFollowed(merge.pos)
    val past = merge.pos > N
    all {
      merge.walkIn == "item", merge.budget > 0, not(merge.accounted),
      walk' = { ...walk, walkNames: w._1, gap: w._2, everything: w._3, aliasCount: w._4, pastBound: w._5 },
      merge' = {
        ...merge,
        accounted: past,
        decided:
          if (past or tree.inBucket.contains(merge.pos) or HeldKeys(w._2, w._3).contains(merge.pos))
            merge.decided
          else merge.decided.union(Set(merge.pos)),
        pos: if (past) merge.pos else merge.pos + 1,
        budget: merge.budget - 1,
      },
      tree' = tree, scan' = scan, dels' = dels, runState' = runState,
    }
  }

  // At the end of execute_advance_merge, the walk goes back to state and its deletes join
  // Deletes.waiting.
  action MergeReturn = {
    all {
      merge.walkIn == "item", merge.budget == 0 or merge.accounted,
      merge' = { ...merge, walkIn: "state", budget: 0, decided: Set() },
      dels' = { ...dels, waiting: dels.waiting.union(merge.decided) },
      tree' = tree, walk' = walk, scan' = scan, runState' = runState,
    }
  }

  // transfer.rs execute_scan and links.rs LinkScan::advance. One item reads some links, in any
  // order, and records the names of the links it follows. Past the bound, the scan gives up. The
  // scan also gives up at a folder it cannot list, as past the bound.
  action ScanAdvance = {
    // Each item reads at least one link, so the scan ends.
    nondet s = ScanSees.exclude(scan.scanRead).powerset().filter(s => s == Set() implies ScanSees == Set()).oneOf()
    val r = scan.scanRead.union(s)
    val ns = scan.scanNames.union(NamesOf(s.filter(l => Recorded(l))))
    // The scan meets a folder it cannot list through a locked link, or at the first item when the
    // tree has such a folder with no link inside.
    val locked = tree.lockedDir or s.exists(l => tree.kind.get(l) == "locked")
    val over = ns.size() > Bound or locked
    all {
      scan.scanIn == "item",
      scan' = {
        scanIn: "state",
        scanRead: r,
        tooMany: scan.tooMany or over,
        scanNames: if (over) Set() else ns,
        scanDone: over or r == ScanSees,
      },
      tree' = tree, merge' = merge, walk' = walk, dels' = dels, runState' = runState,
    }
  }

  // A delete batch comes back. Each key is gone.
  action DeleteAnswer = all {
    dels.inFlight != Set(),
    dels' = { ...dels, deleted: dels.deleted.union(dels.inFlight), inFlight: Set() },
    tree' = tree, merge' = merge, walk' = walk, scan' = scan, runState' = runState,
  }

  action Ended = all {
    runState.done,
    tree' = tree, merge' = merge, walk' = walk, scan' = scan, dels' = dels, runState' = runState,
  }

  action step = any {
    Settle, DispatchScan, DispatchMerge, DispatchDeletes, Finish,
    MergeStep, MergeReturn, ScanAdvance, DeleteAnswer, Ended,
  }

  //---------------------------------------------------------------------------------------------
  // root_via_link: where the walk read, and where deletes act. The walk opens the root as the
  // system resolves it. key.rs local_path_strict cleans only the key and joins it to the root as
  // spelled, so each delete resolves the root the same way. The variant clean_root cleans the
  // joined path as text, which drops `via/..`. ActBase and ScanPeakQueue below are formulas read
  // off the code by hand, and no action changes them, so their rules check those formulas only.
  val WalkBase = if (tree.rootSpell == "link_dotdot") "via_target_parent" else "root"
  val ActBase =
    if (tree.rootSpell == "link_dotdot" and Mutated("clean_root")) "text_parent" else WalkBase

  // cost: the scan's peak list of folders on a tree two levels deep. fs.rs read_dir_batch takes
  // the folder it added last, so the list holds the unread folders along one path: the root's
  // other children, and the children of the folder being read. The variant breadth_first takes
  // the oldest folder, so the list holds the whole second level.
  val ScanPeakQueue =
    if (Mutated("breadth_first")) tree.fanout * tree.fanout else 2 * tree.fanout - 1

  //---------------------------------------------------------------------------------------------
  // Rules.

  // No delete is sent for a key under a name some link reaches.
  val NoDeleteUnderALink = dels.inFlight.union(dels.deleted).intersect(Protected) == Set()

  // Past the bound, or with a folder the scan cannot list, no local delete is sent.
  val NoDeletePastBound = KeepAll implies dels.inFlight.union(dels.deleted) == Set()

  // No delete goes out under a name the source side already holds.
  val NoDeleteUnderAHold = not(runState.badSend)

  // The run passes the bound if and only if the tree alone calls for it. The order the walk and
  // the scan read in makes no difference.
  val BoundFromTreeAlone =
    (runState.done and not(runState.stopped)) implies (walk.pastBound iff KeepAll)

  // A run that ends without a stop has settled the link scan, so it recorded the bound and kept
  // what the scan found.
  val ScanSettledAtEnd = (runState.done and not(runState.stopped)) implies walk.phase == "Scanned"

  // Every order of work items deletes the keys that the tree alone picks.
  val SameDeletesInEveryOrder =
    (runState.done and not(runState.stopped)) implies dels.deleted == Expected

  // root_via_link: every delete acts in the folder the walk read.
  val ActsWhereWalkRead = dels.inFlight.union(dels.deleted) != Set() implies ActBase == WalkBase

  // held_download: under Abort, no delete goes out after the run recorded a failure.
  val AbortSendsNothingAfterFailure = not(runState.sentAfterFail)

  // cost: the scan holds the folders along one path, and never a whole level of the tree.
  val ScanQueueWithinDepth = ScanPeakQueue <= 2 * tree.fanout

  // Every run ends. A run that stops with no step out also breaks this rule, because Quint's TLC
  // backend does not report deadlock.
  temporal RunEnds = weakFair(step, (tree, merge, walk, scan, dels, runState)) implies eventually(runState.done)
}
