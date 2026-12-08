#!/bin/sh
# Model-check SyncLinkDeletes.qnt or SyncLinkMerge.qnt with Quint's TLC backend.
#
#   check-quint.sh                  SyncLinkDeletes.qnt: every rule must hold
#   check-quint.sh VARIANT [RULE]   a broken variant of SyncLinkDeletes.qnt: one rule must break
#                                   (send_before_scan, accept_holds_nothing, count_links, scan_after_merge)
#                                   With RULE, check only that rule, so the report names it.
#   check-quint.sh SCENARIO RULE [VARIANT]
#                                   a scenario of SyncLinkDeletes.qnt: RULE must hold. With the
#                                   scenario's broken variant, RULE must break:
#                                     root_via_link     ActsWhereWalkRead               clean_root
#                                     held_download     AbortSendsNothingAfterFailure   no_abort
#                                     cost              ScanQueueWithinDepth            breadth_first
#                                     unrecorded_links  ScanSettledAtEnd                end_before_settle
#   check-quint.sh SCENARIO all     the scenario with the base rules and its own: all must hold
#   check-quint.sh merge [VARIANT...]
#                                   SyncLinkMerge.qnt: with no variant every rule must hold. With
#                                   one or more broken variants, a rule must break (skip_eagerly,
#                                   no_hold_unfollowed, no_hold_excluded, resolve_excluded,
#                                   no_path_check, keep_unfollowed, pair_excluded_dst)
#   check-quint.sh merge own_name RULE [VARIANT...]
#                                   SyncLinkMerge.qnt with links at a key's own name: RULE must
#                                   hold. RULE all checks every merge rule and OwnNameAsDesigned.
#                                   With a variant, RULE must break:
#                                     ReplacesWhatReachesNothing         enotdir_unreadable
#                                     NoDeleteOfAFollowedLinkAtItsName   no_skip_linkdir_dst
#                                     NoActThroughALink                  no_below_hold
#
# An unknown variant name is refused, so a typo cannot turn a check that must break into a pass.
#
# Quint's TLC backend does not report deadlock. A run that stops with no step out breaks RunEnds,
# so scan_after_merge fails on RunEnds.
#
# Needs Node 18 or later and Java 21 or later (set JAVA_HOME). The first run downloads Quint 0.35.0
# through npx, and Quint downloads Apalache to compile the model to TLA+ for TLC.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
major=$("$java" -version 2>&1 | sed -n 's/.*version "\([0-9]*\).*/\1/p' | head -1)
[ "${major:-0}" -ge 21 ] || { echo "Quint's TLC backend needs Java 21 or later; $java is ${major:-unknown}" >&2; exit 2; }
[ -n "${JAVA_HOME:-}" ] && export PATH="$JAVA_HOME/bin:$PATH"

if [ "${1:-}" = merge ]; then
    shift
    merge_base="TypeOK NoDeleteOfALocalFile NoActThroughALink ActsOnKeysNobodyHolds NoDeleteOfAFollowedLinkAtItsName UploadDeletesNothingUnderAnUnfollowedLink NoDeleteOfAnExcludedLink"
    scenario=none
    tops=3
    invariants=$merge_base
    if [ "${1:-}" = own_name ]; then
        # The own-name kinds multiply the trees, so own_name runs on 2 top-level names.
        scenario=own_name
        tops=2
        rule=${2:?name the rule to check, or all}
        shift 2
        if [ "$rule" = all ]; then invariants="$merge_base OwnNameAsDesigned"; else invariants="TypeOK $rule"; fi
    fi
    variants=""
    for v in "$@"; do
        # The own-name variants can break their rule only with the own-name kinds.
        case $scenario:$v in
        *:skip_eagerly | *:no_hold_unfollowed | *:no_hold_excluded | *:resolve_excluded | \
            *:no_path_check | *:keep_unfollowed | *:pair_excluded_dst | own_name:enotdir_unreadable | \
            own_name:no_skip_linkdir_dst | own_name:no_below_hold) ;;
        *) echo "unknown variant for SyncLinkMerge.qnt: $v in scenario $scenario" >&2; exit 2 ;;
        esac
        variants="${variants:+$variants, }\"$v\""
    done
    work=$(mktemp -d)
    trap 'rm -r "$work"' EXIT
    cp "$here/SyncLinkMerge.qnt" "$work/"
    cat >"$work/Check.qnt" <<EOF
module Check {
  import SyncLinkMerge(T = $tops, Scenario = "$scenario", Variants = Set($variants)).* from "./SyncLinkMerge"
}
EOF
    cd "$work"
    npx -y @informalsystems/quint@0.35.0 verify Check.qnt --backend tlc --main Check \
        --invariants $invariants
    exit
fi

base="TypeOK NoDeleteUnderALink NoDeletePastBound NoDeleteUnderAHold BoundFromTreeAlone SameDeletesInEveryOrder ScanSettledAtEnd"
keys="Set(1, 2, 3)"
scenario=none
variant=none
invariants=$base
temporal=RunEnds

case "${1:-none}" in
unrecorded_links | root_via_link | held_download | cost)
    scenario=$1
    rule=${2:?name the rule to check}
    variant=${3:-none}
    # The trees of unrecorded_links and held_download also vary each link's kind or the held
    # downloads, so they use 2 keys to keep the run short.
    case $scenario in unrecorded_links | held_download) keys="Set(1, 2)" ;; esac
    temporal=""
    case $rule in
    RunEnds) invariants="TypeOK" temporal=RunEnds ;;
    all)
        temporal=RunEnds
        case $scenario in
        root_via_link) invariants="$base ActsWhereWalkRead" ;;
        held_download) invariants="$base AbortSendsNothingAfterFailure" ;;
        cost) invariants="$base ScanQueueWithinDepth" ;;
        esac
        ;;
    *) invariants="TypeOK $rule" ;;
    esac
    ;;
*)
    variant=${1:-none}
    # Quint joins every invariant into one, q_inv, so a broken run does not say which rule broke.
    # Name the rule to check it alone.
    case ${2:-} in
    "") ;;
    RunEnds) invariants="TypeOK" ;;
    *) invariants="TypeOK $2" temporal="" ;;
    esac
    ;;
esac

# Each scenario variant can break its rule only in its own scenario, so it runs nowhere else.
case $scenario:$variant in
*:none | none:send_before_scan | none:accept_holds_nothing | none:count_links | \
    none:scan_after_merge | root_via_link:clean_root | held_download:no_abort | \
    cost:breadth_first | unrecorded_links:end_before_settle) ;;
*) echo "unknown variant or scenario for SyncLinkDeletes.qnt: $variant in scenario $scenario" >&2; exit 2 ;;
esac

work=$(mktemp -d)
trap 'rm -r "$work"' EXIT
cp "$here/SyncLinkDeletes.qnt" "$work/"
cat >"$work/Check.qnt" <<EOF
module Check {
  import SyncLinkDeletes(
    Keys = $keys,
    LinkIds = Set("l1", "l2"),
    NameIds = Set("a", "b"),
    Bound = 1,
    LowWater = 1,
    MergeBatch = 2,
    DeleteBatch = 1,
    Scenario = "$scenario",
    Variant = "$variant",
  ).* from "./SyncLinkDeletes"
}
EOF

cd "$work"
# --invariants takes every word after it, so the spec file goes first.
set -- verify Check.qnt --backend tlc --main Check
[ -z "$temporal" ] || set -- "$@" --temporal "$temporal"
npx -y @informalsystems/quint@0.35.0 "$@" --invariants $invariants
