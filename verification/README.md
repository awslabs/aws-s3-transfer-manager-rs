# Verification

This folder holds formal models of parts of the transfer manager. A model is a small copy of
the code's logic, written in [Quint](https://quint-lang.org/). A model checker tries every order
of steps that the model allows, on every small input, and reports any state that breaks a rule.
A unit test checks one order. A model check checks every order, within small bounds.

Each model is written by hand from the code. When the code changes, the model must change too.

## `sync-links/`

These models check the link rules in
[`docs/design/sync/links.md`](../docs/design/sync/links.md). The rules decide how sync handles
symbolic links, so that sync never deletes, reads or writes through a link that it should not.

| Module | What it checks | `links.md` cases |
| --- | --- | --- |
| `SyncLinkDeletes.qnt` | A download with following on and delete mode on. The merge, the link scan and the delete batches run in every order the scheduler allows. No local delete removes a file that a link reaches. | D, E, F, N |
| `SyncLinkMerge.qnt` | The merge in `Walk::next`, the holds on a link's name, and where each read, write and delete lands on disk. It covers both directions and both follow settings. | A, B, C, G, I, K, part of L (the excluded link) |

## Running the checks

The checks need Node 18 or later and Java 21 or later. The script runs Quint through `npx`, so
Quint needs no install. On its first run, Quint downloads Apalache, which compiles the model to
TLA+ for the TLC model checker.

If your default `java` is older than 21, point `JAVA_HOME` at Java 21. On macOS:

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
```

From the repo root:

```sh
verification/sync-links/check-quint.sh          # SyncLinkDeletes.qnt
verification/sync-links/check-quint.sh merge    # SyncLinkMerge.qnt
```

Each check takes under a minute on a laptop. A pass ends with `[ok] No violation found`. A
failure ends with `[violation] Found an issue`. Above that line, the checker prints the shortest
sequence of states that breaks a rule.

The script has more modes. Some modes break one guard in the model, to show that a rule can
fail. Other modes add a scenario. The header of `check-quint.sh` lists every mode.
