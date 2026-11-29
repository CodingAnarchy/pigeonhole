//! A partition's new owner replays an old owner's tail commit to a memory store (D336
//! Amendment 3 §2, with ai1249's M1–M4): whole, or refused whole. Behind
//! `__unstable-tail-replay`, hidden: not part of the API.
//!
//! The commit's memory, link, dedup and counter rows go in raw, at their tail timestamps
//! and with the tail's ids, never through `remember` (which would mint a new id and rerun
//! dedup). Only the derived rows are recomputed here: the store's text index entries
//! (through `put_in_at` / `delete_in_at`, the source cell at its tail timestamp) and its
//! IVF entries. Every check reads before anything is written, so a skip or a refusal
//! leaves the caller's transaction untouched.

use std::collections::{BTreeMap, BTreeSet};

use pigeonhole::replication::CopiedCell;
use pigeonhole::{ChangeKind, Transaction, Value};

use crate::ivf::Ivf;
use crate::layout::*;
use crate::store::Store;
use crate::{Error, Result};

/// What a replayed tail commit came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Replayed {
    /// Its changes are in the caller's transaction.
    Applied,
    /// Nothing written, for the reason named: `derived_only` (only the text index's or the
    /// IVF index's rows, which this owner's own work keeps), or `loop_state` (only the
    /// consolidation loop's saved state, which holds the old owner's feed token).
    Skipped(&'static str),
    /// Nothing written: the reason (`memory_newer`, `memory_dedup_taken`, `memory_config`)
    /// and what it names.
    Refused {
        /// The report's reason.
        reason: &'static str,
        /// The memory ids, rows or cells it names.
        detail: String,
    },
}

/// The store-wide cells of the `G` row a replay never writes: a configuration changed
/// after the fork is refused (M3), and the operator makes the change again.
const CONFIG: [&[u8]; 8] = [
    LAYOUT,
    MODEL_ID,
    MODEL_DIM,
    MODEL_ELEMENT,
    TEXT_INDEX,
    FORGET,
    NEAR_DEDUP,
    IVF,
];

/// What a row of the store's own table is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowKind {
    Global,
    Memory,
    Dedup,
    Count,
    Other,
}

fn row_kind(row: &[u8]) -> RowKind {
    if row == GLOBAL {
        return RowKind::Global;
    }
    // A namespace holds no `\0`, so the first one starts the row's tag.
    let Some(at) = row.iter().position(|&b| b == 0) else {
        return RowKind::Other;
    };
    match &row[at..] {
        r if r.starts_with(MEMORY_TAG) => RowKind::Memory,
        r if r.starts_with(DEDUP_TAG) => RowKind::Dedup,
        r if r == COUNT_TAG => RowKind::Count,
        _ => RowKind::Other,
    }
}

/// M1: a memory row's commutative cells (a counter, two maxima, put-if-absent provenance),
/// written by recall, dedup hits and near merges. Left out of "nothing newer" for a write,
/// and replayed raw whenever a commit touches nothing else.
fn commutative(family: &str, qualifier: &[u8]) -> bool {
    (family == STATS && qualifier == USES) || family == PEAK || family == SOURCES
}

/// Whether `c` deletes the memory's text (a delete of the memory: `delete_in` deletes the
/// source column, then the row).
fn deletes_text(c: &CopiedCell) -> bool {
    c.family == CONTENT
        && match c.kind {
            ChangeKind::DeleteFamily => true,
            ChangeKind::DeleteColumn | ChangeKind::DeleteCell => c.qualifier == TEXT,
            _ => false,
        }
}

fn put_text(c: &CopiedCell) -> Option<&[u8]> {
    if c.family != CONTENT || c.qualifier != TEXT || c.kind != ChangeKind::Put {
        return None;
    }
    match c.value() {
        Some(Value::Bytes(b)) => Some(b),
        _ => None,
    }
}

fn show(row: &[u8]) -> String {
    MemoryId::from_row(row).map_or_else(
        || String::from_utf8_lossy(row).into_owned(),
        |id| id.to_string(),
    )
}

impl Store {
    /// Replays one tail commit's changes to this store (D336 Amendment 3 §2) into `txn`:
    /// `changes` are the commit's changes to the store's tables, each named by its table.
    /// The caller adds the replay's mark and tag to `txn` and commits it, under its own gates
    /// (D331's range gate, D329's holds), whatever this returns: a skip or a refusal writes
    /// nothing here. Errors are the reads' and the index paths' (`Busy` while the text index
    /// repairs: retry). Hidden: not part of the API, outside the semver promise.
    #[doc(hidden)]
    pub fn replay_in(
        &self,
        txn: &mut Transaction,
        changes: &[(&str, &CopiedCell)],
    ) -> Result<Replayed> {
        let main = self.table.name();
        let own: Vec<&CopiedCell> = changes
            .iter()
            .filter(|(t, _)| *t == main)
            .map(|(_, c)| *c)
            .collect();
        if own.is_empty() {
            return Ok(Replayed::Skipped("derived_only"));
        }
        // M3: the `G` row. The loop's state is dropped; a configuration is refused.
        let mut kept = Vec::with_capacity(own.len());
        for c in own {
            if row_kind(&c.row) != RowKind::Global {
                kept.push(c);
                continue;
            }
            if c.family == META && CONFIG.contains(&c.qualifier.as_slice()) {
                return Ok(Replayed::Refused {
                    reason: "memory_config",
                    detail: format!(
                        "the store's {} changed on the old owner after the fork: make the change again",
                        String::from_utf8_lossy(&c.qualifier)
                    ),
                });
            }
            if c.family != META {
                return Ok(Replayed::Refused {
                    reason: "memory_config",
                    detail: format!("the store's G row's family {} changed", c.family),
                });
            }
        }
        if kept.is_empty() {
            return Ok(Replayed::Skipped("loop_state"));
        }
        if let Some(c) = kept.iter().find(|c| row_kind(&c.row) == RowKind::Other) {
            return Ok(Replayed::Refused {
                reason: "memory_config",
                detail: format!("a row the store doesn't know: {}", show(&c.row)),
            });
        }
        // M1/M2: a commit of commutative cells and counters alone goes in raw, always.
        let only_commutative = kept.iter().all(|c| match row_kind(&c.row) {
            RowKind::Count => true,
            RowKind::Memory => commutative(&c.family, &c.qualifier),
            _ => false,
        });
        if !only_commutative && let Some(r) = self.check_newer(txn, &kept)? {
            return Ok(r);
        }
        self.apply(txn, &kept)?;
        Ok(Replayed::Applied)
    }

    /// "Nothing newer" (§2, M1, M4): every memory row the commit touches, raw (delete markers
    /// count), against each of its changes' timestamps; its dedup rows likewise. A memory the
    /// commit deletes counts M1's cells too; any other write leaves them out. The reads put
    /// the rows in `txn`'s read set, so a write racing the replay conflicts its commit.
    fn check_newer(&self, txn: &mut Transaction, kept: &[&CopiedCell]) -> Result<Option<Replayed>> {
        let mut by_row: BTreeMap<&[u8], Vec<&CopiedCell>> = BTreeMap::new();
        for c in kept {
            by_row.entry(&c.row[..]).or_default().push(c);
        }
        let deleted: BTreeSet<&[u8]> = kept
            .iter()
            .filter(|c| row_kind(&c.row) == RowKind::Memory && deletes_text(c))
            .map(|c| &c.row[..])
            .collect();
        for (row, cs) in by_row {
            let kind = row_kind(row);
            if !matches!(kind, RowKind::Memory | RowKind::Dedup) {
                continue;
            }
            // The tail's own time for this row: its non-commutative changes' and its deletes'.
            // The counters and max aggregates take the fixed counter timestamp, which says
            // nothing of when (ai1249's S2 on #2294): with them, an insert's `peak` beside its
            // fields would make any commit to an existing memory look older than everything.
            let Some(oldest) = cs
                .iter()
                .filter(|c| c.kind.is_delete() || !commutative(&c.family, &c.qualifier))
                .map(|c| c.ts)
                .min()
            else {
                // Only commutative cells (M1): they merge, nothing to judge.
                continue;
            };
            // M4: a memory the commit deletes that was used here since was wanted here. Its
            // use marks are a counter and a max aggregate, at the fixed counter timestamp, so
            // no version's timestamp says when: `peak:last_used` holds the use's own time.
            if deleted.contains(row)
                && let Some(c) = txn.get(&self.table, row, PEAK, LAST_USED)?
                && let Some(used) = c.as_i64()
                && u64::try_from(used).is_ok_and(|u| u > oldest)
            {
                return Ok(Some(Replayed::Refused {
                    reason: "memory_newer",
                    detail: format!(
                        "{} (it was used here at {used}, after the tail's delete at {oldest})",
                        show(row)
                    ),
                }));
            }
            let stored = txn.read_row_logged(&self.table, row)?;
            let newer = stored.iter().find(|s| {
                s.ts > oldest
                    && (kind == RowKind::Dedup
                        || deleted.contains(row)
                        || !commutative(&s.family, &s.qualifier))
            });
            if let Some(s) = newer {
                let (reason, what) = match kind {
                    RowKind::Dedup => (
                        "memory_dedup_taken",
                        "its text's dedup key is held by a memory made since",
                    ),
                    _ => ("memory_newer", "it was written since"),
                };
                return Ok(Some(Replayed::Refused {
                    reason,
                    detail: format!(
                        "{} ({what}: {}:{} at {} is newer than the tail's {oldest})",
                        show(row),
                        s.family,
                        String::from_utf8_lossy(&s.qualifier),
                        s.ts
                    ),
                }));
            }
        }
        Ok(None)
    }

    /// The writes: the text through the store's text index (source cell at its tail
    /// timestamp), the vector raw and through the IVF index, everything else raw.
    fn apply(&self, txn: &mut Transaction, kept: &[&CopiedCell]) -> Result<()> {
        let t = &self.table;
        for c in kept {
            if row_kind(&c.row) == RowKind::Memory {
                if let Some(text) = put_text(c) {
                    let text = std::str::from_utf8(text).map_err(|_| {
                        Error::Corruption(format!("{}'s text isn't UTF-8", show(&c.row)))
                    })?;
                    self.index.put_in_at(txn, &c.row, text, c.ts)?;
                    continue;
                }
                if deletes_text(c) {
                    self.index.delete_in_at(txn, &c.row, c.ts)?;
                    if c.kind != ChangeKind::DeleteFamily {
                        continue;
                    }
                }
                self.replay_ivf(txn, c)?;
            }
            txn.push_logged(t, &c.row, &c.family, c.kind, &c.qualifier, c.ts, &c.stored);
        }
        Ok(())
    }

    /// The IVF index's half of a replayed vector change, with no counter change: the tail's
    /// own counter change goes in raw (M2).
    fn replay_ivf(&self, txn: &mut Transaction, c: &CopiedCell) -> Result<()> {
        let Some(Ivf::W(index, _)) = &self.ivf else {
            return Ok(());
        };
        if c.family != EMB {
            return Ok(());
        }
        let mut placed = pigeonhole_vector::Placed::new();
        match c.kind {
            ChangeKind::Put if c.qualifier == V => {
                let Some(e) = c.value().and_then(|v| match v {
                    Value::Vector(v) => v.to_f32_vec(),
                    _ => None,
                }) else {
                    return Err(Error::Corruption(format!(
                        "{}'s embedding isn't a vector",
                        show(&c.row)
                    )));
                };
                index.insert_f32_in(txn, &mut placed, &c.row, &e)?;
            }
            k if k.is_delete() => {
                index.delete_in(txn, &mut placed, &c.row)?;
            }
            _ => return Ok(()),
        }
        self.park(placed);
        Ok(())
    }
}
