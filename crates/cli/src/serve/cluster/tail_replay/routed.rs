//! D336 PR 3b (Amendment 3, with simp724's and ai1249's reviews): a tail commit that wrote a
//! text index's documents or a memory store is replayed as one transaction, never torn:
//!
//! - a text document the old owner indexed (its source cell and its `F{doc}` row in one
//!   commit) goes through the index's own path (`put_in_at` / `delete_in_at`, the source
//!   cell at its tail timestamp), unless the source cell here has anything newer (T1: its
//!   newest version, or a delete covering it, read raw), when it's skipped as superseded;
//! - a source cell written without its `F{doc}` row (a bypass, D309 §3) goes in raw, as
//!   the old owner wrote it, and is named `text_bypass`;
//! - the index's own rows are never replayed (its postings and statistics come out of the
//!   path above, its packs and rebuild pages from this owner's own work);
//! - a memory store's changes go to the store ([`pigeonhole_memory::Store::replay_in`]),
//!   which applies them whole or refuses them whole;
//! - a vector index's client write of an id (its `L…:vec:{id}` change with an `M{id}:map:l`
//!   change at the same timestamp: moves rewrite `M` at its own, older timestamp, V1) goes
//!   through the index ([`pigeonhole_vector::Index::replay_in`]), unless `M{id}` here has
//!   anything newer, when it's superseded; the index's other rows (centroids, versions,
//!   counts, a move's cells) are its own, recomputed by that path, and never replayed;
//! - every other change goes in raw (`Transaction::push_logged`), so a column delete
//!   keeps its tail timestamp and a newer version here survives it.
//!
//! The caller's own rows (D329's decision rows, the marks) and the tag go in the same
//! transaction, committed at `GroupSync`. A write racing the replay to a row the checks
//! read conflicts the commit, and the attempt runs again.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use pigeonhole::replication::CopiedCell;
use pigeonhole::{ChangeKind, ErrorCode, Pigeonhole, Table, Transaction, Value};
use pigeonhole_memory::replay::Replayed;
use pigeonhole_vector::{Placed, TailCell, TailReplayed};

use crate::serve::errors::ApiError;
use crate::serve::proto;

/// How many times a conflicted or busy attempt runs again before the replay stops (a rerun
/// resumes from the mark).
const ATTEMPTS: u32 = 32;

/// A text index's source column, from the map.
#[derive(Debug, Clone)]
pub(super) struct TextSource {
    pub(super) index: String,
    pub(super) table: String,
    pub(super) family: String,
    pub(super) qualifier: Vec<u8>,
}

/// The map's text indexes' sources.
pub(super) fn text_sources(map: &proto::ClusterMap) -> Vec<TextSource> {
    map.indexes
        .iter()
        .filter_map(|i| match &i.kind {
            Some(proto::index_placement::Kind::Text(t)) => Some(TextSource {
                index: i.name.clone(),
                table: t.source_table.clone(),
                family: t.source_family.clone(),
                qualifier: t.source_qualifier.to_vec(),
            }),
            _ => None,
        })
        .collect()
}

/// The map's vector indexes (each keeps a table of its name).
pub(super) fn vector_indexes(map: &proto::ClusterMap) -> BTreeSet<String> {
    map.indexes
        .iter()
        .filter(|i| matches!(i.kind, Some(proto::index_placement::Kind::Vector(_))))
        .map(|i| i.name.clone())
        .collect()
}

/// The memory store's tables (its own, its text index's, its IVF index's).
pub(super) fn store_tables(map: &proto::ClusterMap) -> BTreeSet<String> {
    map.memory
        .iter()
        .flat_map(|m| ["", "_text", "_ivf"].map(|s| format!("mem_{}{s}", m.store)))
        .collect()
}

/// How a commit's kept changes go in.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Plan {
    /// Pushed as logged.
    pub(super) raw: Vec<usize>,
    /// Through a text index: `(change, index into the sources)`.
    pub(super) text: Vec<(usize, usize)>,
    /// To the memory store.
    pub(super) memory: Vec<usize>,
    /// Through a vector index: its client writes, one per id.
    pub(super) vector: Vec<VectorWrite>,
    /// An index's own rows were dropped.
    pub(super) derived: bool,
    /// A source cell went in raw, written around its index.
    pub(super) bypass: bool,
}

impl Plan {
    /// Whether the commit needs a transaction (anything index- or store-routed).
    pub(super) fn routed(&self) -> bool {
        !self.text.is_empty() || !self.memory.is_empty() || !self.vector.is_empty() || self.derived
    }
}

/// A client's write of an id to a vector index, in a tail commit.
#[derive(Debug, PartialEq)]
pub(super) struct VectorWrite {
    pub(super) index: String,
    pub(super) id: Vec<u8>,
    /// Its timestamp, its `M{id}` change's.
    pub(super) ts: u64,
    /// The `L` put holding its vector (by index into the commit's changes); `None`: a
    /// delete.
    pub(super) put: Option<usize>,
}

/// The vector indexes' client writes among commit `c`'s kept changes (ai1249 on 3b).
/// Grouped by id: a cross-list upsert deletes the id's old `L` cell and puts the new one,
/// both beside its `M` put, so it's the put; with no `L` put beside an `M` change, an `L`
/// delete beside an `M` delete is a delete. Changes of an id with no `M` change at their
/// timestamp are a move's, the index's own.
fn vector_writes(
    c: &proto::TailCommit,
    kept: &[usize],
    vectors: &BTreeSet<String>,
) -> Vec<VectorWrite> {
    #[derive(Default)]
    struct Id {
        puts: Vec<(usize, u64)>,
        deletes: Vec<u64>,
        maps: Vec<(u64, bool)>,
    }
    let mut ids: BTreeMap<(&str, &[u8]), Id> = BTreeMap::new();
    for &i in kept {
        let ch = &c.changes[i];
        if !vectors.contains(&ch.table) {
            continue;
        }
        let delete = super::super::range_follow::change_kind(ch.kind).is_ok_and(|k| k.is_delete());
        match pigeonhole_vector::Index::tail_cell(&ch.row, &ch.family, &ch.qualifier) {
            TailCell::Vector(id) => {
                let e = ids.entry((ch.table.as_str(), id)).or_default();
                if delete {
                    e.deletes.push(ch.timestamp);
                } else {
                    e.puts.push((i, ch.timestamp));
                }
            }
            TailCell::Mapping(id) => {
                ids.entry((ch.table.as_str(), id))
                    .or_default()
                    .maps
                    .push((ch.timestamp, delete));
            }
            TailCell::Other => {}
        }
    }
    let mut out = Vec::new();
    for ((index, id), e) in ids {
        // The last of each: within one commit the last change of a cell wins (an insert then
        // a delete in one transaction, a bulk load's repeat of an id; ai1249's S1 on #2294).
        let write = e.maps.iter().rev().find_map(|&(ts, deleted)| {
            if deleted {
                e.deletes.contains(&ts).then_some((ts, None))
            } else {
                e.puts
                    .iter()
                    .rev()
                    .find(|&&(_, t)| t == ts)
                    .map(|&(i, _)| (ts, Some(i)))
            }
        });
        if let Some((ts, put)) = write {
            out.push(VectorWrite {
                index: index.to_owned(),
                id: id.to_vec(),
                ts,
                put,
            });
        }
    }
    out
}

/// Whether change `ch` writes or deletes source `s`'s cell.
fn touches_source(ch: &proto::RawChange, s: &TextSource) -> bool {
    ch.table == s.table
        && ch.family == s.family
        && (ch.qualifier[..] == s.qualifier[..] || family_delete(ch))
}

/// Whether `ch` is a family delete (one family's part of a row delete).
fn family_delete(ch: &proto::RawChange) -> bool {
    super::super::range_follow::change_kind(ch.kind).ok() == Some(ChangeKind::DeleteFamily)
}

/// Sorts commit `c`'s kept changes by how they go in.
pub(super) fn plan(
    c: &proto::TailCommit,
    kept: &[usize],
    sources: &[TextSource],
    store: &BTreeSet<String>,
    vectors: &BTreeSet<String>,
) -> Plan {
    let mut plan = Plan {
        vector: vector_writes(c, kept, vectors),
        ..Plan::default()
    };
    // The documents each index wrote `F{doc}` for in this commit: those it indexed.
    let mut indexed: BTreeMap<&str, BTreeSet<&[u8]>> = BTreeMap::new();
    for &i in kept {
        let ch = &c.changes[i];
        if sources.iter().any(|s| s.index == ch.table) {
            plan.derived = true;
            if let Some(doc) = pigeonhole_text::Index::forward_doc(&ch.row) {
                indexed.entry(ch.table.as_str()).or_default().insert(doc);
            }
        }
    }
    for &i in kept {
        let ch = &c.changes[i];
        if store.contains(&ch.table) {
            plan.memory.push(i);
        } else if vectors.contains(&ch.table) {
            // A vector index's rows: its client writes go through it (`plan.vector`), the
            // rest is its own.
            plan.derived = true;
        } else if sources.iter().any(|s| s.index == ch.table) {
            // The index's own rows: dropped.
        } else if let Some(s) = sources.iter().position(|s| {
            touches_source(ch, s)
                && indexed
                    .get(s.index.as_str())
                    .is_some_and(|d| d.contains(&ch.row[..]))
        }) {
            plan.text.push((i, s));
            // A row delete's family delete covers the source family's other columns too:
            // it also goes in raw.
            if family_delete(ch) {
                plan.raw.push(i);
            }
        } else {
            if sources.iter().any(|s| touches_source(ch, s)) {
                plan.bypass = true;
            }
            plan.raw.push(i);
        }
    }
    plan
}

/// What a routed commit came to.
#[derive(Debug)]
pub(super) enum Outcome {
    /// Committed: how many of its text changes were superseded here, and whether a source
    /// cell went in raw.
    Applied { superseded: u32, bypass: bool },
    /// Nothing written (`derived_only`, `loop_state`, or every change superseded).
    Skipped(&'static str),
    /// Refused whole, named.
    Refused(String),
}

/// What the attempt has to write besides the commit's own changes.
pub(super) struct Routed<'a> {
    pub(super) db: &'a Pigeonhole,
    pub(super) changes: &'a [proto::RawChange],
    pub(super) plan: &'a Plan,
    pub(super) sources: &'a [TextSource],
    pub(super) texts: &'a BTreeMap<String, Arc<pigeonhole_text::Index>>,
    pub(super) vectors: &'a BTreeMap<String, Arc<pigeonhole_vector::Index>>,
    pub(super) store: Option<&'a pigeonhole_memory::Store>,
}

/// An attempt's failure: run again, or stop.
enum Failed {
    Again,
    Stop(ApiError),
}

impl From<pigeonhole::Error> for Failed {
    fn from(e: pigeonhole::Error) -> Self {
        match e.code() {
            ErrorCode::Conflict | ErrorCode::Busy => Failed::Again,
            _ => Failed::Stop(e.into()),
        }
    }
}

impl From<pigeonhole_text::Error> for Failed {
    fn from(e: pigeonhole_text::Error) -> Self {
        match e {
            // A repair runs here: ai1249's T2 note, the replay waits it out.
            pigeonhole_text::Error::Busy => Failed::Again,
            pigeonhole_text::Error::Db(e) => e.into(),
            e => Failed::Stop(e.into()),
        }
    }
}

impl From<pigeonhole_memory::Error> for Failed {
    fn from(e: pigeonhole_memory::Error) -> Self {
        match e {
            pigeonhole_memory::Error::Db(e) => e.into(),
            pigeonhole_memory::Error::Text(e) => e.into(),
            e => Failed::Stop(
                crate::memcore::MemError::store_error("a tail replay's memory store commit", &e)
                    .into(),
            ),
        }
    }
}

impl From<pigeonhole_vector::Error> for Failed {
    fn from(e: pigeonhole_vector::Error) -> Self {
        match e {
            pigeonhole_vector::Error::Db(e) => e.into(),
            pigeonhole_vector::Error::Conflict(_) => Failed::Again,
            e => Failed::Stop(e.into()),
        }
    }
}

impl From<ApiError> for Failed {
    fn from(e: ApiError) -> Self {
        Failed::Stop(e)
    }
}

/// `ch` as the cell a store's replay reads.
fn cell(ch: &proto::RawChange) -> Result<CopiedCell, ApiError> {
    Ok(CopiedCell {
        family: ch.family.clone(),
        kind: super::super::range_follow::change_kind(ch.kind)?,
        row: ch.row.to_vec(),
        qualifier: ch.qualifier.to_vec(),
        ts: ch.timestamp,
        stored: ch.stored.to_vec(),
    })
}

impl Routed<'_> {
    /// Commits the commit in one transaction at `GroupSync`, with `finish`'s rows (D329's
    /// and the marks, and the tag) in it, running again on conflicts and while a text index
    /// repairs. `finish` runs once per attempt, after the commit's own writes.
    pub(super) fn commit(
        &self,
        mut finish: impl FnMut(&mut Transaction, &mut BTreeMap<String, Table>) -> Result<(), ApiError>,
    ) -> Result<Outcome, ApiError> {
        let cells = self.cells()?;
        // ai1249's B1, option 1 (the owner, numbers.md): a replayed vector write's mapping
        // keeps the tail write's timestamp, which the old owner's clock gave. The floor goes
        // above it first, durably, as a range move's target raises it: a client write here
        // after the replay sorts after it whatever this node's clock says. A dry run
        // ([`dry`](Self::dry)) raises nothing; a plain cell keeps D336 §5's timestamp.
        if let Some(newest) = self.plan.vector.iter().map(|w| w.ts).max() {
            self.db.raise_ts_floor(newest.saturating_add(1))?;
        }
        let mut tables: BTreeMap<String, Table> = BTreeMap::new();
        for attempt in 1..=ATTEMPTS {
            let mut tx = self.db.transaction()?;
            let tried = self
                .attempt(&mut tx, &cells, &mut tables)
                .and_then(|(o, placed)| {
                    if let Outcome::Applied { .. } = o {
                        finish(&mut tx, &mut tables)?;
                        tx.commit_with(pigeonhole::Durability::GroupSync)?;
                    }
                    Ok((o, placed))
                });
            match tried {
                Ok((o, placed)) => {
                    if let Outcome::Applied { .. } = o {
                        // Lists the writes left out of bounds split or merge now; a failure
                        // only delays that to the next write to them.
                        for (name, p) in placed {
                            if let Err(e) = self.vectors[&name].after_commit(p) {
                                eprintln!(
                                    "phdb serve: vector index {name}'s rebalance after a tail \
                                     replay's commit: {e}"
                                );
                            }
                        }
                    }
                    return Ok(o);
                }
                Err(Failed::Stop(e)) => return Err(e),
                Err(Failed::Again) if attempt < ATTEMPTS => {
                    std::thread::sleep(std::time::Duration::from_millis(
                        u64::from(attempt.min(10)) * 10,
                    ));
                }
                Err(Failed::Again) => {}
            }
        }
        Err(ApiError::unavailable(format!(
            "a tail commit's transaction conflicted, or found its text index repairing, {ATTEMPTS} \
             times: the replay stops, and a rerun resumes from the mark"
        )))
    }

    /// What [`commit`](Self::commit) would come to, for a dry run (simp724's S1 on #2294):
    /// the same attempt, with its checks (superseded, refused, the store's skips), in a
    /// transaction that's dropped. Nothing is written.
    pub(super) fn dry(&self) -> Result<Outcome, ApiError> {
        let cells = self.cells()?;
        let mut tables: BTreeMap<String, Table> = BTreeMap::new();
        for attempt in 1..=ATTEMPTS {
            let mut tx = self.db.transaction()?;
            match self.attempt(&mut tx, &cells, &mut tables) {
                // The `Placed`s go with the transaction: nothing committed to rebalance.
                Ok((o, _)) => return Ok(o),
                Err(Failed::Stop(e)) => return Err(e),
                Err(Failed::Again) if attempt < ATTEMPTS => {
                    std::thread::sleep(std::time::Duration::from_millis(
                        u64::from(attempt.min(10)) * 10,
                    ));
                }
                Err(Failed::Again) => {}
            }
        }
        Err(ApiError::unavailable(format!(
            "a tail commit's checks conflicted, or found its text index repairing, {ATTEMPTS} \
             times: the dry run stops"
        )))
    }

    /// The commit's memory store changes, as the store's replay reads them.
    fn cells(&self) -> Result<Vec<(&str, CopiedCell)>, ApiError> {
        self.plan
            .memory
            .iter()
            .map(|&i| Ok((self.changes[i].table.as_str(), cell(&self.changes[i])?)))
            .collect()
    }

    fn table(&self, tables: &mut BTreeMap<String, Table>, name: &str) -> Result<Table, ApiError> {
        if let Some(t) = tables.get(name) {
            return Ok(t.clone());
        }
        let t = self.db.table(name)?.open()?;
        tables.insert(name.to_owned(), t.clone());
        Ok(t)
    }

    fn attempt(
        &self,
        tx: &mut Transaction,
        cells: &[(&str, CopiedCell)],
        tables: &mut BTreeMap<String, Table>,
    ) -> Result<(Outcome, BTreeMap<String, Placed>), Failed> {
        // The store first: it reads before it writes, so a skip or a refusal leaves the
        // transaction empty, and the whole commit is refused with it.
        if !cells.is_empty() {
            let store = self.store.ok_or_else(|| {
                ApiError::failed_precondition(
                    "a tail commit wrote the memory store, which this node doesn't serve (no \
                     --memory): the replay stops",
                )
            })?;
            let refs: Vec<(&str, &CopiedCell)> = cells.iter().map(|(t, c)| (*t, c)).collect();
            match store.replay_in(tx, &refs)? {
                Replayed::Applied => {}
                Replayed::Skipped(why)
                    if self.plan.raw.is_empty()
                        && self.plan.text.is_empty()
                        && self.plan.vector.is_empty() =>
                {
                    return Ok((Outcome::Skipped(why), BTreeMap::new()));
                }
                // The rest of the commit still goes in; the store's part had nothing to write.
                Replayed::Skipped(_) => {}
                Replayed::Refused { reason, detail } => {
                    return Ok((
                        Outcome::Refused(format!("{reason}: {detail}")),
                        BTreeMap::new(),
                    ));
                }
            }
        }
        // T1: each indexed document's source cell, raw, against the tail change's timestamp.
        // Strictly newer: the new owner's clock is floored above the old owner's (D331's
        // stamp), so a version here at the same timestamp is the same write, copied before
        // the fork (simp724's N1).
        let mut superseded = 0;
        let mut through = Vec::new();
        for &(i, s) in &self.plan.text {
            let ch = &self.changes[i];
            let src = &self.sources[s];
            let t = self.table(tables, &src.table)?;
            let newer = tx.read_row_logged(&t, &ch.row)?.iter().any(|x| {
                x.family == src.family
                    && (x.qualifier[..] == src.qualifier[..] || x.kind == ChangeKind::DeleteFamily)
                    && x.ts > ch.timestamp
            });
            if newer {
                superseded += 1;
            } else {
                through.push((i, s));
            }
        }
        // Each id's client write, unless `M{id}` here is newer (the index reads it raw).
        let mut placed: BTreeMap<String, Placed> = BTreeMap::new();
        let mut vectors = 0;
        for w in &self.plan.vector {
            let index = self.vectors.get(&w.index).ok_or_else(|| {
                ApiError::failed_precondition(format!(
                    "vector index {} isn't open here: the replay stops, and a rerun resumes",
                    w.index
                ))
            })?;
            let p = placed.entry(w.index.clone()).or_default();
            let c = w.put.map(|i| cell(&self.changes[i])).transpose()?;
            let v = match &c {
                None => None,
                Some(c) => match c.value() {
                    Some(Value::Vector(v)) => Some(v),
                    _ => {
                        return Err(Failed::Stop(ApiError::failed_precondition(format!(
                            "tail commit's vector for id {:?} of index {} isn't a vector",
                            String::from_utf8_lossy(&w.id),
                            w.index
                        ))));
                    }
                },
            };
            match index.replay_in(tx, p, &w.id, w.ts, v)? {
                TailReplayed::Applied => vectors += 1,
                TailReplayed::Superseded => superseded += 1,
            }
        }
        if through.is_empty() && self.plan.raw.is_empty() && cells.is_empty() && vectors == 0 {
            return Ok((
                Outcome::Skipped(if superseded > 0 {
                    "superseded"
                } else {
                    "derived_only"
                }),
                BTreeMap::new(),
            ));
        }
        for &(i, s) in &through {
            let ch = &self.changes[i];
            let index = self.texts.get(&self.sources[s].index).ok_or_else(|| {
                ApiError::failed_precondition(format!(
                    "text index {} isn't open here: the replay stops, and a rerun resumes",
                    self.sources[s].index
                ))
            })?;
            let kind = super::super::range_follow::change_kind(ch.kind)?;
            if kind.is_delete() {
                index.delete_in_at(tx, &ch.row, ch.timestamp)?;
            } else {
                let c = cell(ch)?;
                let Some(Value::Bytes(text)) = c.value() else {
                    return Err(Failed::Stop(ApiError::failed_precondition(format!(
                        "tail commit's text for document {:?} of index {} isn't bytes",
                        String::from_utf8_lossy(&ch.row),
                        self.sources[s].index
                    ))));
                };
                let text = std::str::from_utf8(text).map_err(|_| {
                    ApiError::failed_precondition(format!(
                        "tail commit's text for document {:?} of index {} isn't UTF-8",
                        String::from_utf8_lossy(&ch.row),
                        self.sources[s].index
                    ))
                })?;
                index.put_in_at(tx, &ch.row, text, ch.timestamp)?;
            }
        }
        for &i in &self.plan.raw {
            let ch = &self.changes[i];
            let t = self.table(tables, &ch.table)?;
            if !t.families().contains(&ch.family.as_str()) {
                return Err(Failed::Stop(ApiError::failed_precondition(format!(
                    "table {} here has no family {}: its schema reconcile hasn't caught up; the \
                     replay stops, and a rerun resumes",
                    ch.table, ch.family
                ))));
            }
            tx.push_logged(
                &t,
                &ch.row,
                &ch.family,
                super::super::range_follow::change_kind(ch.kind)?,
                &ch.qualifier,
                ch.timestamp,
                &ch.stored,
            );
        }
        Ok((
            Outcome::Applied {
                superseded,
                bypass: self.plan.bypass,
            },
            placed,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A change of kind `kind` (`range_follow::change_kind`'s numbers) to index `vi`.
    fn ch(row: &[u8], family: &str, qualifier: &[u8], kind: u32, ts: u64) -> proto::RawChange {
        proto::RawChange {
            table: "vi".into(),
            row: row.to_vec().into(),
            family: family.into(),
            qualifier: qualifier.to_vec().into(),
            kind,
            timestamp: ts,
            ..Default::default()
        }
    }

    const PUT: u32 = 1;
    const DELETE_COLUMN: u32 = 4;
    const DELETE_FAMILY: u32 = 5;

    fn writes(changes: Vec<proto::RawChange>) -> Vec<(Vec<u8>, u64, Option<usize>)> {
        let c = proto::TailCommit {
            changes,
            ..Default::default()
        };
        let kept: Vec<usize> = (0..c.changes.len()).collect();
        let plan = plan(&c, &kept, &[], &BTreeSet::new(), &["vi".to_owned()].into());
        assert!(plan.derived && plan.raw.is_empty(), "{plan:?}");
        plan.vector
            .into_iter()
            .map(|w| (w.id, w.ts, w.put))
            .collect()
    }

    /// ai1249 on 3b: a client write of an id is its `L` change beside an `M{id}` change at
    /// the same timestamp; grouped by id, a cross-list upsert is its put. A move's cells
    /// (`M` at the id's older timestamp, no `M` delete) and the index's own rows aren't.
    #[test]
    fn a_vector_client_write_is_an_l_change_beside_its_mapping() {
        let l0 = b"L\0\0\0\x01";
        let l1 = b"L\0\0\0\x02";
        // The first insert into an empty index writes list 0's version too: still a write.
        assert_eq!(
            writes(vec![
                ch(b"C\0\0\0\0", "meta", b"v", PUT, 9),
                ch(b"G", "meta", b"next", PUT, 9),
                ch(l0, "vec", b"a", PUT, 9),
                ch(b"Ma", "map", b"l", PUT, 9),
                ch(b"N\0\0\0\0", "cnt", b"", PUT, 9),
            ]),
            [(b"a".to_vec(), 9, Some(2))]
        );
        // A cross-list upsert: the old list's delete and the new list's put, one write.
        assert_eq!(
            writes(vec![
                ch(l0, "vec", b"a", DELETE_COLUMN, 9),
                ch(l1, "vec", b"a", PUT, 9),
                ch(b"Ma", "map", b"l", PUT, 9),
            ]),
            [(b"a".to_vec(), 9, Some(1))]
        );
        // A bulk load's repeat of an id: its last put.
        assert_eq!(
            writes(vec![
                ch(l0, "vec", b"a", PUT, 9),
                ch(b"Ma", "map", b"l", PUT, 9),
                ch(l1, "vec", b"a", PUT, 9),
                ch(b"Ma", "map", b"l", PUT, 9),
            ]),
            [(b"a".to_vec(), 9, Some(2))]
        );
        // An insert then a delete in one transaction: the delete.
        assert_eq!(
            writes(vec![
                ch(l0, "vec", b"a", PUT, 9),
                ch(b"Ma", "map", b"l", PUT, 9),
                ch(l0, "vec", b"a", DELETE_COLUMN, 9),
                ch(b"Ma", "map", b"l", DELETE_COLUMN, 9),
            ]),
            [(b"a".to_vec(), 9, None)]
        );
        // A delete.
        assert_eq!(
            writes(vec![
                ch(l0, "vec", b"a", DELETE_COLUMN, 9),
                ch(b"Ma", "map", b"l", DELETE_COLUMN, 9),
            ]),
            [(b"a".to_vec(), 9, None)]
        );
        // A split's move of `a`: its mapping at its older timestamp. A merge's family
        // delete of a list's vectors. Neither is a client's.
        assert_eq!(
            writes(vec![
                ch(b"C\0\0\0\x02", "meta", b"v", PUT, 9),
                ch(l0, "vec", b"a", DELETE_COLUMN, 9),
                ch(l1, "vec", b"a", PUT, 9),
                ch(b"Ma", "map", b"l", PUT, 4),
                ch(l0, "vec", b"", DELETE_FAMILY, 9),
            ]),
            []
        );
    }
}
