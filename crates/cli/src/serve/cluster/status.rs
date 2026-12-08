use super::*;

impl Node {
    /// `Cluster.Status`: the node, its map version, and its directory's partition files.
    pub(super) fn status(&self) -> NodeStatus {
        self.status_with(false)
    }

    /// [`Self::status`]; with `open_only` (D332's survey, `StatusRequest.open_only`), only
    /// the partitions open here: no closed file is opened to read its identity (perf287).
    pub(super) fn status_with(&self, open_only: bool) -> NodeStatus {
        self.status_for(&StatusRequest {
            open_only,
            ..Default::default()
        })
    }

    /// [`Self::status`] for a covered failover's survey (D335 PR 4b-2): each counted replica
    /// copy answers its held prepares' shares too.
    pub(super) fn status_with_shares(&self) -> NodeStatus {
        self.status_for(&StatusRequest {
            held_prepare_shares: true,
            ..Default::default()
        })
    }

    /// `Cluster.Status` as `req` asks it.
    pub(super) fn status_for(&self, req: &StatusRequest) -> NodeStatus {
        let open_only = req.open_only;
        let (version, cluster_id, divergent, map) = {
            let st = self.state();
            (
                st.version(),
                st.map
                    .as_ref()
                    .map(|(m, _)| m.cluster_id.clone())
                    .unwrap_or_default(),
                st.divergent.iter().cloned().collect(),
                st.map.as_ref().map(|(m, _)| m.clone()),
            )
        };
        let mut partitions = Vec::new();
        let mut files: Vec<PathBuf> = std::fs::read_dir(&self.dir)
            .map(|d| {
                d.filter_map(|e| e.ok().map(|e| e.path()))
                    .filter(|p| p.extension().is_some_and(|x| x == "phdb"))
                    .collect()
            })
            .unwrap_or_default();
        files.sort();
        // The partitions this node has open: their identity comes from their own handle,
        // since a read-only open of a file a writer holds is refused (#1767).
        let open: std::collections::BTreeMap<String, crate::serve::router::PartRef> = self
            .server
            .get()
            .and_then(|o| o.shared.upgrade())
            .map(|shared| shared.router.partitions().into_iter().collect())
            .unwrap_or_default();
        let copies = self
            .server
            .get()
            .and_then(|o| o.shared.upgrade())
            .and_then(|shared| {
                shared
                    .router
                    .cluster
                    .as_ref()
                    .map(|c| c.replicas.load_full())
            })
            .unwrap_or_default();
        let spanning = self
            .server
            .get()
            .and_then(|o| o.shared.upgrade())
            .and_then(|shared| {
                shared
                    .router
                    .cluster
                    .as_ref()
                    .map(|c| Arc::clone(&c.spanning))
            });
        for path in files {
            let file = path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            let named = path
                .file_stem()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            let mut lp = LocalPartition {
                id: named.clone(),
                epoch: 0,
                file,
                ok: false,
                error: String::new(),
                ..Default::default()
            };
            // This node's replica copy (D328): its follower says how it is. Its file is held
            // open, and its identity row is its owner's, so it isn't read here.
            if let Some(copy) = copies.get(&named) {
                let c = copy.follower.copy_status();
                lp.role = proto::PartitionRole::Replica as i32;
                lp.set_replica_state(c.state);
                lp.replica_of = c.owner;
                lp.replica_applied_seqno = c.applied;
                // D335: what it acknowledges, its stored token's position. Its `n` stays 0:
                // a prepare's position is its own stream's (ICR 0149's amendment), never
                // compared across copies, so a failover ranks copies by commits and checks
                // their prepares by `held_prepares` (I3).
                lp.replica_applied_position =
                    (c.applied > 0).then(|| crate::serve::acks::Pos::commit(c.applied).into());
                // D335 PR 4b (I3): for a copy a failover counts (following or behind), the
                // position, the prepares it holds inert and those whose outcome it applied
                // come from one snapshot of its state table, which an apply writes in one
                // commit (simp724's finding on #2375): read apart, an apply between them
                // could drop a share whose decided commit the position doesn't show yet, and
                // the union would miss it. One it can't read isn't counted (state unknown).
                let counted = matches!(
                    c.state,
                    proto::ReplicaState::Following | proto::ReplicaState::Behind
                );
                let held = match copy.service.part() {
                    Ok(part) if counted => part.db.replica_holdings().map_err(|e| e.to_string()),
                    _ => Ok(None),
                };
                if let Ok(Some(h)) = &held {
                    let cap = self.server.get().map_or(16 << 20, |s| s.in_doubt_wal_bytes);
                    fill_holdings(&mut lp, h, req.held_prepare_shares, cap);
                }
                lp.replica_primary_seqno = c.primary_seqno;
                lp.replica_lag_ms = c.lag_ms;
                // The copy's identity epoch: its owner's at the bootstrap (`e_b`), which a
                // promotion checks against P's history (D328 PR 3).
                lp.epoch = copy
                    .service
                    .part()
                    .ok()
                    .and_then(|part| identity::read(&part.db).ok().flatten())
                    .map_or(0, |id| id.epoch);
                // #2154: a range move into the partition, as this copy's own progress rows
                // show it, so failover and promote can tell whether the copy holds the range.
                if let (Some(m), Ok(part)) = (&map, copy.service.part()) {
                    lp.moves = crate::serve::ranges::statuses(m, &named)
                        .into_iter()
                        .filter(|s| !s.source)
                        .map(|mut s| {
                            (s.copy_done, s.source_applied_seqno) =
                                super::range_follow::shown(&part.db, &s.id);
                            s
                        })
                        .collect();
                }
                lp.ok = c.state != proto::ReplicaState::Behind
                    && c.state != proto::ReplicaState::OwnerFeedOff;
                lp.error = if lp.ok { String::new() } else { c.last_error };
                if let Err(e) = held {
                    lp.set_replica_state(proto::ReplicaState::Unspecified);
                    lp.ok = false;
                    lp.error = format!("its held prepares couldn't be read: {e}");
                }
                partitions.push(lp);
                continue;
            }
            // An old owner's file open as a tail source (D336 PR 3a): no read of the file,
            // which the source holds.
            if let Some((h, epoch, bytes)) = self.tail_sources.shown(&named) {
                lp.role = proto::PartitionRole::TailSource as i32;
                lp.epoch = epoch;
                lp.tail_kept = Some(proto::TailKept {
                    bytes: bytes.unwrap_or_default(),
                    last_durable_seqno: self.tail_sources.end(&named, h, epoch).unwrap_or(0),
                });
                lp.ok = true;
                partitions.push(lp);
                continue;
            }
            // A partition being opened: no read of its file, whose read-only open would refuse
            // the node's own open (#1770). It shows as opening.
            if self.fences.is_opening(&named) {
                lp.set_state(proto::LocalPartitionState::Opening);
                lp.ok = true;
                partitions.push(lp);
                continue;
            }
            let read = match open.get(&named) {
                Some(part) => identity::read(&part.db),
                None if open_only => continue,
                None => identity::read_file(&path),
            };
            match read {
                Ok(None) => lp.error = "no identity row: run phdb cluster init-partition".into(),
                Err(e) => lp.error = e,
                Ok(Some(id)) => {
                    lp.epoch = id.epoch;
                    lp.error = if id.partition_id != named {
                        format!("the file says it's partition {:?}", id.partition_id)
                    } else if !cluster_id.is_empty() && id.cluster_id != cluster_id {
                        format!("the file is in cluster {:?}", id.cluster_id)
                    } else {
                        match map
                            .as_ref()
                            .and_then(|m| m.partitions.iter().find(|p| p.id == named))
                        {
                            Some(p) if p.node != self.id => {
                                format!("the map has it on node {:?}", p.node)
                            }
                            Some(p) if p.epoch != id.epoch => format!(
                                "the map has it at epoch {}, the file at {}",
                                p.epoch, id.epoch
                            ),
                            // A split's new partition is created before the change that
                            // records it: its own line, so a merge's rerun (which drops only
                            // files with exactly the line above) never takes it (audit120's
                            // S-a on #2131).
                            None if map.is_some() => match open.get(&named) {
                                Some(part) => identity::split_mark(&part.db),
                                None => identity::split_mark_file(&path),
                            }
                            .map_or_else(
                                |e| {
                                    format!(
                                        "the map has no such partition (its split mark \
                                         couldn't be read: {e})"
                                    )
                                },
                                |mark| match mark {
                                    Some(mark) => format!(
                                        "the map has no such partition yet: split {:?} \
                                         created it",
                                        mark.move_id
                                    ),
                                    None => "the map has no such partition".into(),
                                },
                            ),
                            _ => String::new(),
                        }
                    };
                    lp.ok = lp.error.is_empty();
                }
            }
            // D329: its shares held in doubt, the oldest first named, and why each waits.
            if let Some(part) = open.get(&named) {
                in_doubt(&mut lp, &part.db, &named, spanning.as_deref());
            }
            partitions.push(lp);
        }
        // #2387 (u2): this node's copy closed by a promote of it left pending, unstamped: its
        // position and holdings, from one snapshot of its file, so a rerun of the promote
        // counts it as the copy it was (`failover::candidates`) and computes its transfers.
        if let Some(m) = &map {
            // Not a file being opened (a promote's stamp among them, #2387's SHOULD 2): its
            // read-only open would refuse the node's own (#1770). Its row's epoch, 0, falls
            // outside P's history too, but that's not why it's skipped (cli692's item 2 on #2394).
            for lp in partitions
                .iter_mut()
                .filter(|lp| lp.role == 0 && lp.state() != proto::LocalPartitionState::Opening)
            {
                let Some(p) = m.partitions.iter().find(|p| p.id == lp.id) else {
                    continue;
                };
                if super::failover::pending_target(m, p).is_none_or(|t| *t != self.id)
                    || !(p.history_epoch <= lp.epoch && lp.epoch <= p.epoch)
                {
                    continue;
                }
                let path = self.dir.join(&lp.file);
                let read = pigeonhole::Pigeonhole::open(
                    &path,
                    pigeonhole::Options::default().read_only(true),
                )
                .and_then(|db| db.replica_holdings());
                match read {
                    Ok(Some(h)) => {
                        let cap = self.server.get().map_or(16 << 20, |s| s.in_doubt_wal_bytes);
                        fill_holdings(lp, &h, req.held_prepare_shares, cap);
                        // A closed copy has no follower to say it: its file's, for the promote's
                        // report. (An open copy's stays its follower's, as before #2387.)
                        lp.replica_applied_seqno = h.applied;
                    }
                    // No longer a replica: the pending promote's own stamp promoted it and
                    // stopped before its identity (#2156's window; simp724's MUST on #2387).
                    // A primary now, so a rerun keeps that run's claim and finishes it. Only
                    // because this is a pending promote's target: a copy counted at M with a
                    // position, so its file had the replica's state row. A file with the
                    // replica table and no state row also reads None, but isn't such a target
                    // (cli692's item 3 on #2394).
                    Ok(None) => lp.set_role(proto::PartitionRole::Owner),
                    Err(e) => {
                        lp.ok = false;
                        lp.error = format!("its held prepares couldn't be read: {e}");
                    }
                }
            }
        }
        // D336: a closed file a PENDING tail names as its old owner's is kept for the
        // replay, not misplaced (Amendment 2's M3): its bytes, and its last durable seqno
        // once a source open recovered it.
        if let Some(m) = &map {
            for lp in partitions.iter_mut().filter(|lp| lp.role == 0) {
                let Some(e) = m.failovers.iter().find(|e| {
                    e.kind() == proto::FailoverKind::Partition
                        && e.partition == lp.id
                        && e.from == self.id
                        && e.from_epoch == lp.epoch
                        && e.tail_state() == proto::TailState::Pending
                }) else {
                    continue;
                };
                if m.partitions
                    .iter()
                    .any(|p| p.id == lp.id && p.node == self.id)
                {
                    continue;
                }
                lp.tail_kept = Some(proto::TailKept {
                    bytes: std::fs::metadata(self.dir.join(&lp.file)).map_or(0, |md| md.len()),
                    last_durable_seqno: self
                        .tail_sources
                        .end(&lp.id, e.from_history_epoch, e.from_epoch)
                        .unwrap_or(0),
                });
                lp.error.clear();
                lp.ok = true;
            }
        }
        // D336: an owner's replay of an old owner's tail, the last one here.
        for lp in &mut partitions {
            lp.replay = self.replays.shown(&lp.id);
        }
        // Partitions the map places here with no file in DIR: what an operator most needs
        // to see before the node serves them (cli692's N1).
        if let Some(m) = &map {
            for p in m.partitions.iter().filter(|p| p.node == self.id) {
                if !partitions.iter().any(|lp| lp.id == p.id) {
                    partitions.push(LocalPartition {
                        id: p.id.clone(),
                        epoch: p.epoch,
                        file: format!("{}.phdb", p.id),
                        ok: false,
                        error: format!(
                            "the map places it here, but the directory has no {}.phdb",
                            p.id
                        ),
                        ..Default::default()
                    });
                }
            }
        }
        // Each open partition's reconcile (D317 ticket 5), through its own service.
        {
            let reconciled = self
                .reconciled
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for lp in &mut partitions {
                let here = map.as_ref().is_some_and(|m| {
                    m.partitions
                        .iter()
                        .any(|p| p.id == lp.id && p.node == self.id)
                });
                if here && let Some((v, o)) = reconciled.get(&lp.id) {
                    lp.reconciled_version = *v;
                    lp.reconcile_errors = o.errors.clone();
                    lp.unmapped_tables = o.unmapped.clone();
                    lp.adopted_tables = o.adopted.clone();
                }
            }
        }
        // An owner's file (D328): the map gives the partition to this node.
        for lp in &mut partitions {
            if lp.role == 0
                && map.as_ref().is_some_and(|m| {
                    m.partitions
                        .iter()
                        .any(|p| p.id == lp.id && p.node == self.id)
                })
            {
                lp.role = proto::PartitionRole::Owner as i32;
            }
        }
        // Each open partition's state, and a closed one's files (D317 ticket 6).
        for lp in &mut partitions {
            // One read (simp724's S1 on #1964): a reopen or a close between two would show
            // the partition as neither.
            let id = lp.id.clone();
            if let fence::Now::Served(gate) = self.fences.now(&id, |closed| closed.describe(lp)) {
                let (state, reason) = fence::gate_state(&gate);
                lp.set_state(state);
                lp.set_fence_reason(reason);
                // Both reasons at once (#1829): an operator-fenced partition may still await
                // its lease.
                lp.awaiting_peers = self.awaiting_peers(&id);
                lp.lease_remaining_ms = millis(self.lease_remaining(&id));
                // D332: its load, folded now if an interval has ended.
                if let Some(part) = open.get(&id) {
                    let l = self.partition_load(part);
                    (lp.load_cpu, lp.load_device, lp.load) = (l.cpu, l.device, l.load());
                    #[cfg(test)]
                    if let Some(at) = super::load::load_for(&self.dir) {
                        (lp.load_cpu, lp.load_device, lp.load) = (at, at, at);
                    }
                    // D331 PR 5's plan: absent until the first interval ends.
                    lp.write_bytes_rate = l.write_rate.map(|r| r as u64);
                    lp.file_bytes = used_bytes(&part.db);
                    // D335: its map replicas' acknowledgements, on its owner.
                    if let Some(p) = map
                        .as_ref()
                        .and_then(|m| m.partitions.iter().find(|p| p.id == id))
                        .filter(|p| p.node == self.id)
                    {
                        // #2333: what a planned promote's copy must reach. D335 PR 4b: below
                        // the seqnos its shares in doubt took, which its feed can't deliver
                        // until they're decided; the promote checks those by
                        // `held_prepares`.
                        lp.feed_head = Some(crate::serve::acks::settle_head(&part.db).pos.into());
                        let (acked, healthy) = part.acks.status(&p.replicas);
                        lp.acked_position = acked.map(Into::into);
                        lp.healthy_replicas = healthy;
                        // PR 2b: its fallback, while in it.
                        lp.degraded_from = part.acks.degraded_from().map(Into::into);
                        // PR 3b: the newest map version its acknowledgements settled under.
                        lp.acks_settled_version = part
                            .acks
                            .settled_version(|| crate::serve::acks::settle_head(&part.db));
                    }
                    // D331 PR 6: an owner's partition the map places nothing on (a merge
                    // emptied it): what still keeps it listed.
                    if let Some(m) = &map
                        && m.partitions.iter().any(|p| p.id == id && p.node == self.id)
                        && !super::map::placed(m, &id)
                    {
                        lp.drop_waits = part
                            .service()
                            .drop_waits(super::spanning::now_ms())
                            .unwrap_or_default();
                    }
                }
            }
            // D331: the moves naming it (the follower's lag comes with PR 4's follower). A
            // replica copy's row has them already, from its own progress rows (#2154, #2173).
            if let Some(m) = &map
                && lp.role != proto::PartitionRole::Replica as i32
            {
                lp.moves = crate::serve::ranges::statuses(m, &id);
                // PR 4b: a source whose move's retention hold lapsed; a target's follower.
                if let Some(copies) = self.range_copies() {
                    for s in lp.moves.iter_mut().filter(|s| s.source) {
                        s.retention_lapsed = copies.lapsed(&s.id);
                    }
                }
                // PR 5: a source's fence seqno, once its fence drained; either side's drop.
                if let Some(fences) = self.range_fences() {
                    for s in lp.moves.iter_mut().filter(|s| s.source) {
                        s.fence_seqno = fences.seqno(&s.id);
                    }
                }
                // #2330: a source's head, which the driver's CATCHING_UP gate times its
                // target's catch-up against, on the driver's clock.
                if let Some(part) = open.get(&id) {
                    let head = part.db.visible_seqno();
                    #[cfg(test)]
                    let head = if super::seams::seam(&super::seams::OLD_MOVE_HEAD, &self.dir) {
                        0
                    } else {
                        head
                    };
                    for s in lp.moves.iter_mut().filter(|s| s.source) {
                        s.source_head_seqno = head;
                    }
                }
                if let Some(drops) = self.range_drops() {
                    for s in &mut lp.moves {
                        s.dropped = drops.dropped(&s.id);
                    }
                }
                if let Some(follows) = self.range_follows() {
                    // The catch-up gate's lag (range_move's CATCHING_UP): the largest of the
                    // moves catching up into this partition, and unknown for one whose
                    // follower doesn't run here or hasn't measured it yet. It was never set
                    // before, so the gate read 0 and fenced the source as soon as the copy
                    // was done.
                    lp.move_follower_lag_ms = lp
                        .moves
                        .iter()
                        .filter(|s| !s.source && s.phase() == proto::MovePhase::CatchingUp)
                        .map(|s| {
                            follows
                                .progress(&s.id)
                                .map_or(super::range_follow::LAG_UNKNOWN, |p| {
                                    p.lag_ms.load(std::sync::atomic::Ordering::Relaxed)
                                })
                        })
                        .max()
                        .unwrap_or(0);
                    for s in lp.moves.iter_mut().filter(|s| !s.source) {
                        if let Some(p) = follows.progress(&s.id) {
                            s.copied_bytes =
                                p.copied_bytes.load(std::sync::atomic::Ordering::Relaxed);
                            s.copy_done = p.copy_done.load(std::sync::atomic::Ordering::Relaxed);
                            s.source_applied_seqno =
                                p.applied.load(std::sync::atomic::Ordering::Acquire);
                            s.follower_error = p
                                .failed
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .clone()
                                .unwrap_or_default();
                            s.follower_waiting = p
                                .waiting
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .clone();
                            // D335 PR 3c: what this partition's replicas must acknowledge.
                            if let Some(r) = m.moves.iter().find(|r| r.id == s.id)
                                && let Some(part) = open.get(&id)
                            {
                                s.acks_target = acks_target(r, &p, &part.db).map(Into::into);
                            }
                        }
                    }
                }
            }
        }
        let (writer, writer_term, writer_lease) = map.as_ref().map_or_else(
            || (String::new(), self.grants.voted(), Duration::ZERO),
            |m| {
                (
                    schema::writer(m).to_owned(),
                    self.grants.term_floor(m),
                    self.writer_lease_status(m),
                )
            },
        );
        let (move_rate_bytes, move_retention_cap, max_move_followers) =
            self.range_copies().map_or((0, 0, 0), |s| {
                let (rate, cap, followers) = s.limits();
                (rate, cap, u32::try_from(followers).unwrap_or(u32::MAX))
            });
        NodeStatus {
            move_rate_bytes,
            move_retention_cap,
            max_move_followers,
            balancer: self.balancer_state(),
            writer,
            writer_term,
            writer_lease_remaining_ms: millis(writer_lease),
            failover_blocked: self.failovers.blocked(),
            grants: self.grants.granted(),
            node_id: self.id.clone(),
            map_version: version,
            cluster_id,
            partitions,
            divergent,
            grace_remaining_ms: millis(self.grants.grace_remaining()),
            lease_ms: millis(self.grants.lease()),
            map_features: build_features(&self.dir),
            degraded: self.degraded.list(),
            replication_listen: self.replication_listen().to_owned(),
            // D335 PR 4b-2: what a stamp to this node may carry (#2387).
            max_request_bytes: self
                .server
                .get()
                .and_then(|s| s.shared.upgrade())
                .map_or(0, |sh| sh.limits.max_request_bytes as u64),
        }
    }
}

/// The map fields and request features this build keeps ([`MAP_FEATURES`]), as `Status`
/// reports them (`NodeStatus.map_features`), and as a map's `adopted_features` is checked
/// against when this node takes a map or starts from its own (D336's adopted features). A
/// test's older-build seams leave out what they name.
pub(crate) fn build_features(dir: &std::path::Path) -> Vec<String> {
    let _ = dir;
    MAP_FEATURES
        .iter()
        .filter(|&&f| {
            #[cfg(test)]
            if OLD_FEATURE
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .any(|(d, g)| *g == f && dir.starts_with(d))
            {
                return false;
            }
            #[cfg(test)]
            if f == NEAREST_QUALIFIERS_FEATURE && old_nearest(dir, OldNearest::Status) {
                return false;
            }
            #[cfg(test)]
            if f == INDEXES_FEATURE
                && OLD_INDEXES
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .iter()
                    .any(|d| dir.starts_with(d))
            {
                return false;
            }
            #[cfg(test)]
            if f == INDEX_BULK_LOAD_FEATURE
                && OLD_BULK_LOAD
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .iter()
                    .any(|d| dir.starts_with(d))
            {
                return false;
            }
            #[cfg(test)]
            if f == LEASES_FEATURE && fence::pre_lease(dir) {
                return false;
            }
            #[cfg(test)]
            if f == MEMORY_TOOL_FIELDS_FEATURE
                && OLD_MEMORY
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .iter()
                    .any(|d| dir.starts_with(d))
            {
                return false;
            }
            let _ = f;
            true
        })
        .map(|&f| f.to_owned())
        .collect()
}

/// The bytes partition `db`'s file holds here, for the balancer (D332) and a move's plan:
/// its length less the free space inside it (#2150). The length alone never shrinks while
/// the partition is served: a split's cleanup or a large delete frees space inside the file,
/// and D333 punches it with the length kept, so a partition split for size would be split
/// again every dwell. The file's length if the engine can't say (that's what was reported
/// before).
pub(super) fn used_bytes(db: &pigeonhole::Pigeonhole) -> u64 {
    match db.info() {
        Ok(info) => info.file_bytes.saturating_sub(info.free_bytes.unwrap_or(0)),
        // The path the database opened, not one built from the id (CodeQL on #2103).
        Err(_) => std::fs::metadata(db.path()).map_or(0, |m| m.len()),
    }
}

/// D335 PR 3c: the position a move's target's acked frontier must reach before the move goes
/// on (`MoveStatus.acks_target`): at CATCHING_UP its feed head now; at HANDING_OVER, once
/// its follower applied the source through `final_seqno`, its feed head then, taken once and
/// kept (any head after the follower's last commit for the move covers it). `None`
/// otherwise.
fn acks_target(
    r: &proto::RangeMove,
    p: &super::range_follow::Progress,
    db: &pigeonhole::Pigeonhole,
) -> Option<crate::serve::acks::Pos> {
    use std::sync::atomic::Ordering;
    match super::map::phase(r) {
        proto::MovePhase::CatchingUp => Some(crate::serve::acks::feed_head(db)),
        proto::MovePhase::HandingOver
            if r.final_seqno != 0 && p.applied.load(Ordering::Acquire) >= r.final_seqno =>
        {
            let mut kept = p
                .acks_target
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Some(*kept.get_or_insert_with(|| crate::serve::acks::feed_head(db)))
        }
        _ => None,
    }
}

/// A copy's position and prepares, from one snapshot of its state ([`Pigeonhole::replica_holdings`],
/// I3): what it holds inert, what it applied the outcome of, from where that list is
/// complete, and, if `shares`, the held shares' bodies up to `cap` bytes (none past it: a
/// failover then blocks naming them).
fn fill_holdings(
    lp: &mut LocalPartition,
    h: &pigeonhole::replication::ReplicaHoldings,
    shares: bool,
    cap: u64,
) {
    let text = |x: &[u8]| String::from_utf8_lossy(x).into_owned();
    lp.replica_applied_position =
        (h.applied > 0).then(|| crate::serve::acks::Pos::commit(h.applied).into());
    lp.held_prepares = h
        .held
        .iter()
        .map(|(x, s)| proto::PrepareRef {
            xid: text(x),
            seqno: *s,
        })
        .collect();
    // #2375: the shares whose outcome it applied, so a failover tells "M resolved X" from
    // "M never got X".
    lp.resolved_prepares = h
        .resolved
        .iter()
        .map(|(x, at)| proto::PrepareRef {
            xid: text(x),
            seqno: *at,
        })
        .collect();
    lp.resolved_complete_above = h.complete_above;
    if shares {
        let total: u64 = h
            .held_shares
            .iter()
            .map(|s| super::prepare_transfer::bytes(s))
            .sum();
        if total <= cap {
            lp.held_prepare_shares = h
                .held
                .iter()
                .zip(&h.held_shares)
                .map(|((x, s), shares)| super::prepare_transfer::held(x, *s, shares.clone()))
                .collect();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    /// #2150: what Status reports as a partition's size falls when space inside its file is
    /// freed, though the file's length doesn't.
    #[test]
    fn a_partitions_size_is_what_its_file_holds_not_its_length() {
        let dir = pigeonhole::doc_support::temp_dir();
        let db = pigeonhole::Pigeonhole::open(
            dir.join("p1.phdb"),
            pigeonhole::Options::default().shards(1),
        )
        .unwrap();
        let t = db
            .table("big")
            .unwrap()
            .family("f", pigeonhole::Family::default())
            .create()
            .unwrap();
        // Incompressible values (a fixed xorshift stream), so the file holds what was written.
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        for i in 0..2048u32 {
            let value: Vec<u8> = (0..(4 << 10) / 8)
                .flat_map(|_| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x.to_le_bytes()
                })
                .collect();
            t.mutate(format!("r{i:05}").as_bytes())
                .put("f", b"q", &value)
                .commit()
                .unwrap();
        }
        db.flush().unwrap();
        let full = super::used_bytes(&db);
        assert!(full >= 8 << 20, "{full}");
        db.drop_table("big").unwrap();
        db.flush().unwrap();
        let length = std::fs::metadata(db.path()).unwrap().len();
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let used = super::used_bytes(&db);
            if used < full / 2 {
                assert!(used < length, "{used} of {length}");
                break;
            }
            assert!(Instant::now() < deadline, "still {used} of {full}");
            std::thread::sleep(Duration::from_millis(50));
        }
        db.close().unwrap();
    }
}
