//! D336 PR 4: the map's writer replays old owners' tails on its own and rejoins the old
//! owners as replicas (the owner's Q1 and Q3; ICR 0147's automatic replay).
//!
//! Each lease round, after the failovers, the writer looks at every partition failover event
//! in its map:
//! - **PENDING, with the partition's replay on** ([`map::replays_tails`]): what `phdb cluster
//!   replay-tail` does, a step a round.
//!   - The owner reports a finished replay of the event (C4's test): the writer sets it DONE.
//!     [`Node::check_tails`] asks the owner again before the map is taken.
//!   - It reports one running: nothing.
//!   - Otherwise, at most once per failover window (`failover_after`): the old node's
//!     partition, if still open there fenced, is closed (a source is a closed file, M2);
//!     else the owner is asked to start the replay (`Cluster.ReplayTail`), which resumes from
//!     its mark after a crash or a stop.
//! - **DONE or DISCARDED, with `failover_rejoin`:** while the old node still holds the file
//!   the event names (its epoch, closed, no tail source open), the old node rejoins.
//!   - The old file is moved aside on the node first (`drop-partition`: the node isn't
//!     listed, so nothing stops it), then the node is added to `replicas` (one step, under
//!     D335 too), and its copy opens and bootstraps.
//!   - Still open there, fenced: closed first.
//!   - Once the file is gone, the event names nothing there, so an operator who later drops
//!     the replica isn't overridden (the coordinator's order). An add that fails after the
//!     drop is owed and retried; only a crash or a change of writer between the two leaves
//!     the node out, its old file aside, for the operator to add as with the flag off.

use super::*;
use crate::serve::proto::{
    FailoverKind, LocalPartitionState as St, PartitionRole as Role, TailState as T,
};

impl Node {
    /// [`Node::tend_tails`] in a task of its own, after a lease round's duties: one pass at a
    /// time, and a round that finds one running leaves it.
    pub(crate) fn spawn_tend_tails(self: &Arc<Self>) {
        use std::sync::atomic::Ordering;
        if self.tending_tails.swap(true, Ordering::AcqRel) {
            return;
        }
        /// Clears `tending_tails` however the pass ends, a panic included.
        struct Done(std::sync::Weak<Node>);
        impl Drop for Done {
            fn drop(&mut self) {
                if let Some(node) = self.0.upgrade() {
                    node.tending_tails.store(false, Ordering::Release);
                }
            }
        }
        let done = Done(Arc::downgrade(self));
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        rt.spawn(async move {
            if let Some(node) = done.0.upgrade() {
                node.tend_tails().await;
            }
            drop(done);
        });
    }

    /// The writer's duty, each round: every old owner's tail it replays on its own, and
    /// every old owner it rejoins. Nothing while this node isn't the map's writer.
    pub(crate) async fn tend_tails(self: &Arc<Self>) {
        let Ok(current) = self.get_map() else {
            return;
        };
        // Only the events still in the map keep their pacing and owed rejoins (simp724's N1).
        let live: HashSet<(String, u64)> = current
            .failovers
            .iter()
            .map(|e| (e.partition.clone(), e.to_epoch))
            .collect();
        self.tail_steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .retain(|k, _| live.contains(k));
        self.rejoins().retain(|k| live.contains(k));
        if super::schema::writer(&current) != self.id {
            return;
        }
        let events: Vec<proto::FailoverEvent> = current
            .failovers
            .iter()
            .filter(|e| e.kind() == FailoverKind::Partition)
            .cloned()
            .collect();
        for e in events {
            let Some(p) = current.partitions.iter().find(|p| p.id == e.partition) else {
                continue;
            };
            let step = match e.tail_state() {
                T::Pending if map::replays_tails(&current, p) => self.auto_replay(p, &e).await,
                T::Done | T::Discarded if current.failover_rejoin => {
                    self.rejoin(&current, p, &e).await
                }
                _ => continue,
            };
            if let Err(why) = step {
                eprintln!(
                    "phdb serve: partition {}'s old owner's tail (node {}, history epoch {}): \
                     {}",
                    e.partition, e.from, e.from_history_epoch, why.message
                );
            }
        }
    }

    /// One PENDING tail of partition `p`, replayed on its own.
    async fn auto_replay(
        self: &Arc<Self>,
        p: &proto::Partition,
        e: &proto::FailoverEvent,
    ) -> Result<(), ApiError> {
        let owner = self.row_of(&p.node, &p.id).await?;
        if let Some(r) = owner
            .as_ref()
            .filter(|lp| lp.epoch == p.epoch)
            .and_then(|lp| lp.replay.as_ref())
            .filter(|r| {
                (r.from_history_epoch, r.from_epoch) == (e.from_history_epoch, e.from_epoch)
            })
        {
            if r.running {
                return Ok(());
            }
            if r.last_error.is_empty() && r.source_end > 0 && r.mark >= r.source_end {
                return self.set_tail_done(e, r.mark).await;
            }
        }
        if !self.tail_step_due(&p.id, e.to_epoch) {
            return Ok(());
        }
        let old = self.row_of(&e.from, &p.id).await?;
        if old.as_ref().is_some_and(|lp| open_old_file(lp, e)) {
            self.on_old_node(&e.from, &p.id, OldNodeStep::Close).await?;
            self.replays.count_auto(&p.id, "closed");
            return Ok(());
        }
        let req = proto::ReplayTailRequest {
            partition: p.id.clone(),
            from_history_epoch: e.from_history_epoch,
            from_epoch: e.from_epoch,
            dry_run: false,
            // Started, not waited for: the next rounds read its progress.
            timeout_ms: 1,
        };
        if p.node == self.id {
            Box::pin(self.replay_tail(req)).await?;
        } else {
            let address = self
                .address_of(&p.node)
                .map_err(|f| ApiError::unavailable(f.message().to_owned()))?;
            let mut c = self.client(&address).await.map_err(ApiError::unavailable)?;
            c.replay_tail(self.request(req).map_err(ApiError::internal)?)
                .await
                .map_err(|s| {
                    ApiError::unavailable(format!("node {:?}: {}", p.node, s.message()))
                })?;
        }
        self.replays.count_auto(&p.id, "started");
        Ok(())
    }

    /// Sets `e`'s tail DONE at `mark`, in the map as it is now, if it's still PENDING there.
    async fn set_tail_done(
        self: &Arc<Self>,
        e: &proto::FailoverEvent,
        mark: u64,
    ) -> Result<(), ApiError> {
        let mut next = self.get_map()?;
        let still = next.failovers.iter().any(|f| {
            f.kind == e.kind
                && f.partition == e.partition
                && f.to == e.to
                && f.to_epoch == e.to_epoch
                && f.tail_state() == T::Pending
        });
        if !still {
            return Ok(());
        }
        let expected = next.map_version;
        super::replay_cli::set_tail(&mut next, e, T::Done, mark);
        self.set_map(SetMapRequest {
            copies: Vec::new(),
            expected_map_version: expected,
            map: Some(next),
            force: false,
        })
        .await?;
        self.replays.count_auto(&e.partition, "done");
        eprintln!(
            "phdb serve: partition {}'s old owner's tail (node {}, history epoch {}) replayed \
             on its own through origin seqno {mark}: DONE",
            e.partition, e.from, e.from_history_epoch
        );
        Ok(())
    }

    /// `e`'s old node rejoins partition `p` as a replica: its old file moved aside first,
    /// then the node added to `replicas`, a step a round, while it still holds the old file
    /// `e` names. The file is the once-only condition: once it's gone, the event names
    /// nothing on the node, so a replica the operator drops later is never added back.
    async fn rejoin(
        self: &Arc<Self>,
        current: &proto::ClusterMap,
        p: &proto::Partition,
        e: &proto::FailoverEvent,
    ) -> Result<(), ApiError> {
        let n = &e.from;
        let key = (p.id.clone(), e.to_epoch);
        if p.node == *n || !current.nodes.iter().any(|x| x.id == *n) {
            self.forget_rejoin(&key);
            return Ok(());
        }
        // Dropped here for the rejoin, and not added yet (a map conflict, a lost lease): the
        // add again, now the file is gone. Only a crash or a change of writer between the
        // two loses this, and leaves the node out with its old file aside, as with
        // `failover_rejoin` off.
        if self.rejoin_owed(&key) {
            self.add_replica(p, e).await?;
            self.forget_rejoin(&key);
            return Ok(());
        }
        // A settled event stays in the map's last 16 long after its rejoin: its old node is
        // asked at most once per failover window, each step with it.
        if !self.tail_step_due(&p.id, e.to_epoch) {
            return Ok(());
        }
        let Some(old) = self.row_of(n, &p.id).await? else {
            return Ok(());
        };
        if old.epoch != e.from_epoch || matches!(old.role(), Role::TailSource | Role::Replica) {
            return Ok(());
        }
        match old.state() {
            St::Opening | St::Serving => Ok(()),
            St::Fenced => {
                self.on_old_node(n, &p.id, OldNodeStep::Close).await?;
                self.replays.count_auto(&p.id, "closed");
                Ok(())
            }
            // Holding a copy already: listed (the operator's own rejoin, mid-way), or leaving
            // under D335's two steps, whose copy stays open until the writer's second step
            // (the coordinator's ruling on #2316). Neither re-added nor its file moved.
            _ if map::holds_copy(p, n) => Ok(()),
            _ => {
                self.on_old_node(n, &p.id, OldNodeStep::Drop).await?;
                self.replays.count_auto(&p.id, "dropped");
                // Logged before the add, so a crash between the two leaves a line that says
                // where the file went and that the node still needs adding (ai1249 on #2316).
                eprintln!(
                    "phdb serve: node {n}'s old file of partition {} moved aside there (its \
                     tail is {}); adding the node to the partition's replicas",
                    p.id,
                    e.tail_state().as_str_name()
                );
                self.owe_rejoin(&key);
                self.add_replica(p, e).await?;
                self.forget_rejoin(&key);
                Ok(())
            }
        }
    }

    fn rejoins(&self) -> std::sync::MutexGuard<'_, HashSet<(String, u64)>> {
        self.rejoins_owed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn rejoin_owed(&self, key: &(String, u64)) -> bool {
        self.rejoins().contains(key)
    }

    fn owe_rejoin(&self, key: &(String, u64)) {
        self.rejoins().insert(key.clone());
    }

    fn forget_rejoin(&self, key: &(String, u64)) {
        self.rejoins().remove(key);
    }

    /// Adds `e`'s old node to `p`'s replicas, in the map as it is now.
    async fn add_replica(
        self: &Arc<Self>,
        p: &proto::Partition,
        e: &proto::FailoverEvent,
    ) -> Result<(), ApiError> {
        let mut next = self.get_map()?;
        let expected = next.map_version;
        let Some(q) = next
            .partitions
            .iter_mut()
            .find(|q| q.id == p.id && q.epoch == p.epoch && q.node != e.from)
        else {
            return Ok(());
        };
        if map::holds_copy(q, &e.from) {
            return Ok(());
        }
        q.replicas.push(e.from.clone());
        next.map_version += 1;
        self.set_map(SetMapRequest {
            copies: Vec::new(),
            expected_map_version: expected,
            map: Some(next),
            force: false,
        })
        .await?;
        self.replays.count_auto(&p.id, "rejoined");
        eprintln!(
            "phdb serve: node {} rejoins partition {} as a replica: its old owner's tail is {}",
            e.from,
            p.id,
            e.tail_state().as_str_name()
        );
        Ok(())
    }

    /// Closes, or moves aside, partition `id` on node `n` (this one or a peer).
    async fn on_old_node(
        self: &Arc<Self>,
        n: &str,
        id: &str,
        step: OldNodeStep,
    ) -> Result<(), ApiError> {
        if n == self.id {
            return match step {
                OldNodeStep::Close => self.close(id).await,
                OldNodeStep::Drop => self.drop_partition(id).await.map(|_| ()),
            };
        }
        let address = self
            .address_of(n)
            .map_err(|f| ApiError::unavailable(f.message().to_owned()))?;
        let mut c = self.client(&address).await.map_err(ApiError::unavailable)?;
        let req = self
            .request(proto::PartitionRequest {
                partition: id.to_owned(),
                ..Default::default()
            })
            .map_err(ApiError::internal)?;
        match step {
            OldNodeStep::Close => c.close(req).await.map(|_| ()),
            OldNodeStep::Drop => c.drop_partition(req).await.map(|_| ()),
        }
        .map_err(|s| ApiError::unavailable(format!("node {n:?}: {}", s.message())))
    }

    /// Whether the writer may take a step that asks the old node or starts a replay for
    /// partition `id`'s event at `to_epoch`: at most once per failover window, so a node
    /// that's down or a replay that keeps failing isn't asked each round. Records the step.
    fn tail_step_due(&self, id: &str, to_epoch: u64) -> bool {
        let now = tokio::time::Instant::now();
        let mut tries = self
            .tail_steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let key = (id.to_owned(), to_epoch);
        if tries
            .get(&key)
            .is_some_and(|at| now.duration_since(*at) < self.peers.failover_after)
        {
            return false;
        }
        tries.insert(key, now);
        true
    }
}

/// What the writer asks of an old node.
#[derive(Debug, Clone, Copy)]
enum OldNodeStep {
    /// `Cluster.Close`: the old owner's partition, still open there fenced.
    Close,
    /// `Cluster.DropPartition`: the old file, moved aside for the copy.
    Drop,
}

/// Whether `lp`, the old node's line for the partition, is the old owner's partition still
/// open there, fenced: a tail's source is a closed file (Amendment 2's M2).
fn open_old_file(lp: &proto::LocalPartition, e: &proto::FailoverEvent) -> bool {
    lp.epoch == e.from_epoch
        && !matches!(lp.role(), Role::TailSource | Role::Replica)
        && lp.state() == St::Fenced
}
