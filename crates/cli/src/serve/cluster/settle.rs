//! D335 PR 3b: the map's writer takes the second step of a two-step change of a
//! partition's replicas or `replica_acks` (design §8's config changes).
//!
//! The first step (an operator's map, a forced map made into one, or a move's leave) keeps
//! the old configuration for failover, `replicas_leaving` and `replica_acks_failover`, while
//! the owner acknowledges writes by the new one. Once the owner reports
//! `LocalPartition.acks_settled_version` at or past the map's version, every write it
//! acknowledged is held under the new configuration, so the writer drops both: the leaving
//! copies close, and failover takes the new `replica_acks`. While the owner is down the map
//! stays at the first step, whose old configuration still covers every acknowledged write.

use super::*;

/// The tests' hold seam: the map's writer over one of these directories takes no second
/// step, so a partition stays at its first (D336 PR 4's test of a node leaving).
#[cfg(test)]
pub(crate) static HOLD_SETTLE: std::sync::Mutex<Vec<std::path::PathBuf>> =
    std::sync::Mutex::new(Vec::new());

impl Node {
    /// The writer's duty, each round: finish every partition whose owner has settled.
    /// Nothing while this node isn't the map's writer, or nothing is settling.
    pub(crate) async fn finish_two_steps(self: &Arc<Self>) {
        let Ok(current) = self.get_map() else {
            return;
        };
        if super::schema::writer(&current) != self.id {
            return;
        }
        #[cfg(test)]
        if HOLD_SETTLE
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&self.dir)
        {
            return;
        }
        let mut settled = Vec::new();
        for p in current.partitions.iter().filter(|p| map::settling(p)) {
            // The owner at P's epoch, holding this map (or a later one): it reports the
            // version its acknowledgements settled under.
            match self.row_of(&p.node, &p.id).await {
                Ok(Some(lp))
                    if lp.epoch == p.epoch && lp.acks_settled_version >= current.map_version =>
                {
                    settled.push(p.id.clone());
                }
                _ => {}
            }
        }
        if settled.is_empty() {
            return;
        }
        let mut next = current.clone();
        next.map_version += 1;
        for q in next
            .partitions
            .iter_mut()
            .filter(|q| settled.contains(&q.id))
        {
            q.replicas_leaving.clear();
            q.replica_acks_failover = None;
        }
        match self
            .set_map_as(
                SetMapRequest {
                    copies: Vec::new(),
                    expected_map_version: current.map_version,
                    map: Some(next),
                    force: false,
                },
                Transition::Settled,
            )
            .await
        {
            Ok(_) => eprintln!(
                "phdb serve: {} settled under its new replicas and replica_acks: the change's \
                 second step is in the map",
                settled.join(", ")
            ),
            Err(e) => eprintln!(
                "phdb serve: the second step of a replica change ({}): {}",
                settled.join(", "),
                e.message
            ),
        }
    }
}
