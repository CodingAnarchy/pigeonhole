//! D335: a node's replication listener (`--cluster-replication-listen`), as the map names it
//! (`Node.replication_address`) and the node reports it (`NodeStatus.replication_listen`).
//!
//! A replica copy's follower dials its owner's `replication_address` when the map sets one,
//! so the owner serves its `FollowAcked` streams on connections a runtime of their own runs
//! (the D335 bar's item 4: the ack's return hop off the client-facing runtime). The main
//! listener serves replication too: a follower on an older build ignores the field, and a
//! follower that can't reach the replication listener falls back to `address`.
//!
//! The writer takes a non-forced map that sets or changes a node's `replication_address`
//! only as that node reports it: an older build reports none, so only a node running a
//! build with the flag gets one. A node whose flag and map entry differ warns at start and
//! at each install.

use std::sync::Arc;

use super::proto::{ClusterMap, StatusRequest};
use super::{ApiError, Node};

/// The nodes whose `replication_address` `new` sets or changes from `current` (none: a
/// first map), each with that address. Clearing one needs no check: followers dial
/// `address` again.
pub(crate) fn changed(current: Option<&ClusterMap>, new: &ClusterMap) -> Vec<(String, String)> {
    new.nodes
        .iter()
        .filter(|n| !n.replication_address.is_empty())
        .filter(|n| {
            current
                .and_then(|c| c.nodes.iter().find(|o| o.id == n.id))
                .is_none_or(|o| o.replication_address != n.replication_address)
        })
        .map(|n| (n.id.clone(), n.replication_address.clone()))
        .collect()
}

/// Why node `id`, reporting `reported` (empty: no listener, or an older build), can't be
/// named at `wanted`; `None` when it can.
pub(crate) fn refusal(id: &str, wanted: &str, reported: Option<&str>) -> Option<String> {
    match reported {
        Some(r) if r == wanted => None,
        Some("") => Some(format!(
            "node {id:?} reports no replication listener: start it with \
             --cluster-replication-listen (a build from 1.4.0) before the map names \
             replication_address {wanted:?} for it"
        )),
        Some(r) => Some(format!(
            "node {id:?} reports its replication listener at {r:?}, not {wanted:?}: set \
             replication_address to what it reports (its --cluster-replication-address, or \
             --cluster-replication-listen without it)"
        )),
        None => Some(format!(
            "node {id:?} didn't answer, so the writer can't check that it listens for \
             replication at {wanted:?}: set replication_address once it answers"
        )),
    }
}

/// What a node whose own replication listener is `mine` (empty: none) says of the map's
/// entry for it, `named`, when the two differ.
pub(crate) fn mismatch(mine: &str, named: &str) -> Option<String> {
    match (mine, named) {
        (m, n) if m == n => None,
        ("", n) => Some(format!(
            "the map names replication_address {n:?} for this node, which has no replication \
             listener (no --cluster-replication-listen): its replica copies' followers fall \
             back to its address. Restart it with the flag, or clear replication_address"
        )),
        (m, "") => Some(format!(
            "this node listens for replication at {m:?}, but the map names no \
             replication_address for it: followers dial its address. Set replication_address \
             {m:?} for it with phdb cluster set-map"
        )),
        (m, n) => Some(format!(
            "the map names replication_address {n:?} for this node, but it listens for \
             replication at {m:?}: its replica copies' followers fall back to its address. Set \
             replication_address {m:?} for it with phdb cluster set-map"
        )),
    }
}

impl Node {
    /// This node's replication listener as peers reach it (`NodeStatus.replication_listen`):
    /// empty for none.
    pub(crate) fn replication_listen(&self) -> &str {
        &self.peers.replication_address
    }

    /// Warns when this node's replication listener and `m`'s entry for it differ (at start
    /// and at each install).
    pub(crate) fn warn_replication(&self, m: &ClusterMap) {
        let Some(me) = m.nodes.iter().find(|n| n.id == self.id) else {
            return;
        };
        if let Some(why) = mismatch(self.replication_listen(), &me.replication_address) {
            eprintln!("phdb serve: map version {}: {why}", m.map_version);
        }
    }

    /// The writer's check of a non-forced map: each node whose `replication_address` it sets
    /// or changes reports a replication listener at exactly that address.
    pub(super) async fn check_replication_addresses(
        self: &Arc<Self>,
        current: Option<&ClusterMap>,
        new: &ClusterMap,
    ) -> Result<(), ApiError> {
        for (id, wanted) in changed(current, new) {
            let reported = if id == self.id {
                Some(self.replication_listen().to_owned())
            } else {
                self.reported_replication(new, &id).await
            };
            if let Some(why) = refusal(&id, &wanted, reported.as_deref()) {
                return Err(ApiError::failed_precondition(format!("{why} (D335)")));
            }
        }
        Ok(())
    }

    /// Node `id`'s `NodeStatus.replication_listen`, asked at its address in `map` within
    /// the push timeout; `None` when it didn't answer.
    async fn reported_replication(self: &Arc<Self>, map: &ClusterMap, id: &str) -> Option<String> {
        let address = map.nodes.iter().find(|n| n.id == id)?.address.clone();
        let ask = async {
            let mut c = self.client(&address).await.ok()?;
            let req = self.request(StatusRequest::default()).ok()?;
            c.status(req)
                .await
                .ok()
                .map(|r| r.into_inner().replication_listen)
        };
        tokio::time::timeout(self.peers.push_timeout, ask)
            .await
            .ok()
            .flatten()
    }

    /// Where a replica copy of partition `id` follows from: the owner's id, its address,
    /// and its replication listener if the map names one.
    pub(crate) fn owner_dial(&self, id: &str) -> Result<(String, String, Option<String>), String> {
        let (owner, address) = self.owner_of(id)?;
        #[cfg(test)]
        if super::seams::seam(&super::seams::IGNORE_REPLICATION_ADDRESS, &self.dir) {
            return Ok((owner, address, None));
        }
        let replication = self.get_map().ok().and_then(|m| {
            m.nodes
                .iter()
                .find(|n| n.id == owner)
                .map(|n| n.replication_address.clone())
                .filter(|a| !a.is_empty())
        });
        Ok((owner, address, replication))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::cluster::proto::Node as MapNode;

    fn map(entries: &[(&str, &str)]) -> ClusterMap {
        ClusterMap {
            nodes: entries
                .iter()
                .map(|(id, r)| MapNode {
                    id: (*id).into(),
                    address: format!("127.0.0.1:{}", 7000 + u16::from(id.as_bytes()[0])),
                    replication_address: (*r).into(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn a_set_or_changed_replication_address_is_checked_and_a_cleared_one_is_not() {
        let old = map(&[("a", ""), ("b", "127.0.0.1:8001"), ("c", "127.0.0.1:8002")]);
        let new = map(&[("a", "127.0.0.1:8000"), ("b", "127.0.0.1:8001"), ("c", "")]);
        assert_eq!(
            changed(Some(&old), &new),
            vec![("a".to_owned(), "127.0.0.1:8000".to_owned())]
        );
        // A first map: every one it sets.
        assert_eq!(
            changed(None, &old),
            vec![
                ("b".to_owned(), "127.0.0.1:8001".to_owned()),
                ("c".to_owned(), "127.0.0.1:8002".to_owned())
            ]
        );
        // A change of address.
        let moved = map(&[("a", ""), ("b", "127.0.0.1:9001"), ("c", "127.0.0.1:8002")]);
        assert_eq!(
            changed(Some(&old), &moved),
            vec![("b".to_owned(), "127.0.0.1:9001".to_owned())]
        );
    }

    #[test]
    fn the_writer_takes_only_what_the_node_reports() {
        assert_eq!(refusal("a", "h:1", Some("h:1")), None);
        assert!(
            refusal("a", "h:1", Some(""))
                .unwrap()
                .contains("no replication listener")
        );
        assert!(
            refusal("a", "h:1", Some("h:2"))
                .unwrap()
                .contains("not \"h:1\"")
        );
        assert!(refusal("a", "h:1", None).unwrap().contains("didn't answer"));
    }

    #[test]
    fn a_node_warns_when_its_flag_and_its_map_entry_differ() {
        assert_eq!(mismatch("", ""), None);
        assert_eq!(mismatch("h:1", "h:1"), None);
        assert!(
            mismatch("", "h:1")
                .unwrap()
                .contains("no replication listener")
        );
        assert!(
            mismatch("h:1", "")
                .unwrap()
                .contains("names no replication_address")
        );
        assert!(
            mismatch("h:1", "h:2")
                .unwrap()
                .contains("listens for replication at \"h:1\"")
        );
    }
}
