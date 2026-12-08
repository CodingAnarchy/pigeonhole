//! D335 PR 4b-2 (ICR 0149's amendment): a covered failover's transfer of a prepared share to
//! the copy it promotes, when that copy never got the share and another counted copy holds
//! it. The share travels in the holder's survey answer (`LocalPartition.held_prepare_shares`)
//! and the promote's stamp (`StampRequest.transfer_prepares`), each a [`HeldPrepare`] whose
//! checksum the stamp checks before it writes the share durably and promotes.

use super::proto::HeldPrepare;

/// `HeldPrepare.checksum`: xxh3-64 over the xid's length (u32 LE) and bytes, the reserved
/// seqno (u64 LE), then each share's length (u32 LE) and bytes.
pub(crate) fn checksum(xid: &[u8], seqno: u64, shares: &[Vec<u8>]) -> u64 {
    let mut bytes =
        Vec::with_capacity(12 + xid.len() + shares.iter().map(|s| 4 + s.len()).sum::<usize>());
    bytes.extend_from_slice(&(xid.len() as u32).to_le_bytes());
    bytes.extend_from_slice(xid);
    bytes.extend_from_slice(&seqno.to_le_bytes());
    for s in shares {
        bytes.extend_from_slice(&(s.len() as u32).to_le_bytes());
        bytes.extend_from_slice(s);
    }
    twox_hash::XxHash3_64::oneshot(&bytes)
}

/// A held prepare as a survey answers it.
pub(crate) fn held(xid: &[u8], seqno: u64, shares: Vec<Vec<u8>>) -> HeldPrepare {
    HeldPrepare {
        xid: String::from_utf8_lossy(xid).into_owned(),
        checksum: checksum(xid, seqno, &shares),
        shares: shares.into_iter().map(Into::into).collect(),
        seqno,
    }
}

/// A transferred prepare's parts, once its checksum matches and it has a share: what
/// `Pigeonhole::hold_transferred_prepares` takes. Each share's own xid is checked there.
pub(crate) fn verified(
    h: &HeldPrepare,
) -> Result<pigeonhole::replication::TransferredPrepare, String> {
    let xid = h.xid.as_bytes().to_vec();
    let shares: Vec<Vec<u8>> = h.shares.iter().map(|s| s.to_vec()).collect();
    if shares.is_empty() {
        return Err(format!(
            "the transferred share {:?} has no participant",
            h.xid
        ));
    }
    if checksum(&xid, h.seqno, &shares) != h.checksum {
        return Err(format!(
            "the transferred share {:?}'s checksum doesn't match its bytes",
            h.xid
        ));
    }
    Ok((xid, h.seqno, shares))
}

/// The bytes a survey answer's shares count for, against the cap.
pub(crate) fn bytes(shares: &[Vec<u8>]) -> u64 {
    shares.iter().map(|s| s.len() as u64).sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_held_prepare_verifies_and_any_changed_byte_fails_its_checksum() {
        let h = held(b"x1", 30, vec![b"share-a".to_vec(), b"share-b".to_vec()]);
        assert_eq!(
            verified(&h).unwrap(),
            (
                b"x1".to_vec(),
                30,
                vec![b"share-a".to_vec(), b"share-b".to_vec()]
            )
        );
        let mut seqno = h.clone();
        seqno.seqno = 31;
        assert!(verified(&seqno).is_err());
        let mut xid = h.clone();
        xid.xid = "x2".into();
        assert!(verified(&xid).is_err());
        let mut share = h.clone();
        share.shares[1] = b"share-c".to_vec().into();
        assert!(verified(&share).is_err());
        let mut none = h;
        none.shares.clear();
        assert!(verified(&none).is_err());
    }
}
