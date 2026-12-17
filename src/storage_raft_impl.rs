//! OpenRaft storage trait implementation for SurrealStorage.
//!
//! This module is intentionally isolated from `storage.rs` so core storage logic
//! remains readable while trait glue evolves.

use crate::state::VotingState;
use crate::storage::SurrealStorage;
use crate::types::{RaftTypeConfig, Snapshot, SnapshotData};
use openraft::OptionalSend;
use openraft::storage::{
    IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine,
};
use openraft::type_config::alias::{
    SnapshotMetaOf as SnapshotMeta, StoredMembershipOf as StoredMembership, VoteOf as Vote,
};
use std::fmt::Debug;
use std::io;
use std::ops::{Bound, RangeBounds};
use surrealkv::Durability;
use tokio_stream::StreamExt;

fn range_start<RB: RangeBounds<u64>>(range: &RB) -> u64 {
    match range.start_bound() {
        Bound::Included(v) => *v,
        Bound::Excluded(v) => v.saturating_add(1),
        Bound::Unbounded => 0,
    }
}

fn range_end_inclusive<RB: RangeBounds<u64>>(range: &RB) -> u64 {
    match range.end_bound() {
        Bound::Included(v) => *v,
        Bound::Excluded(v) => v.saturating_sub(1),
        Bound::Unbounded => u64::MAX,
    }
}

impl RaftLogReader<RaftTypeConfig> for SurrealStorage {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<<RaftTypeConfig as openraft::RaftTypeConfig>::Entry>, io::Error> {
        let start = range_start(&range);
        let end = range_end_inclusive(&range);
        if end < start {
            return Ok(Vec::new());
        }

        let logs = self.raft_entries.read().await;
        Ok(logs
            .range(start..=end)
            .map(|(_, ent)| ent.clone())
            .collect::<Vec<_>>())
    }

    async fn read_vote(
        &mut self,
    ) -> Result<Option<openraft::type_config::alias::VoteOf<RaftTypeConfig>>, io::Error> {
        let txn = self.tree().begin().map_err(io::Error::other)?;
        if let Some(bytes) = txn.get(b"raft_vote_v2").map_err(io::Error::other)? {
            let vote: Vote<RaftTypeConfig> =
                postcard::from_bytes(&bytes).map_err(io::Error::other)?;
            return Ok(Some(vote));
        }

        let v = self.metadata().get_voting_state().await;
        Ok(v.voted_for
            .map(|id| Vote::<RaftTypeConfig>::new(v.current_term, id)))
    }
}

impl RaftSnapshotBuilder<RaftTypeConfig> for SurrealStorage {
    type SnapshotData = SnapshotData;

    async fn build_snapshot(&mut self) -> Result<Snapshot<RaftTypeConfig>, io::Error> {
        self.build_raft_snapshot().await.map_err(io::Error::other)
    }
}

impl RaftStateMachine<RaftTypeConfig> for SurrealStorage {
    type SnapshotData = SnapshotData;
    type SnapshotBuilder = SurrealStorage;

    async fn applied_state(
        &mut self,
    ) -> Result<
        (
            Option<openraft::type_config::alias::LogIdOf<RaftTypeConfig>>,
            StoredMembership<RaftTypeConfig>,
        ),
        io::Error,
    > {
        let last = *self.last_applied_log_id.read().await;

        let membership = self.last_membership.read().await.clone();
        Ok((last, membership))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: tokio_stream::Stream<
                Item = Result<openraft::storage::EntryResponder<RaftTypeConfig>, io::Error>,
            > + Unpin
            + OptionalSend,
    {
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            let response = self
                .apply_raft_entry(&entry)
                .await
                .map_err(io::Error::other)?;

            if let Some(r) = responder {
                r.send(response);
            }
        }

        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<RaftTypeConfig>,
        snapshot: SnapshotData,
    ) -> Result<(), io::Error> {
        let incoming = Snapshot::<RaftTypeConfig> {
            meta: meta.clone(),
            snapshot,
        };

        self.install_raft_snapshot(incoming)
            .await
            .map_err(io::Error::other)
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<RaftTypeConfig>>, io::Error> {
        Ok(self.current_snapshot.read().await.clone())
    }
}

impl RaftLogStorage<RaftTypeConfig> for SurrealStorage {
    type LogReader = SurrealStorage;

    async fn get_log_state(&mut self) -> Result<LogState<RaftTypeConfig>, io::Error> {
        let last_purged = *self.last_purged_log_id.read().await;
        let last_log = self
            .raft_entries
            .read()
            .await
            .last_key_value()
            .map(|(_, e)| e.log_id)
            .or(last_purged);

        Ok(LogState {
            last_purged_log_id: last_purged,
            last_log_id: last_log,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(
        &mut self,
        vote: &openraft::type_config::alias::VoteOf<RaftTypeConfig>,
    ) -> Result<(), io::Error> {
        let voting = VotingState {
            current_term: vote.leader_id.term,
            voted_for: Some(vote.leader_id.voted_for),
        };
        let data = postcard::to_stdvec(vote).map_err(io::Error::other)?;
        let mut txn = self.tree().begin().map_err(io::Error::other)?;
        txn.set_durability(Durability::Immediate);
        txn.set(
            b"raft_vote",
            &postcard::to_stdvec(&voting).map_err(io::Error::other)?,
        )
        .map_err(io::Error::other)?;
        txn.set(b"raft_vote_v2", &data).map_err(io::Error::other)?;
        txn.commit().await.map_err(io::Error::other)?;
        self.metadata().set_voting_cache(voting).await;
        Ok(())
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<RaftTypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = <RaftTypeConfig as openraft::RaftTypeConfig>::Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let mut logs = self.raft_entries.write().await;

        let entries: Vec<_> = entries.into_iter().collect();
        let mut txn = self.tree().begin().map_err(io::Error::other)?;
        txn.set_durability(Durability::Immediate);
        for entry in &entries {
            txn.set(
                format!("raft_entry_v3:{:020}", entry.log_id.index).as_bytes(),
                &postcard::to_stdvec(entry).map_err(io::Error::other)?,
            )
            .map_err(io::Error::other)?;
        }
        txn.commit().await.map_err(io::Error::other)?;
        for entry in entries {
            logs.insert(entry.log_id.index, entry);
        }

        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<openraft::type_config::alias::LogIdOf<RaftTypeConfig>>,
    ) -> Result<(), io::Error> {
        let mut logs = self.raft_entries.write().await;
        let mut txn = self.tree().begin().map_err(io::Error::other)?;
        txn.set_durability(Durability::Immediate);
        for index in logs
            .keys()
            .filter(|index| last_log_id.is_none_or(|last| **index > last.index))
        {
            txn.delete(format!("raft_entry_v3:{index:020}").as_bytes())
                .map_err(io::Error::other)?;
        }
        txn.commit().await.map_err(io::Error::other)?;
        match last_log_id {
            Some(last) => logs.retain(|idx, _| *idx <= last.index),
            None => logs.clear(),
        }
        Ok(())
    }

    async fn purge(
        &mut self,
        log_id: openraft::type_config::alias::LogIdOf<RaftTypeConfig>,
    ) -> Result<(), io::Error> {
        let mut logs = self.raft_entries.write().await;
        let mut txn = self.tree().begin().map_err(io::Error::other)?;
        txn.set_durability(Durability::Immediate);
        for index in logs.keys().filter(|index| **index <= log_id.index) {
            txn.delete(format!("raft_entry_v3:{index:020}").as_bytes())
                .map_err(io::Error::other)?;
        }
        txn.set(
            b"raft_purged_v3",
            &postcard::to_stdvec(&log_id).map_err(io::Error::other)?,
        )
        .map_err(io::Error::other)?;
        txn.commit().await.map_err(io::Error::other)?;
        logs.retain(|idx, _| *idx > log_id.index);
        *self.last_purged_log_id.write().await = Some(log_id);
        Ok(())
    }
}

impl openraft_legacy::network_v1::SnapshotReceiverFactory<RaftTypeConfig> for SurrealStorage {
    type SnapshotReceiver = SnapshotData;

    async fn begin_receiving_snapshot(&mut self) -> Result<Self::SnapshotReceiver, io::Error> {
        Ok(std::io::Cursor::new(Vec::new()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::KVRequest;
    use std::sync::Arc;

    #[tokio::test]
    async fn uncommitted_logs_and_truncation_survive_restart_without_applying() -> anyhow::Result<()>
    {
        let directory = tempfile::tempdir()?;
        let tree = Arc::new(
            surrealkv::TreeBuilder::new()
                .with_path(directory.path().join("kv"))
                .build()?,
        );
        let mut storage = SurrealStorage::new(tree.clone()).await?;
        let entries = (0..3)
            .map(|index| openraft::Entry {
                log_id: openraft::LogId::new_term_index(1, index),
                payload: openraft::EntryPayload::Normal(KVRequest::Set {
                    key: format!("uncommitted-{index}"),
                    value: vec![255],
                }),
            })
            .collect::<Vec<_>>();
        storage.append(entries.clone(), IOFlushed::noop()).await?;
        assert_eq!(
            storage
                .metadata()
                .get_applied_state()
                .await
                .last_applied_index,
            0
        );
        assert_eq!(storage.read("uncommitted-2").await?, None);
        let vote = Vote::<RaftTypeConfig>::new(2, 7);
        storage.save_vote(&vote).await?;
        storage.truncate_after(Some(entries[1].log_id)).await?;
        tree.close().await?;
        drop(storage);
        drop(tree);

        let tree = Arc::new(
            surrealkv::TreeBuilder::new()
                .with_path(directory.path().join("kv"))
                .build()?,
        );
        let mut storage = SurrealStorage::new(tree.clone()).await?;
        assert_eq!(
            RaftLogReader::try_get_log_entries(&mut storage, 0..3).await?,
            entries[..2]
        );
        assert_eq!(storage.read_vote().await?, Some(vote));
        assert_eq!(storage.applied_state().await?.0, None);
        assert_eq!(storage.read("uncommitted-1").await?, None);
        storage.truncate_after(None).await?;
        tree.close().await?;
        drop(storage);
        drop(tree);

        let tree = Arc::new(
            surrealkv::TreeBuilder::new()
                .with_path(directory.path().join("kv"))
                .build()?,
        );
        let mut storage = SurrealStorage::new(tree.clone()).await?;
        assert!(
            RaftLogReader::try_get_log_entries(&mut storage, 0..3)
                .await?
                .is_empty()
        );
        tree.close().await?;
        Ok(())
    }
}
