//   Copyright 2026 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

use axum::{Extension, Json, extract::Query, response::Response};
use tari_indexer_client::types::{GetCommitteeRequest, GetCommitteeResponse, ValidatorSetCommittee};
use tari_ootle_common_types::{Epoch, ValidatorSetHash};

use crate::{
    rest_api::{
        context::HandlerContext,
        error::ErrorResponse,
        handlers::HandlerResult,
        proofs::{committee_for_shard, committee_proved_against},
    },
    storage_sqlite::SqliteIndexerStore,
    store::ReadOnlyStore,
};

#[utoipa::path(
    get,
    path = "/committees",
    description = "Get one shard group's committee in an epoch, with its proof against the epoch's validator set hash",
    params(
        ("epoch" = u64, Query, description = "The epoch of the committee"),
        ("shard" = u32, Query, description = "Any shard of the shard group whose committee to return"),
    ),
    responses(
        (status = 200, description = "The committee and its proof", body = GetCommitteeResponse),
        (status = BAD_REQUEST, description = "The epoch has not occurred yet, or the shard is in no shard group", body = ErrorResponse),
        (status = NOT_FOUND, description = "This indexer holds no validator set for the epoch", body = ErrorResponse),
        (status = INTERNAL_SERVER_ERROR, description = "Internal error", body = ErrorResponse),
    )
)]
pub async fn get_committee(
    Extension(context): Extension<HandlerContext>,
    Query(req): Query<GetCommitteeRequest>,
) -> HandlerResult<Response> {
    let current_epoch = context.epoch_manager().get_current_epoch();
    if req.epoch > current_epoch {
        return Err(ErrorResponse::bad_request(format!(
            "Epoch {} has not occurred yet (current epoch is {current_epoch})",
            req.epoch
        )));
    }
    let certified_hash = certified_validator_set_hash(context.read_only_store(), req.epoch).await?;
    let committee = match &certified_hash {
        Some(hash) => committee_proved_against(&context, req.epoch, hash, req.shard).await?,
        None => {
            committee_for_shard(
                context.epoch_manager(),
                context.num_preshards().await?,
                req.epoch,
                req.shard,
            )
            .await?
        },
    };
    let Some(committee) = committee else {
        return Err(ErrorResponse::not_found(format!(
            "This indexer holds no validator set for {}",
            req.epoch
        )));
    };
    let is_certified = is_certified(certified_hash, &committee);
    let body = Json(GetCommitteeResponse { committee });
    if is_certified {
        Ok(context.apply_settled_cache_control(body))
    } else {
        Ok(context.apply_cache_control(body, 30))
    }
}

/// Whether `committee` proves against the validator set hash a stored checkpoint certifies, which fixes it for good.
fn is_certified(certified_hash: Option<ValidatorSetHash>, committee: &ValidatorSetCommittee) -> bool {
    certified_hash == Some(committee.validator_set_hash)
}

/// The validator set hash of `epoch` that a stored checkpoint of the epoch before it names. Every shard group's
/// checkpoint names the same hash, so any stored checkpoint of `epoch - 1` certifies it regardless of which shard
/// group synced first.
async fn certified_validator_set_hash(
    store: &ReadOnlyStore<SqliteIndexerStore>,
    epoch: Epoch,
) -> Result<Option<ValidatorSetHash>, ErrorResponse> {
    let Some(prev_epoch) = epoch.as_u64().checked_sub(1).map(Epoch) else {
        return Ok(None);
    };
    let checkpoints = store
        .epoch_checkpoint_get_all(prev_epoch, None, 1)
        .await
        .map_err(ErrorResponse::anyhow)?;
    Ok(checkpoints
        .first()
        .filter(|checkpoint| checkpoint.epoch() == prev_epoch)
        .and_then(|checkpoint| checkpoint.next_epoch_validator_set_hash()))
}

#[cfg(test)]
mod tests {
    use tari_ootle_common_types::ShardGroup;

    use super::*;

    fn committee(hash: u8) -> ValidatorSetCommittee {
        ValidatorSetCommittee {
            epoch: Epoch(5),
            shard_group: ShardGroup::new(0u32, 255u32),
            validator_set_hash: ValidatorSetHash::from_array([hash; 32]),
            members: vec![],
            proof: vec![],
        }
    }

    #[test]
    fn only_a_committee_proving_against_the_certified_hash_is_certified() {
        let certified = Some(ValidatorSetHash::from_array([1; 32]));
        assert!(is_certified(certified, &committee(1)));
        assert!(!is_certified(certified, &committee(2)));
        assert!(!is_certified(None, &committee(1)));
    }

    #[tokio::test]
    async fn certified_hash_is_found_from_any_shard_groups_previous_epoch_checkpoint() {
        use tari_ootle_common_types::{ExtraData, ExtraFieldKey};
        use tari_ootle_storage::consensus_models::{BlockHeaderMetadata, EpochCheckpoint};

        use crate::{
            storage_sqlite::{epoch_checkpoint, temp_store},
            store::{IndexerStore, IndexerStoreWriteTransaction},
        };

        let (_dir, store) = temp_store().await;
        let low = ShardGroup::new(1u32, 128u32);
        let high = ShardGroup::new(129u32, 256u32);
        let expected_hash = ValidatorSetHash::from_array([0x42; 32]);

        // High shard group has synced epoch 4's checkpoint (certifying epoch 5's validator set hash), while low shard
        // group only holds a later checkpoint at epoch 5 (e.g. after a snapshot jump) or none at epoch 4.
        let base_cp4_high = epoch_checkpoint(4, high);
        let mut extra = ExtraData::new();
        extra.insert_validator_set_hash(ExtraFieldKey::NextEpochValidatorSetHash, &expected_hash);
        let cp4_high = EpochCheckpoint::new(
            base_cp4_high.proof().clone(),
            base_cp4_high.shard_tree_summary().clone(),
            BlockHeaderMetadata {
                extra_data: extra,
                ..base_cp4_high.header_metadata().clone()
            },
        );
        let cp5_low = epoch_checkpoint(5, low);

        store
            .with_write_tx(move |tx| {
                tx.insert_or_ignore_epoch_checkpoint(&cp4_high)?;
                tx.insert_or_ignore_epoch_checkpoint(&cp5_low)?;
                Ok::<_, tari_ootle_storage::StorageError>(())
            })
            .await
            .unwrap();

        let read_only = ReadOnlyStore::new(store);
        // Querying epoch 5 must find the hash certified by `cp4_high` even though `low` only holds `cp5_low`, and
        // epoch 0 has no predecessor checkpoint.
        assert_eq!(
            certified_validator_set_hash(&read_only, Epoch(5)).await.unwrap(),
            Some(expected_hash)
        );
        assert_eq!(certified_validator_set_hash(&read_only, Epoch(0)).await.unwrap(), None);
    }
}
