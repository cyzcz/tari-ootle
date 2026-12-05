//   Copyright 2026 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

use ootle_network::Network;
use tari_engine_types::{
    SubstateVersion,
    ValidatorFeeWithdrawal,
    commit_result::{ExecuteResult, ExecutionFailureCode, FinalizeResult, RejectReason, TransactionResult},
    confidential::ClaimedOutputTombstone,
    encoded::Encoded,
    events::Event,
    fees::FeeReceipt,
    non_fungible::NonFungibleContainer,
    resource::Resource,
    substate::{Substate, SubstateDiff, SubstateId, SubstateValue, hash_substate},
    transaction_receipt::{DiffSummary, FinalizeOutcome, TransactionReceipt},
};
use tari_indexer_client::types::{GetSubstateResponse, ProvenTransactionReceipt, SubstateProof, SubstateState};
use tari_ootle_common_types::Epoch;
use tari_ootle_light_client::{
    LightClientError,
    TrustedValidatorSet,
    VerifiedCommittee,
    check_diff_matches_receipt,
    check_result_matches_receipt,
    down_proof_up_anchor,
    test_fixtures::*,
    verify_down_proof,
};
use tari_ootle_transaction::TransactionId;
use tari_state_tree::SPARSE_MERKLE_PLACEHOLDER_HASH;
use tari_template_lib_types::{
    ClaimedOutputTombstoneAddress,
    Hash32,
    Metadata,
    NonFungibleAddress,
    NonFungibleId,
    ResourceAddress,
    ResourceType,
    SubstateOwnerRule,
    ValidatorFeePoolAddress,
};

const EPOCH: Epoch = Epoch(2);

fn trusted_set() -> (ValidatorSetFixture, TrustedValidatorSet) {
    let set = ValidatorSetFixture::new(EPOCH.as_u64());
    let trusted =
        TrustedValidatorSet::anchor_pinned(NETWORK, walk_shard(), EPOCH, &set.hash(), &set.committee(low())).unwrap();
    (set, trusted)
}

fn tombstone(seed: u8) -> (SubstateId, SubstateValue) {
    (
        SubstateId::ClaimedOutputTombstone(ClaimedOutputTombstoneAddress::from_bytes(&[seed; 32]).unwrap()),
        SubstateValue::ClaimedOutputTombstone(ClaimedOutputTombstone { value: u64::from(seed) }),
    )
}

fn receipt(diff_summary: DiffSummary) -> TransactionReceipt {
    TransactionReceipt {
        outcome: FinalizeOutcome::Commit,
        diff_summary,
        fee_withdrawals: Box::new([]),
        events: Box::new([]),
        fee_receipt: FeeReceipt::default(),
        epoch: EPOCH,
        intent_commitment: Hash32::from_array([3; 32]),
    }
}

fn encoded(value: &SubstateValue) -> Encoded<SubstateValue> {
    Encoded::encode(value).unwrap()
}

fn committee_for(trusted: &TrustedValidatorSet, set: &ValidatorSetFixture, proof: &SubstateProof) -> VerifiedCommittee {
    trusted
        .verify_committee(&set.committee(proof.anchor.shard_group))
        .unwrap()
}

#[test]
fn it_verifies_a_substate_against_its_shard_groups_committee() {
    let (set, trusted) = trusted_set();
    let (id, value) = tombstone(1);
    let proof = substate_proof(&set, &id, SubstateVersion::ZERO, &value);
    let committee = committee_for(&trusted, &set, &proof);

    let (tip, verified) = committee
        .verify_substate(&id, SubstateVersion::ZERO, &encoded(&value), &proof)
        .unwrap();
    assert_eq!(tip.epoch, EPOCH);
    assert_eq!(tip.height.as_u64(), 5);
    assert_eq!(tari_bor::encode(&verified).unwrap(), tari_bor::encode(&value).unwrap());
}

#[test]
fn a_substate_with_another_value_is_rejected() {
    let (set, trusted) = trusted_set();
    let (id, value) = tombstone(1);
    let proof = substate_proof(&set, &id, SubstateVersion::ZERO, &value);
    let committee = committee_for(&trusted, &set, &proof);

    let (_, other_value) = tombstone(2);
    let err = committee
        .verify_substate(&id, SubstateVersion::ZERO, &encoded(&other_value), &proof)
        .unwrap_err();
    assert!(matches!(err, LightClientError::InvalidSubstateProof(_)), "{err}");
}

#[test]
fn a_value_that_does_not_decode_is_rejected() {
    let (set, trusted) = trusted_set();
    let (id, value) = tombstone(1);
    let proof = substate_proof(&set, &id, SubstateVersion::ZERO, &value);
    let committee = committee_for(&trusted, &set, &proof);

    let mut trailing = encoded(&value).into_bytes();
    trailing.push(0);
    for bytes in [vec![0xff], trailing] {
        let err = committee
            .verify_substate(&id, SubstateVersion::ZERO, &Encoded::from_bytes(bytes), &proof)
            .unwrap_err();
        assert!(matches!(err, LightClientError::Decode { .. }), "{err}");
    }
}

#[test]
fn a_substate_proof_checked_against_another_shard_groups_committee_is_rejected() {
    let (set, trusted) = trusted_set();
    let (id, value) = tombstone(1);
    let proof = substate_proof(&set, &id, SubstateVersion::ZERO, &value);
    let other_group = if proof.anchor.shard_group == low() {
        high()
    } else {
        low()
    };
    let committee = trusted.verify_committee(&set.committee(other_group)).unwrap();

    let err = committee
        .verify_substate(&id, SubstateVersion::ZERO, &encoded(&value), &proof)
        .unwrap_err();
    assert!(
        matches!(err, LightClientError::CommitProofShardGroupMismatch { .. }),
        "{err}"
    );
}

#[test]
fn a_commit_proof_of_another_network_is_rejected() {
    let (set, trusted) = trusted_set();
    let committee = trusted.walk_committee();
    let commit_proof = block_commit_proof(
        Network::Esmeralda,
        EPOCH,
        low(),
        5,
        SPARSE_MERKLE_PLACEHOLDER_HASH,
        &set.low,
    );

    let err = committee.verify_commit_proof(&commit_proof).unwrap_err();
    assert!(matches!(err, LightClientError::WrongNetwork { .. }), "{err}");
}

#[test]
fn a_commit_proof_of_another_epoch_is_rejected() {
    let (set, trusted) = trusted_set();
    let commit_proof = block_commit_proof(NETWORK, Epoch(3), low(), 5, SPARSE_MERKLE_PLACEHOLDER_HASH, &set.low);

    let err = trusted.walk_committee().verify_commit_proof(&commit_proof).unwrap_err();
    assert!(
        matches!(err, LightClientError::CommitProofEpochMismatch { .. }),
        "{err}"
    );
}

#[test]
fn a_commit_proof_signed_by_others_is_rejected() {
    let (_, trusted) = trusted_set();
    let impostors = Signers::new(0xee, 4);
    let commit_proof = block_commit_proof(NETWORK, EPOCH, low(), 5, SPARSE_MERKLE_PLACEHOLDER_HASH, &impostors);

    let err = trusted.walk_committee().verify_commit_proof(&commit_proof).unwrap_err();
    assert!(matches!(err, LightClientError::InvalidCommitProof(_)), "{err}");
}

#[test]
fn it_verifies_a_committed_receipt() {
    let (set, trusted) = trusted_set();
    let transaction_id = TransactionId::new([9; 32]);
    let receipt = receipt(DiffSummary::default());
    let receipt_id = SubstateId::TransactionReceipt(transaction_id.into_receipt_address());
    let proof = substate_proof(
        &set,
        &receipt_id,
        SubstateVersion::ZERO,
        &SubstateValue::from(receipt.clone()),
    );
    let committee = committee_for(&trusted, &set, &proof);

    let mut proven = ProvenTransactionReceipt {
        version: SubstateVersion::ZERO,
        value: encoded(&SubstateValue::from(receipt.clone())),
        proof: Some(proof),
    };
    let (_, verified) = committee.verify_receipt(transaction_id, &proven).unwrap();
    assert_eq!(
        tari_bor::encode(&verified).unwrap(),
        tari_bor::encode(&receipt).unwrap()
    );

    let err = committee
        .verify_receipt(TransactionId::new([8; 32]), &proven)
        .unwrap_err();
    assert!(
        matches!(err, LightClientError::InvalidSubstateProof(_)),
        "the receipt is another transaction's: {err}"
    );

    let mut not_a_receipt = proven.clone();
    not_a_receipt.value = encoded(&tombstone(1).1);
    let err = committee.verify_receipt(transaction_id, &not_a_receipt).unwrap_err();
    assert!(matches!(err, LightClientError::InvalidSubstateProof(_)), "{err}");

    proven.proof = None;
    let err = committee.verify_receipt(transaction_id, &proven).unwrap_err();
    assert!(matches!(err, LightClientError::MissingReceiptProof { .. }), "{err}");
}

fn diff_of(ups: &[(SubstateId, SubstateValue)], downs: &[(SubstateId, u64)]) -> SubstateDiff {
    let mut diff = SubstateDiff::new();
    for (id, value) in ups {
        let version = downs
            .iter()
            .find(|(down_id, _)| down_id == id)
            .map_or(SubstateVersion::ZERO, |(_, v)| SubstateVersion::new(v + 1));
        diff.up(id.clone(), Substate::new(version, value.clone()));
    }
    for (id, version) in downs {
        diff.down(id.clone(), SubstateVersion::new(*version));
    }
    diff
}

fn with_receipt(mut diff: SubstateDiff, transaction_id: TransactionId, receipt: &TransactionReceipt) -> SubstateDiff {
    diff.up(
        SubstateId::TransactionReceipt(transaction_id.into_receipt_address()),
        Substate::new(SubstateVersion::ZERO, receipt.clone()),
    );
    diff
}

#[test]
fn a_diff_matches_the_receipt_built_from_it() {
    let transaction_id = TransactionId::new([9; 32]);
    let mut diff = diff_of(&[tombstone(1), tombstone(2)], &[
        (tombstone(3).0, 4),
        (tombstone(1).0, 0),
    ]);
    let withdrawal = ValidatorFeeWithdrawal {
        address: ValidatorFeePoolAddress::from_array([7; 32]),
        amount: 250,
    };
    diff.set_once_fee_withdrawals(vec![withdrawal.clone()]);
    let mut receipt = receipt(DiffSummary::from_diff(NETWORK, &diff, EPOCH));
    receipt.fee_withdrawals = Box::new([withdrawal]);

    // The diff the engine returns also ups the receipt itself.
    let full_diff = with_receipt(diff, transaction_id, &receipt);
    check_diff_matches_receipt(NETWORK, transaction_id, &receipt, &full_diff).unwrap();
}

#[test]
#[expect(clippy::too_many_lines)]
fn a_diff_that_differs_from_the_receipt_is_rejected() {
    let transaction_id = TransactionId::new([9; 32]);
    let receipt_id = SubstateId::TransactionReceipt(transaction_id.into_receipt_address());
    let raw_diff = diff_of(&[tombstone(1), tombstone(2)], &[
        (tombstone(3).0, 4),
        (tombstone(1).0, 0),
    ]);
    let verified_receipt = receipt(DiffSummary::from_diff(NETWORK, &raw_diff, EPOCH));
    let base_diff = with_receipt(raw_diff.clone(), transaction_id, &verified_receipt);

    let mut forged_v0_down = base_diff.clone();
    forged_v0_down.down(tombstone(2).0, SubstateVersion::ZERO);

    let mut missing_implied_down = SubstateDiff::new();
    missing_implied_down.up(tombstone(1).0, Substate::new(SubstateVersion::new(1), tombstone(1).1));
    missing_implied_down.up(tombstone(2).0, Substate::new(SubstateVersion::ZERO, tombstone(2).1));
    missing_implied_down.down(tombstone(3).0, SubstateVersion::new(4));
    let missing_implied_down = with_receipt(missing_implied_down, transaction_id, &verified_receipt);

    let mut wrong_implied_down = missing_implied_down.clone();
    wrong_implied_down.down(tombstone(1).0, SubstateVersion::new(2));

    let mut forged_receipt_down = base_diff.clone();
    forged_receipt_down.down(receipt_id.clone(), SubstateVersion::ZERO);

    let mut tampered_receipt_up = raw_diff.clone();
    tampered_receipt_up.up(
        receipt_id.clone(),
        Substate::new(SubstateVersion::ZERO, receipt(DiffSummary::default())),
    );

    let mut non_zero_receipt_up = raw_diff.clone();
    non_zero_receipt_up.up(
        receipt_id,
        Substate::new(SubstateVersion::new(1), verified_receipt.clone()),
    );

    let mut duplicate_up = base_diff.clone();
    duplicate_up.up(tombstone(2).0, Substate::new(SubstateVersion::ZERO, tombstone(2).1));

    let mut duplicate_down = base_diff.clone();
    duplicate_down.down(tombstone(3).0, SubstateVersion::new(4));

    let mut mismatched_withdrawals = base_diff.clone();
    mismatched_withdrawals.set_once_fee_withdrawals(vec![ValidatorFeeWithdrawal {
        address: ValidatorFeePoolAddress::from_array([7; 32]),
        amount: 100,
    }]);

    let cases = [
        (
            "an extra up",
            with_receipt(
                diff_of(&[tombstone(1), tombstone(2), tombstone(4)], &[
                    (tombstone(3).0, 4),
                    (tombstone(1).0, 0),
                ]),
                transaction_id,
                &verified_receipt,
            ),
        ),
        (
            "a missing up",
            with_receipt(
                diff_of(&[tombstone(1)], &[(tombstone(3).0, 4), (tombstone(1).0, 0)]),
                transaction_id,
                &verified_receipt,
            ),
        ),
        (
            "another value",
            with_receipt(
                diff_of(&[(tombstone(1).0, tombstone(2).1), tombstone(2)], &[
                    (tombstone(3).0, 4),
                    (tombstone(1).0, 0),
                ]),
                transaction_id,
                &verified_receipt,
            ),
        ),
        (
            "a missing down",
            with_receipt(
                diff_of(&[tombstone(1), tombstone(2)], &[(tombstone(1).0, 0)]),
                transaction_id,
                &verified_receipt,
            ),
        ),
        (
            "another down version",
            with_receipt(
                diff_of(&[tombstone(1), tombstone(2)], &[
                    (tombstone(3).0, 5),
                    (tombstone(1).0, 0),
                ]),
                transaction_id,
                &verified_receipt,
            ),
        ),
        ("a missing receipt substate in ups", raw_diff),
        ("a forged down of a newly created substate", forged_v0_down),
        ("a missing implied down for an updated substate", missing_implied_down),
        (
            "a wrong implied down version for an updated substate",
            wrong_implied_down,
        ),
        ("a forged down of the receipt substate", forged_receipt_down),
        ("a tampered receipt substate in ups", tampered_receipt_up),
        ("a non-zero receipt substate version in ups", non_zero_receipt_up),
        ("a duplicate up", duplicate_up),
        ("a duplicate down", duplicate_down),
        ("mismatched validator fee withdrawals", mismatched_withdrawals),
    ];
    for (case, diff) in cases {
        let err = check_diff_matches_receipt(NETWORK, transaction_id, &verified_receipt, &diff).unwrap_err();
        assert!(
            matches!(err, LightClientError::DiffDoesNotMatchReceipt { .. }),
            "{case}: {err}"
        );
    }
}

/// A transaction's diff, the receipt it committed with `outcome` and its result, with an event and fees in both.
fn committed(
    transaction_id: TransactionId,
    outcome: FinalizeOutcome,
) -> (SubstateDiff, TransactionReceipt, FinalizeResult) {
    let raw_diff = diff_of(&[tombstone(1)], &[(tombstone(3).0, 4)]);
    let mut receipt = receipt(DiffSummary::from_diff(NETWORK, &raw_diff, EPOCH));
    receipt.outcome = outcome;
    receipt.events = Box::new([event("std.vault.deposit")]);
    receipt.fee_receipt = FeeReceipt::builder()
        .with_total_fee_payment(800)
        .with_total_fees_paid(500)
        .build();
    let diff = with_receipt(raw_diff, transaction_id, &receipt);
    let result = FinalizeResult::new(
        Hash32::from_array(transaction_id.into_array()),
        vec![],
        receipt.events.to_vec(),
        TransactionResult::Accept(diff.clone()),
        receipt.fee_receipt.clone(),
    );
    (diff, receipt, result)
}

fn event(topic: &str) -> Event {
    Event::new(
        None,
        Hash32::from_array([3; 32]),
        topic.to_string(),
        Metadata::default(),
    )
}

fn rejection() -> RejectReason {
    RejectReason::ExecutionFailure {
        code: ExecutionFailureCode::TemplateError,
        message: "failed".to_string(),
    }
}

#[test]
fn a_result_matches_the_receipt_committed_with_it() {
    let transaction_id = TransactionId::new([9; 32]);
    let (_, receipt, result) = committed(transaction_id, FinalizeOutcome::Commit);
    check_result_matches_receipt(NETWORK, transaction_id, &receipt, &result).unwrap();

    let (diff, receipt, mut result) = committed(transaction_id, FinalizeOutcome::FeeIntentCommit);
    result.result = TransactionResult::AcceptFeeRejectRest(diff, rejection());
    check_result_matches_receipt(NETWORK, transaction_id, &receipt, &result).unwrap();
}

#[test]
fn a_result_that_differs_from_the_receipt_is_rejected() {
    let transaction_id = TransactionId::new([9; 32]);
    let (diff, receipt, result) = committed(transaction_id, FinalizeOutcome::Commit);

    type Change = fn(&mut FinalizeResult, &SubstateDiff);
    let cases: [(&str, Change); 6] = [
        ("another transaction's", |result, _| {
            result.transaction_hash = Hash32::from_array([8; 32])
        }),
        ("a rejection", |result, _| {
            result.result = TransactionResult::Reject(rejection())
        }),
        ("only the fee intent committing", |result, diff| {
            result.result = TransactionResult::AcceptFeeRejectRest(diff.clone(), rejection())
        }),
        ("other events", |result, _| {
            result.events = vec![event("std.vault.withdraw")]
        }),
        ("other fees", |result, _| {
            result.fee_receipt = FeeReceipt::builder().with_total_fees_paid(1).build()
        }),
        ("another diff", |result, _| {
            result.result = TransactionResult::Accept(diff_of(&[tombstone(2)], &[(tombstone(3).0, 4)]))
        }),
    ];
    for (case, change) in cases {
        let mut changed = result.clone();
        change(&mut changed, &diff);
        let err = check_result_matches_receipt(NETWORK, transaction_id, &receipt, &changed).unwrap_err();
        assert!(
            matches!(
                err,
                LightClientError::ResultDoesNotMatchReceipt { .. } | LightClientError::DiffDoesNotMatchReceipt { .. }
            ),
            "{case}: {err}"
        );
    }
}

/// A down proof of `id`, up at height 5 of its shard group's chain in `up_set`'s epoch and absent at height 9 in
/// `down_set`'s, each signed by its set's committee.
fn down_proof(up_set: &ValidatorSetFixture, down_set: &ValidatorSetFixture, id: &SubstateId) -> (Vec<u8>, Vec<u8>) {
    let proof = substate_down_proof(up_set, down_set, id, SubstateVersion::ZERO);
    (proof.down_proof.unwrap(), proof.commit_proof)
}

#[test]
fn it_verifies_a_down_proof_with_the_committees_of_both_anchors() {
    let (set, trusted) = trusted_set();
    let (id, _) = tombstone(1);
    let (proof, down_commit_proof) = down_proof(&set, &set, &id);

    let (up_epoch, up_shard_group) = down_proof_up_anchor(&proof).unwrap();
    assert_eq!(up_epoch, EPOCH);
    let committee = trusted.verify_committee(&set.committee(up_shard_group)).unwrap();
    verify_down_proof(
        &id,
        SubstateVersion::ZERO,
        &proof,
        &committee,
        &committee,
        &down_commit_proof,
    )
    .unwrap();

    let impostors =
        ValidatorSetFixture::with_signers(NETWORK, EPOCH.as_u64(), Signers::new(0xe0, 4), Signers::new(0xe1, 4));
    let impostor_trust = TrustedValidatorSet::anchor_pinned(
        NETWORK,
        walk_shard(),
        EPOCH,
        &impostors.hash(),
        &impostors.committee(low()),
    )
    .unwrap();
    let other_committee = impostor_trust
        .verify_committee(&impostors.committee(up_shard_group))
        .unwrap();
    let err = verify_down_proof(
        &id,
        SubstateVersion::ZERO,
        &proof,
        &committee,
        &other_committee,
        &down_commit_proof,
    )
    .unwrap_err();
    assert!(matches!(err, LightClientError::InvalidCommitProof(_)), "{err}");
}

#[test]
fn it_verifies_a_down_proof_across_a_handover_with_the_set_kept_for_each_epoch() {
    let (up_set, kept) = trusted_set();
    let down_set = ValidatorSetFixture::new(EPOCH.as_u64() + 1);
    let latest = kept
        .advance(&checkpoint_entry(CheckpointSpec::handover(&up_set, &down_set)))
        .unwrap();
    let (id, _) = tombstone(1);
    let (proof, down_commit_proof) = down_proof(&up_set, &down_set, &id);

    let (up_epoch, up_shard_group) = down_proof_up_anchor(&proof).unwrap();
    assert_eq!(up_epoch, EPOCH);
    let err = latest.verify_committee(&up_set.committee(up_shard_group)).unwrap_err();
    assert!(
        matches!(err, LightClientError::CommitteeEpochMismatch { .. }),
        "only the set of the up anchor's epoch verifies its committee: {err}"
    );

    let up_committee = kept.verify_committee(&up_set.committee(up_shard_group)).unwrap();
    let down_committee = latest.verify_committee(&down_set.committee(up_shard_group)).unwrap();
    verify_down_proof(
        &id,
        SubstateVersion::ZERO,
        &proof,
        &up_committee,
        &down_committee,
        &down_commit_proof,
    )
    .unwrap();
}

fn resource_address() -> ResourceAddress {
    ResourceAddress::from_hex(&"09".repeat(32)).unwrap()
}

fn nft_with_data(data: tari_bor::Value) -> (SubstateId, SubstateValue) {
    (
        SubstateId::NonFungible(NonFungibleAddress::new(resource_address(), NonFungibleId::from_u64(1))),
        SubstateValue::NonFungible(NonFungibleContainer::new(data, tari_bor::Value::Null)),
    )
}

fn resource_with_metadata_bytes(bytes: &[u8]) -> (SubstateId, SubstateValue) {
    let mut metadata = Metadata::new();
    metadata.insert_raw("k", tari_bor::decode_exact(bytes).unwrap());
    let resource = Resource::new(
        ResourceType::Fungible,
        SubstateOwnerRule::None,
        Default::default(),
        metadata,
        None,
        None,
        6,
        true,
    );
    (
        SubstateId::Resource(resource_address()),
        SubstateValue::Resource(Box::new(resource)),
    )
}

/// Committed values whose JSON form does not decode back to the same value: non-finite floats, and metadata whose CBOR
/// is valid but not canonical.
fn values_json_does_not_carry_exactly() -> Vec<(SubstateId, SubstateValue)> {
    vec![
        nft_with_data(tari_bor::Value::Float(f64::NAN)),
        nft_with_data(tari_bor::Value::Float(f64::INFINITY)),
        nft_with_data(tari_bor::Value::Float(f64::NEG_INFINITY)),
        // A non-minimal integer, an f32 and an indefinite-length text string.
        resource_with_metadata_bytes(&[0x18, 0x05]),
        resource_with_metadata_bytes(&[0xfa, 0x3f, 0xc0, 0x00, 0x00]),
        resource_with_metadata_bytes(&[0x7f, 0x61, 0x61, 0xff]),
    ]
}

#[test]
fn a_substate_served_as_json_verifies_and_yields_the_committed_value() {
    let (set, trusted) = trusted_set();
    for (id, value) in values_json_does_not_carry_exactly() {
        let proof = substate_proof(&set, &id, SubstateVersion::ZERO, &value);
        let committee = committee_for(&trusted, &set, &proof);
        let response = GetSubstateResponse {
            version: SubstateVersion::ZERO,
            state: SubstateState::Up {
                substate: encoded(&value),
            },
            verified: true,
            proof: Some(proof),
        };
        let served: GetSubstateResponse = serde_json::from_str(&serde_json::to_string(&response).unwrap()).unwrap();
        let proof = served.proof.clone().unwrap();
        let served_value = served.into_substate_value().unwrap();

        let (_, verified) = committee
            .verify_substate(&id, SubstateVersion::ZERO, &served_value, &proof)
            .unwrap_or_else(|e| panic!("{id}: {e}"));
        assert_eq!(
            hash_substate(NETWORK, &verified, SubstateVersion::ZERO, EPOCH),
            hash_substate(NETWORK, &value, SubstateVersion::ZERO, EPOCH),
            "{id}"
        );
    }
}

/// A committed transaction whose diff ups each value [`values_json_does_not_carry_exactly`] lists and whose event
/// carries metadata whose CBOR is not canonical, with the receipt it committed and its result.
fn committed_with_values_json_does_not_carry_exactly(
    transaction_id: TransactionId,
) -> (TransactionReceipt, FinalizeResult) {
    let mut diff = SubstateDiff::new();
    for (seed, (id, value)) in values_json_does_not_carry_exactly().into_iter().enumerate() {
        let id = match id {
            SubstateId::NonFungible(address) => SubstateId::NonFungible(NonFungibleAddress::new(
                *address.resource_address(),
                NonFungibleId::from_u64(seed as u64),
            )),
            SubstateId::Resource(_) => {
                SubstateId::Resource(ResourceAddress::from_hex(&format!("{seed:02x}").repeat(32)).unwrap())
            },
            id => id,
        };
        diff.up(id, Substate::new(SubstateVersion::ZERO, value));
    }
    let mut receipt = receipt(DiffSummary::from_diff(NETWORK, &diff, EPOCH));
    let mut metadata = Metadata::new();
    metadata.insert_raw("k", tari_bor::decode_exact(&[0x18, 0x05]).unwrap());
    receipt.events = Box::new([Event::new(
        None,
        Hash32::from_array([3; 32]),
        "topic".to_string(),
        metadata,
    )]);
    let diff = with_receipt(diff, transaction_id, &receipt);
    let result = FinalizeResult::new(
        Hash32::from_array(transaction_id.into_array()),
        vec![],
        receipt.events.to_vec(),
        TransactionResult::Accept(diff),
        receipt.fee_receipt.clone(),
    );
    (receipt, result)
}

#[test]
fn a_result_served_as_json_verifies_and_yields_the_committed_result() {
    let (set, trusted) = trusted_set();
    let transaction_id = TransactionId::new([9; 32]);
    let (receipt, result) = committed_with_values_json_does_not_carry_exactly(transaction_id);
    let receipt_id = SubstateId::TransactionReceipt(transaction_id.into_receipt_address());
    let proof = substate_proof(
        &set,
        &receipt_id,
        SubstateVersion::ZERO,
        &SubstateValue::from(receipt.clone()),
    );
    let committee = committee_for(&trusted, &set, &proof);
    let execute_result = ExecuteResult {
        finalize: result,
        execution_time: Default::default(),
        execute_epoch: Some(EPOCH),
        wasm_execution_points: 0,
        native_execution_points: 0,
    };
    let proven = ProvenTransactionReceipt {
        version: SubstateVersion::ZERO,
        value: encoded(&SubstateValue::from(receipt)),
        proof: Some(proof),
    };
    let served: (ProvenTransactionReceipt, Encoded<ExecuteResult>) =
        serde_json::from_str(&serde_json::to_string(&(proven, Encoded::encode(&execute_result).unwrap())).unwrap())
            .unwrap();
    let (proven, execution_result) = (&served.0, Some(&served.1));

    let (_, verified) = committee
        .verify_result(transaction_id, proven, execution_result)
        .unwrap();
    assert_eq!(
        tari_bor::encode(&verified).unwrap(),
        tari_bor::encode(&execute_result).unwrap()
    );

    let err = committee.verify_result(transaction_id, proven, None).unwrap_err();
    assert!(
        matches!(err, LightClientError::MissingTransactionResult { .. }),
        "{err}"
    );
}

#[test]
fn it_verifies_a_version_absent_at_the_anchor() {
    let (set, trusted) = trusted_set();
    let (id, value) = tombstone(1);
    let mut excluded = substate_down_proof(&set, &set, &id, SubstateVersion::ZERO);
    excluded.down_proof = None;
    let committee = committee_for(&trusted, &set, &excluded);

    let tip = committee.verify_absent(&id, SubstateVersion::ZERO, &excluded).unwrap();
    assert_eq!(tip.epoch, EPOCH);

    let included = substate_proof(&set, &id, SubstateVersion::ZERO, &value);
    let err = committee
        .verify_absent(&id, SubstateVersion::ZERO, &included)
        .unwrap_err();
    assert!(matches!(err, LightClientError::InvalidSubstateProof(_)), "{err}");
}

#[test]
fn a_down_proof_across_different_networks_is_rejected() {
    let up_set = ValidatorSetFixture::with_signers(
        Network::Esmeralda,
        EPOCH.as_u64(),
        Signers::new(0x10, 4),
        Signers::new(0x11, 4),
    );
    let down_epoch = Epoch(EPOCH.as_u64() + 1);
    let down_set = ValidatorSetFixture::new(down_epoch.as_u64());
    let (id, _) = tombstone(1);
    let (proof, down_commit_proof) = down_proof(&up_set, &down_set, &id);
    let (_, up_shard_group) = down_proof_up_anchor(&proof).unwrap();

    let esmeralda_trust = TrustedValidatorSet::anchor_pinned(
        Network::Esmeralda,
        walk_shard(),
        EPOCH,
        &up_set.hash(),
        &up_set.committee(low()),
    )
    .unwrap();
    let localnet_trust = TrustedValidatorSet::anchor_pinned(
        NETWORK,
        walk_shard(),
        down_epoch,
        &down_set.hash(),
        &down_set.committee(low()),
    )
    .unwrap();
    let up_committee = esmeralda_trust
        .verify_committee(&up_set.committee(up_shard_group))
        .unwrap();
    let down_committee = localnet_trust
        .verify_committee(&down_set.committee(up_shard_group))
        .unwrap();

    let res = verify_down_proof(
        &id,
        SubstateVersion::ZERO,
        &proof,
        &up_committee,
        &down_committee,
        &down_commit_proof,
    );
    assert!(
        matches!(res, Err(LightClientError::WrongNetwork { .. })),
        "cross-network down proof must fail with WrongNetwork, got {res:?}"
    );
}

#[test]
fn a_down_proof_across_different_num_preshards_is_rejected() {
    use tari_indexer_client::types::{ValidatorSetCommittee, ValidatorSetCommitteeMember};
    use tari_ootle_common_types::{NumPreshards, ProtocolVersion, ShardGroup, VersionedSubstateId, shard::Shard};
    use tari_state_tree::{
        SpreadPrefixStateTree,
        StateTreePayload,
        SubstateDownProof,
        SubstateTreeChange,
        SubstateValueProof,
        TransitionAccumulator,
        ValidatorSetTree,
        memory_store::MemoryTreeStore,
    };

    let down_epoch = Epoch(EPOCH.as_u64() + 1);
    let down_set = ValidatorSetFixture::new(down_epoch.as_u64());
    let (id, _) = tombstone(1);
    let (p4_proof, down_commit_proof) = down_proof(&down_set, &down_set, &id);
    let (_, down_shard_group) = down_proof_up_anchor(&p4_proof).unwrap();
    let localnet_trust = TrustedValidatorSet::anchor_pinned(
        NETWORK,
        walk_shard(),
        down_epoch,
        &down_set.hash(),
        &down_set.committee(low()),
    )
    .unwrap();
    let down_committee = localnet_trust
        .verify_committee(&down_set.committee(down_shard_group))
        .unwrap();

    let p8 = NumPreshards::P8;
    let versioned_id = VersionedSubstateId::new(id.clone(), SubstateVersion::ZERO);
    let p8_shard = versioned_id.to_shard(p8);
    let p8_group = ShardGroup::new(Shard::first(), Shard::from_u32(8));
    let p8_signers = Signers::new(0x33, 4);
    let p8_committee_raw = p8_signers.committee();
    let p8_tree = ValidatorSetTree::build(NETWORK, EPOCH, p8, [(
        p8_group,
        p8_committee_raw
            .calculate_validator_set_leaf_hash(ProtocolVersion::at(NETWORK, EPOCH), &p8_group)
            .unwrap(),
    )])
    .unwrap();
    let p8_proof = p8_tree.committee_proof(&p8_group, &p8_committee_raw).unwrap();
    let p8_served = ValidatorSetCommittee {
        epoch: EPOCH,
        shard_group: p8_group,
        validator_set_hash: p8_tree.hash(),
        members: (&p8_committee_raw)
            .into_iter()
            .map(|m| ValidatorSetCommitteeMember {
                public_key: m.public_key,
                vote_power: m.vote_power.value(),
            })
            .collect(),
        proof: p8_proof.to_bytes(),
    };
    let p8_trusted =
        TrustedValidatorSet::anchor_pinned(NETWORK, walk_shard(), EPOCH, &p8_tree.hash(), &p8_served).unwrap();

    let mut store = MemoryTreeStore::<StateTreePayload>::new();
    let up_root = SpreadPrefixStateTree::new(&mut store)
        .put_substate_changes(None, 1, vec![SubstateTreeChange::Up {
            id: versioned_id.clone(),
            value_hash: Hash32::from_array([5; 32]),
        }])
        .unwrap();
    let up_group_tree = shard_group_root_tree(NETWORK, EPOCH, p8_shard, up_root, 1);
    let (_, up_val, up_leaf) = SpreadPrefixStateTree::new(&mut store)
        .get_proof(1, &versioned_id)
        .unwrap();
    let p4_down = substate_down_proof(&down_set, &down_set, &id, SubstateVersion::ZERO);
    let p4_down_value_proof: SubstateValueProof = tari_bor::serde_codec::from_slice(&p4_down.value_proof).unwrap();
    let mismatched_down_proof = SubstateDownProof {
        up: SubstateValueProof::new(
            up_root,
            1,
            TransitionAccumulator::zero(),
            up_group_tree.get_proof(p8_shard).unwrap().1,
            up_leaf,
        ),
        up_value_hash: up_val.unwrap().0,
        up_commit_proof: block_commit_proof(NETWORK, EPOCH, p8_group, 5, up_group_tree.root(), &p8_signers),
        down: p4_down_value_proof,
    };
    let mismatched_bytes = tari_bor::serde_codec::to_vec(&mismatched_down_proof).unwrap();

    let res = verify_down_proof(
        &id,
        SubstateVersion::ZERO,
        &mismatched_bytes,
        p8_trusted.walk_committee(),
        &down_committee,
        &down_commit_proof,
    );
    assert!(
        matches!(res, Err(LightClientError::NumPreshardsMismatch { .. })),
        "down proof across committees with different num_preshards must fail with NumPreshardsMismatch, got {res:?}"
    );
}

#[test]
fn a_committee_with_overflowing_vote_power_or_out_of_range_shard_group_is_rejected() {
    use tari_indexer_client::types::{ValidatorSetCommittee, ValidatorSetCommitteeMember};
    use tari_ootle_common_types::{
        ProtocolVersion,
        ShardGroup,
        VotePower,
        committee::{Committee, CommitteeMember},
    };
    use tari_state_tree::ValidatorSetTree;
    use tari_template_lib_types::crypto::RistrettoPublicKeyBytes;

    let build_committee = |shard_group: ShardGroup, powers: &[(u8, u64)]| {
        let committee = Committee::new(
            powers
                .iter()
                .map(|&(b, p)| CommitteeMember {
                    address: b,
                    public_key: RistrettoPublicKeyBytes::from_bytes(&[b; 32]).unwrap(),
                    vote_power: VotePower::of(p),
                })
                .collect(),
        );
        let tree = ValidatorSetTree::build(NETWORK, EPOCH, NUM_PRESHARDS, [(
            shard_group,
            committee
                .calculate_validator_set_leaf_hash(ProtocolVersion::at(NETWORK, EPOCH), &shard_group)
                .unwrap(),
        )])
        .unwrap();
        let proof = tree.committee_proof(&shard_group, &committee).unwrap();
        let served = ValidatorSetCommittee {
            epoch: EPOCH,
            shard_group,
            validator_set_hash: tree.hash(),
            members: (&committee)
                .into_iter()
                .map(|m| ValidatorSetCommitteeMember {
                    public_key: m.public_key,
                    vote_power: m.vote_power.value(),
                })
                .collect(),
            proof: proof.to_bytes(),
        };
        (tree.hash(), served)
    };

    // Two members with u64::MAX vote power each overflow u64 when summed; saturation would let a single 50% member
    // forge a quorum certificate.
    let (overflow_hash, overflow_committee) = build_committee(low(), &[(1, u64::MAX), (2, u64::MAX)]);
    let res = TrustedValidatorSet::anchor_pinned(NETWORK, walk_shard(), EPOCH, &overflow_hash, &overflow_committee);
    assert!(
        matches!(res, Err(LightClientError::VotePowerOverflow { .. })),
        "committee whose vote power overflows u64 must fail with VotePowerOverflow, got {res:?}"
    );

    // Shard group starting at global shard 0 or extending past NUM_PRESHARDS (P4) must be rejected.
    for invalid_group in [ShardGroup::new(0u32, 2u32), ShardGroup::new(1u32, 8u32)] {
        let (bad_hash, bad_committee) = build_committee(invalid_group, &[(1, 1), (2, 1)]);
        let res = TrustedValidatorSet::anchor_pinned(NETWORK, walk_shard(), EPOCH, &bad_hash, &bad_committee);
        assert!(
            matches!(res, Err(LightClientError::InvalidCommitteeShardGroup { .. })),
            "committee with invalid shard group {invalid_group} under {NUM_PRESHARDS:?} must be rejected, got {res:?}"
        );
    }
}
