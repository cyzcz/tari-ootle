//   Copyright 2026 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

use ootle_network::Network;
use serde::{Deserialize, Deserializer, Serialize};
use tari_indexer_client::types::{EpochCheckpointEntry, ValidatorSetCommittee};
use tari_ootle_common_types::{
    Epoch,
    NumPreshards,
    ShardGroup,
    ValidatorSetHash,
    ValidatorSetMember,
    VotePower,
    committee::quorum_threshold_of,
    shard::Shard,
};
use tari_ootle_storage::consensus_models::{CommittedBlockProof, VerifiedBlockTip};
use tari_sidechain::SigningCommittee;
use tari_state_tree::ValidatorSetCommitteeProof;
use tari_template_lib_types::crypto::RistrettoPublicKeyBytes;

use crate::{LightClientError, VerifiedCheckpoint, validator_set::decode_checkpoint};

pub(crate) fn shard_group_within_preshards(shard_group: ShardGroup, num_preshards: NumPreshards) -> bool {
    shard_group.start() >= Shard::first() && shard_group.end().as_u32() <= num_preshards.as_u32()
}

fn checked_total_power(members: &[ValidatorSetMember]) -> Option<VotePower> {
    let mut total = 0u64;
    for member in members {
        total = total.checked_add(member.vote_power.value())?;
    }
    Some(VotePower::of(total))
}

fn members_are_strictly_sorted(members: &[ValidatorSetMember]) -> bool {
    members.windows(2).all(|pair| pair[0].public_key < pair[1].public_key)
}

/// One shard group's committee in an epoch, proved to be that shard group's committee in a validator set the light
/// client trusts.
///
/// The light client builds a `VerifiedCommittee` only by verifying a committee proof against a trusted validator set
/// hash, so a commit proof that this committee signs is one the network committed. Deserializing one trusts the store
/// it is read from as much as the light client that wrote it, while upholding its structural invariants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct VerifiedCommittee {
    network: Network,
    epoch: Epoch,
    num_preshards: NumPreshards,
    shard_group: ShardGroup,
    validator_set_hash: ValidatorSetHash,
    /// Ascending by public key.
    members: Vec<ValidatorSetMember>,
}

#[derive(Deserialize)]
struct UncheckedVerifiedCommittee {
    network: Network,
    epoch: Epoch,
    num_preshards: NumPreshards,
    shard_group: ShardGroup,
    validator_set_hash: ValidatorSetHash,
    members: Vec<ValidatorSetMember>,
}

impl<'de> Deserialize<'de> for VerifiedCommittee {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let UncheckedVerifiedCommittee {
            network,
            epoch,
            num_preshards,
            shard_group,
            validator_set_hash,
            members,
        } = UncheckedVerifiedCommittee::deserialize(deserializer)?;

        if !shard_group_within_preshards(shard_group, num_preshards) {
            return Err(serde::de::Error::custom(format!(
                "committee shard group {shard_group} lies outside 1..={}",
                num_preshards.as_u32()
            )));
        }
        if !members_are_strictly_sorted(&members) {
            return Err(serde::de::Error::custom(
                "committee members must be in strictly ascending public key order",
            ));
        }
        let total = checked_total_power(&members)
            .ok_or_else(|| serde::de::Error::custom("committee total vote power overflows u64"))?;
        if total.is_zero() {
            return Err(serde::de::Error::custom("committee has zero total vote power"));
        }

        Ok(Self {
            network,
            epoch,
            num_preshards,
            shard_group,
            validator_set_hash,
            members,
        })
    }
}

impl VerifiedCommittee {
    /// Verifies `committee` as a committee of the validator set `validator_set_hash`, which the caller trusts to be
    /// `epoch`'s validator set on `network`. Only the proof is read: every other field of `committee` is untrusted.
    pub(crate) fn verify(
        network: Network,
        epoch: Epoch,
        validator_set_hash: &ValidatorSetHash,
        committee: &ValidatorSetCommittee,
    ) -> Result<Self, LightClientError> {
        let proof = ValidatorSetCommitteeProof::from_bytes(&committee.proof)?;
        // The set hash commits to the network and epoch, so a proof for another one fails `verify`. These checks name
        // the mismatch instead.
        if proof.network != network {
            return Err(LightClientError::WrongNetwork {
                what: "committee proof",
                expected: network,
                found: proof.network.as_byte(),
            });
        }
        if proof.epoch != epoch {
            return Err(LightClientError::CommitteeEpochMismatch {
                expected: epoch,
                found: proof.epoch,
            });
        }
        let members = proof.verify(validator_set_hash)?.to_vec();
        if !shard_group_within_preshards(proof.shard_group, proof.num_preshards) {
            return Err(LightClientError::InvalidCommitteeShardGroup {
                epoch,
                shard_group: proof.shard_group,
                num_preshards: proof.num_preshards,
            });
        }
        let total = checked_total_power(&members).ok_or(LightClientError::VotePowerOverflow {
            epoch,
            shard_group: proof.shard_group,
        })?;
        // A committee with no vote power has a quorum threshold of zero, which a certificate without signatures meets.
        if total.is_zero() {
            return Err(LightClientError::EmptyCommittee {
                epoch,
                shard_group: proof.shard_group,
            });
        }
        Ok(Self {
            network,
            epoch,
            num_preshards: proof.num_preshards,
            shard_group: proof.shard_group,
            validator_set_hash: *validator_set_hash,
            members,
        })
    }

    pub fn network(&self) -> Network {
        self.network
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    pub fn num_preshards(&self) -> NumPreshards {
        self.num_preshards
    }

    pub fn shard_group(&self) -> ShardGroup {
        self.shard_group
    }

    /// The validator set this committee was proved against.
    pub fn validator_set_hash(&self) -> &ValidatorSetHash {
        &self.validator_set_hash
    }

    /// Ascending by public key.
    pub fn members(&self) -> &[ValidatorSetMember] {
        &self.members
    }

    pub fn total_power(&self) -> VotePower {
        self.members
            .iter()
            .fold(VotePower::zero(), |acc, member| acc.saturating_add(member.vote_power))
    }

    /// The quorum threshold $n - f$, where $n$ is the committee's total vote power and $f = (n - 1) / 3$ the faulty
    /// power it tolerates. A committee without vote power or with invalid member ordering/overflow reaches no quorum.
    pub fn quorum_threshold(&self) -> VotePower {
        let Some(total) = checked_total_power(&self.members) else {
            return VotePower::max();
        };
        if total.is_zero() || !members_are_strictly_sorted(&self.members) {
            return VotePower::max();
        }
        quorum_threshold_of(total)
    }

    /// The vote power of `public_key` in this committee, zero for a non-member.
    pub fn vote_power(&self, public_key: &RistrettoPublicKeyBytes) -> VotePower {
        self.members
            .binary_search_by(|member| member.public_key.cmp(public_key))
            .map(|i| self.members[i].vote_power)
            .unwrap_or_else(|_| VotePower::zero())
    }

    /// Verifies that this committee committed the block `commit_proof` proves, returning the block's quorum-signed
    /// header fields.
    pub fn verify_commit_proof(&self, commit_proof: &[u8]) -> Result<VerifiedBlockTip, LightClientError> {
        let commit_proof = CommittedBlockProof::from_bytes(commit_proof)?;
        let network = commit_proof.proof().header.network;
        if network != self.network.as_byte() {
            return Err(LightClientError::WrongNetwork {
                what: "commit proof",
                expected: self.network,
                found: network,
            });
        }
        if commit_proof.epoch() != self.epoch {
            return Err(LightClientError::CommitProofEpochMismatch {
                expected: self.epoch,
                found: commit_proof.epoch(),
            });
        }
        let shard_group = commit_proof.shard_group()?;
        if shard_group != self.shard_group {
            return Err(LightClientError::CommitProofShardGroupMismatch {
                expected: self.shard_group,
                found: shard_group,
            });
        }
        let tip = commit_proof.validate(self.network, self.quorum_threshold(), self)?;
        Ok(tip)
    }

    /// Verifies that this committee signed the end-of-epoch checkpoint in `entry`, which must end this committee's
    /// epoch for its shard group.
    pub fn verify_checkpoint(&self, entry: &EpochCheckpointEntry) -> Result<VerifiedCheckpoint, LightClientError> {
        let checkpoint = decode_checkpoint(self.network, entry)?;
        let epoch = checkpoint.epoch();
        if epoch != self.epoch {
            return Err(LightClientError::CheckpointEpochMismatch {
                expected: self.epoch,
                found: epoch,
            });
        }
        let shard_group = checkpoint
            .checked_shard_group()
            .map_err(|source| LightClientError::InvalidCheckpoint { epoch, source })?;
        if shard_group != self.shard_group {
            return Err(LightClientError::CheckpointShardGroupMismatch {
                epoch,
                expected: self.shard_group,
                found: shard_group,
            });
        }
        checkpoint
            .validate(self.network, epoch, self.quorum_threshold(), self)
            .map_err(|source| LightClientError::InvalidCheckpoint { epoch, source })?;
        Ok(VerifiedCheckpoint::new(shard_group, checkpoint))
    }
}

impl SigningCommittee for VerifiedCommittee {
    fn len(&self) -> usize {
        self.members.len()
    }

    fn member(&self, index: usize) -> Option<(&[u8], u64)> {
        self.members
            .get(index)
            .map(|member| (member.public_key.as_bytes(), member.vote_power.value()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_committee_without_vote_power_reaches_no_quorum() {
        let committee = VerifiedCommittee {
            network: Network::LocalNet,
            epoch: Epoch(1),
            num_preshards: NumPreshards::P4,
            shard_group: ShardGroup::new(1u32, 4u32),
            validator_set_hash: ValidatorSetHash::from_array([1; 32]),
            members: vec![],
        };
        assert_eq!(committee.quorum_threshold(), VotePower::max());
    }
}
