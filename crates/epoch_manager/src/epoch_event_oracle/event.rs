//   Copyright 2025 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

use std::fmt::Display;

use ootle_byte_type::FromByteType;
use tari_ootle_common_types::{Epoch, SubstateAddress, SubstateVersion, VotePower, displayable::Displayable};
use tari_sidechain::{FixedHash, UncompressedPublicKey};
use tari_template_lib_types::{Hash32, crypto::RistrettoPublicKeyBytes};

#[derive(Debug)]
pub enum EpochEvent {
    Error(anyhow::Error),
    ActiveValidatorNodeSetChanged {
        epoch: Epoch,
        node_changes: Vec<ValidatorNodeChange>,
    },
    /// A registration detected ahead of its activation. Speculative: the validator joins committees only through
    /// `ActiveValidatorNodeSetChanged`, so this event must never feed committee assignment.
    NewValidatorRegistered {
        epoch: Epoch,
        claim_public_key: RistrettoPublicKeyBytes,
        validator_node_public_key: RistrettoPublicKeyBytes,
        activation_epoch: Epoch,
        shard_key: SubstateAddress,
    },
    NewValidatorNodeExit {
        epoch: Epoch,
        validator_node_public_key: RistrettoPublicKeyBytes,
    },
    EpochChanged {
        epoch: Epoch,
        epoch_hash: FixedHash,
    },
    DoneForNow {
        epoch: Epoch,
        epoch_hash: FixedHash,
    },
}

impl EpochEvent {
    pub fn error<E: Into<anyhow::Error>>(e: E) -> Self {
        EpochEvent::Error(e.into())
    }
}

impl Display for EpochEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EpochEvent::Error(e) => write!(f, "Error: {}", e),
            EpochEvent::ActiveValidatorNodeSetChanged { epoch, node_changes } => {
                write!(
                    f,
                    "ActiveValidatorNodeSetChanged {{ epoch: {}, node_changes: {} }}",
                    epoch,
                    node_changes.display()
                )
            },
            EpochEvent::NewValidatorRegistered {
                epoch,
                claim_public_key,
                validator_node_public_key,
                activation_epoch,
                shard_key,
            } => {
                write!(
                    f,
                    "NewValidatorRegistered {{ epoch: {}, claim_public_key: {}, validator_node_public_key: {}, \
                     activation_epoch: {}, shard_key: {} }}",
                    epoch, claim_public_key, validator_node_public_key, activation_epoch, shard_key
                )
            },
            EpochEvent::NewValidatorNodeExit {
                epoch,
                validator_node_public_key,
            } => {
                write!(
                    f,
                    "NewValidatorNodeExit {{ epoch: {}, validator_node_public_key: {} }}",
                    epoch, validator_node_public_key
                )
            },
            EpochEvent::EpochChanged { epoch, epoch_hash } => {
                write!(f, "EpochChanged {{ epoch: {}, epoch_hash: {} }}", epoch, epoch_hash)
            },
            EpochEvent::DoneForNow { epoch, epoch_hash } => {
                write!(f, "DoneForNow {{ epoch: {}, hash: {} }}", epoch, epoch_hash)
            },
        }
    }
}

/// Represents a validator node state change
#[derive(Debug, Clone)]
pub enum ValidatorNodeChange {
    Add {
        claim_public_key: RistrettoPublicKeyBytes,
        validator_node_public_key: RistrettoPublicKeyBytes,
        activation_epoch: Epoch,
        /// The registration's L1 value promise, in microtari.
        minimum_value_promise: u64,
        /// The validator's consensus weight, in stake units.
        vote_power: VotePower,
        // TODO: replace with ValidatorShardKey type
        shard_key: SubstateAddress,
    },
    Remove {
        public_key: RistrettoPublicKeyBytes,
    },
}

impl TryFrom<minotari_app_grpc::tari_rpc::ValidatorNodeChange> for ValidatorNodeChange {
    type Error = anyhow::Error;

    fn try_from(value: minotari_app_grpc::tari_rpc::ValidatorNodeChange) -> Result<Self, Self::Error> {
        use anyhow::Context;
        match value.change {
            Some(minotari_app_grpc::tari_rpc::validator_node_change::Change::Add(add)) => {
                let registration = add
                    .registration
                    .ok_or_else(|| anyhow::anyhow!("ValidatorNodeChange Add missing registration field"))?;
                let claim_public_key = parse_canonical_public_key(&registration.claim_public_key, "claim_public_key")?;
                let validator_node_public_key =
                    parse_canonical_public_key(&registration.public_key, "validator_node_public_key")?;
                i64::try_from(add.activation_epoch).with_context(|| {
                    format!(
                        "ValidatorNodeChange Add activation_epoch ({}) exceeds SQLite i64::MAX",
                        add.activation_epoch
                    )
                })?;
                Ok(ValidatorNodeChange::Add {
                    claim_public_key,
                    validator_node_public_key,
                    activation_epoch: Epoch(add.activation_epoch),
                    minimum_value_promise: add.minimum_value_promise,
                    // The L1 registration carries no stake units, so every L1-registered validator weighs 1.
                    vote_power: VotePower::of(1),
                    shard_key: {
                        let hash = Hash32::try_from(add.shard_key.as_slice()).context("Invalid shard key hash")?;
                        SubstateAddress::from_hash_and_version(hash, SubstateVersion::ZERO)
                    },
                })
            },
            Some(minotari_app_grpc::tari_rpc::validator_node_change::Change::Remove(remove)) => {
                Ok(ValidatorNodeChange::Remove {
                    public_key: parse_canonical_public_key(
                        &remove.public_key,
                        "ValidatorNodeChange::Remove public_key",
                    )?,
                })
            },
            None => Err(anyhow::anyhow!("ValidatorNodeChange missing change field")),
        }
    }
}

fn parse_canonical_public_key(bytes: &[u8], field: &'static str) -> anyhow::Result<RistrettoPublicKeyBytes> {
    use anyhow::Context;
    let pk_bytes = RistrettoPublicKeyBytes::from_bytes(bytes).with_context(|| format!("Invalid {field}"))?;
    let _canonical: UncompressedPublicKey = pk_bytes
        .try_from_byte_type()
        .map_err(|_| anyhow::anyhow!("Non-canonical Ristretto point in {field}"))?;
    Ok(pk_bytes)
}

impl Display for ValidatorNodeChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ValidatorNodeChange::Add {
                claim_public_key,
                validator_node_public_key,
                activation_epoch,
                minimum_value_promise,
                vote_power,
                shard_key,
            } => write!(
                f,
                "Add {{ claim_public_key: {}, validator_node_public_key: {}, activation_epoch: {}, \
                 minimum_value_promise: {}, vote_power: {}, shard_key: {} }}",
                claim_public_key,
                validator_node_public_key,
                activation_epoch,
                minimum_value_promise,
                vote_power.value(),
                shard_key
            ),
            ValidatorNodeChange::Remove { public_key } => write!(f, "Remove {{ public_key: {} }}", public_key),
        }
    }
}

#[cfg(test)]
mod tests {
    use minotari_app_grpc::tari_rpc;

    use super::*;

    fn grpc_add(
        public_key: Vec<u8>,
        claim_public_key: Vec<u8>,
        activation_epoch: u64,
    ) -> tari_rpc::ValidatorNodeChange {
        tari_rpc::ValidatorNodeChange {
            change: Some(tari_rpc::validator_node_change::Change::Add(
                tari_rpc::ValidatorNodeChangeAdd {
                    registration: Some(tari_rpc::ValidatorNodeRegistration {
                        public_key,
                        claim_public_key,
                        ..Default::default()
                    }),
                    activation_epoch,
                    minimum_value_promise: 0,
                    shard_key: vec![7u8; 32],
                },
            )),
        }
    }

    #[test]
    fn validator_node_change_rejects_non_canonical_keys_and_overflowing_activation_epoch() {
        let canonical = vec![0u8; 32];
        let non_canonical = vec![0xffu8; 32];

        ValidatorNodeChange::try_from(grpc_add(canonical.clone(), canonical.clone(), 5)).unwrap();

        assert!(
            ValidatorNodeChange::try_from(grpc_add(non_canonical.clone(), canonical.clone(), 5)).is_err(),
            "non-canonical validator public key must be rejected on gRPC conversion"
        );
        assert!(
            ValidatorNodeChange::try_from(grpc_add(canonical.clone(), non_canonical.clone(), 5)).is_err(),
            "non-canonical claim public key must be rejected on gRPC conversion"
        );
        assert!(
            ValidatorNodeChange::try_from(grpc_add(canonical, vec![0u8; 32], i64::MAX as u64 + 1)).is_err(),
            "activation_epoch above SQLite i64::MAX must be rejected on gRPC conversion"
        );

        let bad_remove = tari_rpc::ValidatorNodeChange {
            change: Some(tari_rpc::validator_node_change::Change::Remove(
                tari_rpc::ValidatorNodeChangeRemove {
                    public_key: non_canonical,
                },
            )),
        };
        assert!(
            ValidatorNodeChange::try_from(bad_remove).is_err(),
            "non-canonical remove public key must be rejected on gRPC conversion"
        );
    }
}
