//   Copyright 2026 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

mod support;

use std::{
    collections::{HashMap, VecDeque},
    convert::Infallible,
    sync::{Arc, Mutex},
};

use futures::StreamExt;
use ootle_byte_type::ToByteType;
use tari_engine_types::{Epoch, substate::SubstateId};
use tari_indexer_client::types::{EpochCheckpointEntry, ValidatorSetCommittee, WatchedSubstateItem};
use tari_ootle_common_types::{StateVersion, SubstateVersion, shard::Shard};
use tari_ootle_transaction::{Transaction, TransactionEnvelope, TransactionId};
use tari_ootle_wallet_sdk::{
    models::{EndOfShard, KeyBranch, KeyId, StartOfShard, UtxoUnspent, UtxoUpdatePayload, WalletUtxoUpdate},
    network::{
        FetchedSubstates,
        FetchedUtxos,
        PlacedTagAndNoncePair,
        SubstateQueryResult,
        TransactionFinalizedStream,
        TransactionQueryResult,
        UtxoUpdateStream,
        WalletNetworkInterface,
    },
    storage::{ReadableWalletStore, WalletStoreReader},
};
use tari_ootle_wallet_sdk_services::{notify::Notify, utxo_scanner::UtxoScanner};
use tari_template_abi::TemplateDef;
use tari_template_lib::types::{ResourceAddress, TemplateAddress, constants::STEALTH_TARI_RESOURCE_ADDRESS};

use crate::support::{Test, TestWithNetwork, random_keypair};

type StreamGate = (tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>);

/// A network that answers each UTXO update request with the next scripted stream.
#[derive(Debug, Clone, Default)]
struct ScriptedUtxoNetwork {
    streams: Arc<Mutex<VecDeque<Vec<UtxoUpdatePayload>>>>,
    stream_calls: Arc<std::sync::atomic::AtomicUsize>,
    first_stream_gate: Arc<Mutex<Option<StreamGate>>>,
}

impl ScriptedUtxoNetwork {
    fn push_stream(&self, payloads: Vec<UtxoUpdatePayload>) {
        self.streams.lock().unwrap().push_back(payloads);
    }

    fn num_stream_calls(&self) -> usize {
        self.stream_calls.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn install_first_stream_gate(&self) -> (tokio::sync::oneshot::Receiver<()>, tokio::sync::oneshot::Sender<()>) {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        *self.first_stream_gate.lock().unwrap() = Some((started_tx, release_rx));
        (started_rx, release_tx)
    }
}

impl WalletNetworkInterface for ScriptedUtxoNetwork {
    type Error = Infallible;

    async fn query_substate(
        &self,
        _: &SubstateId,
        _: Option<SubstateVersion>,
        _: bool,
        _: bool,
    ) -> Result<SubstateQueryResult, Self::Error> {
        panic!("ScriptedUtxoNetwork::query_substate called")
    }

    async fn get_substates(&self, _: &[SubstateId], _: bool) -> Result<FetchedSubstates, Self::Error> {
        panic!("ScriptedUtxoNetwork::get_substates called")
    }

    async fn get_substate_versions(
        &self,
        _: &[SubstateId],
    ) -> Result<HashMap<SubstateId, SubstateVersion>, Self::Error> {
        panic!("ScriptedUtxoNetwork::get_substate_versions called")
    }

    async fn submit_transaction(&self, _: Transaction) -> Result<TransactionId, Self::Error> {
        panic!("ScriptedUtxoNetwork::submit_transaction called")
    }

    async fn submit_transaction_envelope(&self, _: TransactionEnvelope) -> Result<TransactionId, Self::Error> {
        panic!("ScriptedUtxoNetwork::submit_transaction_envelope called")
    }

    async fn submit_dry_run_transaction(&self, _: Transaction) -> Result<TransactionQueryResult, Self::Error> {
        panic!("ScriptedUtxoNetwork::submit_dry_run_transaction called")
    }

    async fn query_transaction_result(&self, _: TransactionId, _: bool) -> Result<TransactionQueryResult, Self::Error> {
        panic!("ScriptedUtxoNetwork::query_transaction_result called")
    }

    async fn subscribe_transaction_finalized(&self) -> Result<TransactionFinalizedStream<Self::Error>, Self::Error> {
        Ok(futures::stream::pending().boxed())
    }

    async fn fetch_template_definition(&self, _: TemplateAddress) -> Result<TemplateDef, Self::Error> {
        panic!("ScriptedUtxoNetwork::fetch_template_definition called")
    }

    async fn stream_stealth_utxo_updates(
        &self,
        _from_epoch: Epoch,
        _resource_address: ResourceAddress,
        _shard_state_versions: Vec<(Shard, StateVersion)>,
        _unspent_only: bool,
    ) -> Result<UtxoUpdateStream<Self::Error>, Self::Error> {
        self.stream_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let gate = self.first_stream_gate.lock().unwrap().take();
        if let Some((started_tx, release_rx)) = gate {
            let _ = started_tx.send(());
            let _ = release_rx.await;
        }
        let payloads = self.streams.lock().unwrap().pop_front().unwrap_or_default();
        Ok(futures::stream::iter(payloads.into_iter().map(Ok)).boxed())
    }

    async fn list_watched_substates(
        &self,
        _: Option<TemplateAddress>,
        _: Option<u64>,
        _: Option<u64>,
    ) -> Result<Vec<WatchedSubstateItem>, Self::Error> {
        panic!("ScriptedUtxoNetwork::list_watched_substates called")
    }

    async fn fetch_utxos(
        &self,
        _: ResourceAddress,
        _: Vec<PlacedTagAndNoncePair>,
    ) -> Result<FetchedUtxos, Self::Error> {
        panic!("ScriptedUtxoNetwork::fetch_utxos called")
    }

    async fn get_latest_epoch_checkpoint(&self, _: Shard) -> Result<EpochCheckpointEntry, Self::Error> {
        panic!("ScriptedUtxoNetwork::get_latest_epoch_checkpoint called")
    }

    async fn get_latest_shard_group_checkpoints(&self) -> Result<Vec<EpochCheckpointEntry>, Self::Error> {
        panic!("ScriptedUtxoNetwork::get_latest_shard_group_checkpoints called")
    }

    async fn list_epoch_checkpoints(
        &self,
        _: Epoch,
        _: u32,
        _: Shard,
    ) -> Result<Vec<EpochCheckpointEntry>, Self::Error> {
        panic!("ScriptedUtxoNetwork::list_epoch_checkpoints called")
    }

    async fn get_committee(&self, _: Epoch, _: Shard) -> Result<ValidatorSetCommittee, Self::Error> {
        panic!("ScriptedUtxoNetwork::get_committee called")
    }

    async fn get_current_epoch(&self) -> Result<Epoch, Self::Error> {
        panic!("ScriptedUtxoNetwork::get_current_epoch called")
    }

    async fn get_consensus_epoch(&self) -> Result<Option<Epoch>, Self::Error> {
        panic!("ScriptedUtxoNetwork::get_consensus_epoch called")
    }

    async fn wait_until_ready(&self) -> Result<(), Self::Error> {
        Ok(())
    }
}

const SHARD: Shard = Shard::from_u32(0);

/// Builds a UTXO that the test account's view key recognises as its own.
fn owned_utxo(test: &TestWithNetwork<ScriptedUtxoNetwork>) -> UtxoUnspent {
    let sdk = test.sdk();
    let view_key = sdk
        .key_manager_api()
        .get_key(KeyId::derived(KeyBranch::ViewOnlyKey, 0))
        .unwrap();
    let (_, public_nonce) = random_keypair();
    let tag = sdk.stealth_crypto_api().derive_stealth_output_tag(
        sdk.network(),
        &view_key.secret,
        &public_nonce,
        &STEALTH_TARI_RESOURCE_ADDRESS,
    );
    UtxoUnspent {
        tag,
        public_nonce: public_nonce.to_byte_type(),
    }
}

fn start_of_shard(shard: Shard, max_state_version: u64, utxo: UtxoUnspent) -> UtxoUpdatePayload {
    UtxoUpdatePayload {
        sos: Some(StartOfShard {
            shard,
            max_state_version: StateVersion::from(max_state_version),
            has_more: false,
            spends_incomplete: false,
        }),
        update: Some(WalletUtxoUpdate::Unspent(utxo)),
        eos: None,
    }
}

fn end_of_shard(max_state_version: u64, utxo: UtxoUnspent) -> UtxoUpdatePayload {
    UtxoUpdatePayload {
        sos: None,
        update: Some(WalletUtxoUpdate::Unspent(utxo)),
        eos: Some(EndOfShard {
            max_state_version: StateVersion::from(max_state_version),
        }),
    }
}

async fn scan(test: &TestWithNetwork<ScriptedUtxoNetwork>) {
    let sdk = test.sdk();
    let account = sdk
        .accounts_api()
        .get_account_by_address(&Test::test_account_address())
        .unwrap();
    UtxoScanner::new(sdk.clone(), Notify::new(100))
        .scan_and_enqueue_utxos(&account, &STEALTH_TARI_RESOURCE_ADDRESS)
        .await
        .unwrap();
}

fn saved_cursor(test: &TestWithNetwork<ScriptedUtxoNetwork>, shard: Shard) -> Option<StateVersion> {
    test.sdk()
        .store()
        .with_read_tx(|tx| tx.shard_state_version_get(&Test::test_account_address(), &STEALTH_TARI_RESOURCE_ADDRESS))
        .unwrap()
        .get(&shard)
        .copied()
        .filter(|v| *v != StateVersion::zero())
}

fn num_queued(test: &TestWithNetwork<ScriptedUtxoNetwork>) -> usize {
    test.sdk()
        .store()
        .with_read_tx(|tx| tx.utxo_process_queue_fetch_batch(None, 100))
        .unwrap()
        .entries
        .values()
        .map(HashMap::len)
        .sum()
}

#[tokio::test]
async fn a_shard_without_its_end_marker_keeps_its_cursor() {
    let network = ScriptedUtxoNetwork::default();
    let test = TestWithNetwork::with_network(network.clone());
    let first = owned_utxo(&test);
    let second = owned_utxo(&test);

    // The stream ends before the shard's last update and its end marker arrive.
    network.push_stream(vec![start_of_shard(SHARD, 2, first.clone())]);
    scan(&test).await;
    assert_eq!(num_queued(&test), 1);
    assert_eq!(saved_cursor(&test, SHARD), None);

    network.push_stream(vec![start_of_shard(SHARD, 2, first), end_of_shard(5, second)]);
    scan(&test).await;
    assert_eq!(num_queued(&test), 2);
    assert_eq!(saved_cursor(&test, SHARD), Some(StateVersion::from(2)));
}

#[tokio::test]
async fn a_shard_followed_by_another_before_its_end_marker_keeps_its_cursor() {
    let network = ScriptedUtxoNetwork::default();
    let test = TestWithNetwork::with_network(network.clone());
    let other_shard = Shard::from_u32(1);

    network.push_stream(vec![
        start_of_shard(SHARD, 2, owned_utxo(&test)),
        start_of_shard(other_shard, 3, owned_utxo(&test)),
        end_of_shard(7, owned_utxo(&test)),
    ]);
    scan(&test).await;
    assert_eq!(num_queued(&test), 3);
    assert_eq!(saved_cursor(&test, SHARD), None);
    assert_eq!(saved_cursor(&test, other_shard), Some(StateVersion::from(3)));
}

#[tokio::test]
async fn request_scan_during_in_flight_scan_schedules_follow_up_scan() {
    use std::time::Duration;

    use tari_ootle_wallet_sdk_services::utxo_scanner::StealthUtxoScannerWorker;

    let network = ScriptedUtxoNetwork::default();
    let (started_rx, release_tx) = network.install_first_stream_gate();
    let test = TestWithNetwork::with_network(network.clone());
    let first = owned_utxo(&test);
    let second = owned_utxo(&test);
    let third = owned_utxo(&test);

    network.push_stream(vec![start_of_shard(SHARD, 2, first), end_of_shard(2, second)]);
    network.push_stream(vec![start_of_shard(SHARD, 5, third.clone()), end_of_shard(5, third)]);

    let (worker_handle, scanner_handle) = StealthUtxoScannerWorker::new(test.sdk().clone(), Notify::new(100)).spawn();
    let mut notify_rx = scanner_handle.subscribe_notifications();
    let account_address = Test::test_account_address();

    scanner_handle.request_scan(account_address, STEALTH_TARI_RESOURCE_ADDRESS);
    started_rx.await.unwrap();

    // A second request_scan arrives while the first scan is already in flight; it must queue one follow-up scan rather
    // than being dropped.
    scanner_handle.request_scan(account_address, STEALTH_TARI_RESOURCE_ADDRESS);
    scanner_handle.request_scan(account_address, STEALTH_TARI_RESOURCE_ADDRESS);
    release_tx.send(()).unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        while saved_cursor(&test, SHARD) != Some(StateVersion::from(5)) {
            notify_rx.changed().await.unwrap();
        }
    })
    .await
    .expect("follow-up scan triggered during in-flight scan was never executed");

    assert_eq!(network.num_stream_calls(), 2);
    assert_eq!(num_queued(&test), 3);
    drop(scanner_handle);
    worker_handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn pending_fire_and_forget_and_awaited_scans_coalesce_into_single_follow_up() {
    use tari_ootle_wallet_sdk_services::utxo_scanner::StealthUtxoScannerWorker;

    let network = ScriptedUtxoNetwork::default();
    let (started_rx, release_tx) = network.install_first_stream_gate();
    let test = TestWithNetwork::with_network(network.clone());
    let first = owned_utxo(&test);
    let second = owned_utxo(&test);

    network.push_stream(vec![start_of_shard(SHARD, 2, first.clone()), end_of_shard(2, first)]);
    network.push_stream(vec![start_of_shard(SHARD, 5, second.clone()), end_of_shard(5, second)]);

    let (worker_handle, scanner_handle) = StealthUtxoScannerWorker::new(test.sdk().clone(), Notify::new(100)).spawn();
    let account_address = Test::test_account_address();

    scanner_handle.request_scan(account_address, STEALTH_TARI_RESOURCE_ADDRESS);
    started_rx.await.unwrap();

    // Queue a fire-and-forget follow-up first, then two awaited scan() calls before the pending scan starts, then
    // another fire-and-forget request_scan. All of them arrived before the follow-up scan began, so a single follow-up
    // scan covers the indexer state at the time of every call.
    scanner_handle.request_scan(account_address, STEALTH_TARI_RESOURCE_ADDRESS);
    let scan_fut_1 = tokio::spawn({
        let handle = scanner_handle.clone();
        async move { handle.scan(account_address, STEALTH_TARI_RESOURCE_ADDRESS).await }
    });
    let scan_fut_2 = tokio::spawn({
        let handle = scanner_handle.clone();
        async move { handle.scan(account_address, STEALTH_TARI_RESOURCE_ADDRESS).await }
    });
    tokio::task::yield_now().await;
    scanner_handle.request_scan(account_address, STEALTH_TARI_RESOURCE_ADDRESS);

    release_tx.send(()).unwrap();
    let stats_1 = scan_fut_1.await.unwrap().unwrap();
    let stats_2 = scan_fut_2.await.unwrap().unwrap();
    assert_eq!(stats_1.num_potential_recoveries, 2);
    assert_eq!(stats_2.num_potential_recoveries, 2);
    assert_eq!(
        network.num_stream_calls(),
        2,
        "pending request_scan and concurrent awaited scan() calls should coalesce into one follow-up scan"
    );
    assert_eq!(saved_cursor(&test, SHARD), Some(StateVersion::from(5)));

    drop(scanner_handle);
    worker_handle.await.unwrap().unwrap();
}
