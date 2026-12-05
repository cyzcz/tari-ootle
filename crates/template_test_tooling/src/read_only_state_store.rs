//   Copyright 2023 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

use std::collections::HashMap;

use tari_engine::state_store::{StateReader, StateStoreError, memory::MemoryStateStore};
use tari_engine_types::{
    Utxo,
    component::Component,
    confidential_output::ConfidentialOutput,
    crypto::OutputBody,
    indexed_value::IndexedValue,
    resource::Resource,
    substate::{Substate, SubstateId},
    vault::Vault,
};
use tari_template_builtin::ACCOUNT_TEMPLATE_ADDRESS;
use tari_template_lib::{
    models::Account,
    prelude::RistrettoPublicKeyBytes,
    types::{ComponentAddress, ConfidentialOutputAddress, ResourceAddress, TemplateAddress, UtxoAddress, VaultId},
};

pub struct ReadOnlyStateStore<'a> {
    store: &'a MemoryStateStore,
}
impl<'a> ReadOnlyStateStore<'a> {
    pub fn new(store: &'a MemoryStateStore) -> Self {
        Self { store }
    }

    pub fn get_component(&self, component_address: ComponentAddress) -> Result<Component, StateStoreError> {
        let substate = self.get_substate(&SubstateId::Component(component_address))?;
        substate
            .into_substate_value()
            .into_component()
            .ok_or_else(|| StateStoreError::CustomStr(format!("Substate at {component_address} is not a component")))
    }

    pub fn get_components_by_template_address(
        &self,
        template_address: TemplateAddress,
    ) -> Result<Vec<(ComponentAddress, Component)>, StateStoreError> {
        let mut components = Vec::new();
        self.with_substates(|id, substate| {
            if let SubstateId::Component(component_address) = id &&
                let Some(component) = substate.substate_value().as_component() &&
                *component.template_address() == template_address
            {
                components.push((*component_address, component.clone()));
            }
        })?;
        Ok(components)
    }

    pub fn get_component_addresses_by_template_address(
        &self,
        template_address: TemplateAddress,
    ) -> Result<Vec<ComponentAddress>, StateStoreError> {
        let mut components = Vec::new();
        self.with_substates(|id, substate| {
            if let SubstateId::Component(component_address) = id &&
                let Some(component) = substate.substate_value().as_component() &&
                *component.template_address() == template_address
            {
                components.push(*component_address);
            }
        })?;
        Ok(components)
    }

    pub fn get_first_component_of(
        &self,
        template_address: TemplateAddress,
    ) -> Result<Option<ComponentAddress>, StateStoreError> {
        Ok(self
            .get_component_addresses_by_template_address(template_address)?
            .into_iter()
            .next())
    }

    pub fn get_account(&self, account_address: ComponentAddress) -> Result<Account, StateStoreError> {
        let account = self.get_component(account_address)?;
        if *account.template_address() != ACCOUNT_TEMPLATE_ADDRESS {
            return Err(StateStoreError::CustomStr(format!(
                "Component at {account_address} is not an account component"
            )));
        }
        Account::from_value(account.state()).map_err(|e| StateStoreError::CustomStr(e.to_string()))
    }

    pub fn all_accounts(&self) -> Result<HashMap<ComponentAddress, Account>, StateStoreError> {
        let mut accounts = HashMap::new();
        self.with_substates(|id, substate| {
            if let SubstateId::Component(component_address) = id &&
                let Some(component) = substate.substate_value().as_component() &&
                *component.template_address() == ACCOUNT_TEMPLATE_ADDRESS &&
                let Ok(account) = Account::from_value(component.state())
            {
                accounts.insert(*component_address, account);
            }
        })?;
        Ok(accounts)
    }

    pub fn get_vaults_for_account(
        &self,
        account_address: ComponentAddress,
    ) -> Result<HashMap<ResourceAddress, Vault>, StateStoreError> {
        let account = self.get_account(account_address)?;
        let mut vaults = HashMap::with_capacity(account.vaults().len());
        for (resource_addr, vault) in account.vaults() {
            let vault_id = vault.vault_id();
            let vault = self.get_vault(&vault_id)?;
            vaults.insert(*resource_addr, vault);
        }
        Ok(vaults)
    }

    pub fn get_vaults_for_component(
        &self,
        address: ComponentAddress,
    ) -> Result<HashMap<VaultId, Vault>, StateStoreError> {
        let component = self.get_component(address)?;
        let indexed = component
            .body()
            .to_indexed_well_known_types()
            .map_err(|e| StateStoreError::CustomStr(e.to_string()))?;
        let mut vaults = HashMap::with_capacity(indexed.vault_ids().len());
        for id in indexed.vault_ids() {
            let vault = self.get_vault(id)?;
            vaults.insert(*id, vault);
        }
        Ok(vaults)
    }

    pub fn get_resource(&self, resource_address: &ResourceAddress) -> Result<Resource, StateStoreError> {
        let substate = self.get_substate(&SubstateId::Resource(*resource_address))?;
        substate
            .into_substate_value()
            .into_resource()
            .ok_or_else(|| StateStoreError::CustomStr(format!("Substate at {resource_address} is not a resource")))
    }

    pub fn get_all_resources(&self) -> Result<HashMap<ResourceAddress, Resource>, StateStoreError> {
        let mut resources = HashMap::new();
        self.with_substates(|id, substate| {
            if let SubstateId::Resource(resource_address) = id &&
                let Some(resource) = substate.substate_value().as_resource()
            {
                resources.insert(*resource_address, resource.clone());
            }
        })?;
        Ok(resources)
    }

    pub fn get_resources_by_owner(
        &self,
        owner: &RistrettoPublicKeyBytes,
    ) -> Result<Vec<(ResourceAddress, Resource)>, StateStoreError> {
        let mut resources = Vec::new();
        self.with_substates(|id, substate| {
            if let SubstateId::Resource(resource_address) = id &&
                let Some(resource) = substate.substate_value().as_resource() &&
                resource.owner_rule().owned_by_public_key() == Some(owner)
            {
                resources.push((*resource_address, resource.clone()));
            }
        })?;
        Ok(resources)
    }

    pub fn get_vault(&self, vault_id: &VaultId) -> Result<Vault, StateStoreError> {
        let substate = self.get_substate(&SubstateId::Vault(*vault_id))?;
        substate
            .into_substate_value()
            .into_vault()
            .ok_or_else(|| StateStoreError::CustomStr(format!("Substate at {vault_id} is not a vault")))
    }

    pub fn get_utxo(&self, utxo_addr: UtxoAddress) -> Result<Utxo, StateStoreError> {
        let substate = self.get_substate(&SubstateId::Utxo(utxo_addr.clone()))?;
        substate
            .into_substate_value()
            .into_utxo()
            .ok_or_else(|| StateStoreError::CustomStr(format!("Substate at {utxo_addr} is not a UTXO")))
    }

    pub fn get_all_utxos(&self) -> Result<Vec<(UtxoAddress, Utxo)>, StateStoreError> {
        let mut utxos = Vec::new();
        self.with_substates(|id, substate| {
            if let SubstateId::Utxo(utxo_addr) = id &&
                let Some(utxo) = substate.substate_value().as_utxo()
            {
                utxos.push((utxo_addr.clone(), utxo.clone()));
            }
        })?;
        Ok(utxos)
    }

    pub fn get_confidential_output(
        &self,
        addr: ConfidentialOutputAddress,
    ) -> Result<ConfidentialOutput, StateStoreError> {
        let substate = self.get_substate(&SubstateId::ConfidentialOutput(addr.clone()))?;
        substate
            .into_substate_value()
            .into_confidential_output()
            .ok_or_else(|| StateStoreError::CustomStr(format!("Substate at {addr} is not a confidential output")))
    }

    /// Resolves the `OutputBody`s of all confidential commitments held by `vault` by fetching their separate
    /// [`ConfidentialOutput`] substates.
    pub fn get_confidential_output_bodies(&self, vault: &Vault) -> Result<Vec<OutputBody>, StateStoreError> {
        let resource_address = *vault.resource_address();
        let mut bodies = Vec::new();
        for commitment in vault.get_confidential_commitments().into_iter().flatten() {
            let addr = ConfidentialOutputAddress::new(resource_address, *commitment);
            bodies.push(self.get_confidential_output(addr)?.into_output());
        }
        Ok(bodies)
    }

    pub fn inspect_component(&self, component_address: ComponentAddress) -> Result<IndexedValue, StateStoreError> {
        let component = self.get_component(component_address)?;
        IndexedValue::from_value(component.into_state()).map_err(|e| StateStoreError::CustomStr(e.to_string()))
    }

    pub fn count(&self) -> Result<usize, StateStoreError> {
        let count = self.store.count();
        Ok(count)
    }

    pub fn get_substate(&self, id: &SubstateId) -> Result<Substate, StateStoreError> {
        let substate = self.store.get_state(id)?;
        Ok(substate.clone())
    }

    pub fn with_substates<F>(&self, mut f: F) -> Result<(), StateStoreError>
    where F: FnMut(&SubstateId, &Substate) {
        self.store.iter().for_each(|(id, substate)| f(id, substate));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use tari_engine::state_store::StateWriter;
    use tari_engine_types::{
        component::{ComponentBody, ComponentHeader},
        resource_container::ResourceContainer,
        substate::SubstateValue,
    };
    use tari_ootle_common_types::SubstateVersion;
    use tari_template_lib::types::{
        EntityId,
        Metadata,
        ObjectKey,
        ResourceType,
        SubstateOwnerRule,
        UtxoId,
        access_rules::{ComponentAccessRules, ResourceAccessRules},
        crypto::PedersenCommitmentBytes,
    };

    use super::*;

    #[test]
    fn typed_accessors_return_errors_instead_of_panicking_on_variant_mismatch() {
        let mut store = MemoryStateStore::new();
        let dummy_resource = Resource::new(
            ResourceType::Fungible,
            SubstateOwnerRule::None,
            ResourceAccessRules::deny_all(),
            Metadata::new(),
            None,
            None,
            0,
            false,
        );
        let dummy_component = Component {
            header: ComponentHeader {
                template_address: ACCOUNT_TEMPLATE_ADDRESS,
                owner_rule: SubstateOwnerRule::None,
                access_rules: ComponentAccessRules::new(),
                entity_id: EntityId::default(),
                upgrade_rule: Default::default(),
                rules_updater: None,
            },
            body: ComponentBody {
                state: tari_bor::Value::Null,
            },
        };
        let comp_addr = ComponentAddress::new(ObjectKey::from_array([1u8; ObjectKey::LENGTH]));
        let resx_addr = ResourceAddress::new(ObjectKey::from_array([2u8; ObjectKey::LENGTH]));
        let vault_id = VaultId::new(ObjectKey::from_array([3u8; ObjectKey::LENGTH]));
        let utxo_addr = UtxoAddress::new(resx_addr, UtxoId::from_array([4u8; 32]));
        let conf_addr = ConfidentialOutputAddress::new(resx_addr, PedersenCommitmentBytes::from([5u8; 32]));

        store
            .set_state(
                SubstateId::Component(comp_addr),
                Substate::new(
                    SubstateVersion::ZERO,
                    SubstateValue::Resource(Box::new(dummy_resource.clone())),
                ),
            )
            .unwrap();
        store
            .set_state(
                SubstateId::Resource(resx_addr),
                Substate::new(SubstateVersion::ZERO, SubstateValue::Component(dummy_component)),
            )
            .unwrap();
        store
            .set_state(
                SubstateId::Vault(vault_id),
                Substate::new(
                    SubstateVersion::ZERO,
                    SubstateValue::Resource(Box::new(dummy_resource.clone())),
                ),
            )
            .unwrap();
        store
            .set_state(
                SubstateId::Utxo(utxo_addr.clone()),
                Substate::new(
                    SubstateVersion::ZERO,
                    SubstateValue::Vault(Vault::new(ResourceContainer::public_fungible(resx_addr, 0u64))),
                ),
            )
            .unwrap();
        store
            .set_state(
                SubstateId::ConfidentialOutput(conf_addr.clone()),
                Substate::new(SubstateVersion::ZERO, SubstateValue::Resource(Box::new(dummy_resource))),
            )
            .unwrap();

        let ro = ReadOnlyStateStore::new(&store);
        assert!(ro.get_component(comp_addr).is_err());
        assert!(ro.get_resource(&resx_addr).is_err());
        assert!(ro.get_vault(&vault_id).is_err());
        assert!(ro.get_utxo(utxo_addr).is_err());
        assert!(ro.get_confidential_output(conf_addr).is_err());
        assert!(ro.get_all_resources().unwrap().is_empty());
        assert!(ro.get_all_utxos().unwrap().is_empty());
    }
}
