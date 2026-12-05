//   Copyright 2026 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

use tari_engine::{
    template::{LoadedTemplate, TemplateLoaderError},
    types::hashing::hash_template_code,
    wasm::WasmModule,
};
use tari_template_lib_types::{Hash32, TemplateAddress};

use crate::{
    cmap_semaphore::ConcurrentMapSemaphore,
    memory_cache::{CODE_SIZE_TO_RESIDENT_BYTES_FACTOR, CONCURRENT_ACCESS_LIMIT},
};

/// Compiled templates published in uncommitted blocks.
///
/// Held apart from the [`MemoryCacheTemplateProvider`](crate::MemoryCacheTemplateProvider) chain, whose layers serve
/// a hit without asking whether the template exists and so may only ever hold what committed state served. A
/// template published in a block that is later orphaned exists on no chain, so a caller loads from here only once
/// the chain it executes on is known to publish the address. Entries are keyed by both `(address, binary_hash)` so
/// distinct or corrupted WASM payloads at the same address never serve a mismatched module.
#[derive(Clone)]
pub struct UncommittedTemplateCache {
    cache: mini_moka::sync::Cache<(TemplateAddress, Hash32), LoadedTemplate>,
    /// Admits one compile per `(address, binary_hash)` at a time, so concurrent first loads compile once.
    cmap_semaphore: ConcurrentMapSemaphore<(TemplateAddress, Hash32)>,
}

impl UncommittedTemplateCache {
    pub fn new(max_resident_bytes: u64) -> Self {
        let cache = mini_moka::sync::Cache::builder()
            .weigher(|_, t: &LoadedTemplate| {
                let est = t.code_size().saturating_mul(CODE_SIZE_TO_RESIDENT_BYTES_FACTOR);
                u32::try_from(est).unwrap_or(u32::MAX).max(1)
            })
            .max_capacity(max_resident_bytes)
            .build();
        Self {
            cache,
            cmap_semaphore: ConcurrentMapSemaphore::new(CONCURRENT_ACCESS_LIMIT),
        }
    }

    /// The compiled template published at `address` with `binary`, compiling it on a miss.
    pub fn load(&self, address: TemplateAddress, binary: &[u8]) -> Result<LoadedTemplate, TemplateLoaderError> {
        let key = (address, hash_template_code(binary));
        if let Some(loaded) = self.cache.get(&key) {
            return Ok(loaded);
        }
        let guard = self.cmap_semaphore.acquire(key);
        let key_guard = guard.lock_key();
        // A load that held the key before this one may have filled the cache.
        if let Some(loaded) = self.cache.get(&key) {
            return Ok(loaded);
        }
        let _global_access = key_guard.acquire_global();
        let loaded = WasmModule::load(binary)?;
        self.cache.insert(key, loaded.clone());
        Ok(loaded)
    }
}

impl std::fmt::Debug for UncommittedTemplateCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UncommittedTemplateCache")
            .field("entry_count", &self.cache.entry_count())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use tari_template_builtin::{ACCOUNT_TEMPLATE_ADDRESS, XTR_FAUCET_TEMPLATE_ADDRESS, get_template_builtin};

    use super::*;

    #[test]
    fn load_keys_cached_entries_by_binary_contents_as_well_as_address() {
        let cache = UncommittedTemplateCache::new(64 * 1024 * 1024);
        let addr = TemplateAddress::from_array([0x42; 32]);
        let account_code = get_template_builtin(&ACCOUNT_TEMPLATE_ADDRESS);
        let faucet_code = get_template_builtin(&XTR_FAUCET_TEMPLATE_ADDRESS);

        let loaded_account = cache.load(addr, account_code).unwrap();
        assert_eq!(loaded_account.template_name(), "Account");

        // Supplying a different WASM binary at the same address must compile and return that binary,
        // rather than silently returning the previously cached module.
        let loaded_faucet = cache.load(addr, faucet_code).unwrap();
        assert_eq!(loaded_faucet.template_name(), "XtrFaucet");

        // Invalid WASM bytes at an already-cached address must still fail validation.
        assert!(cache.load(addr, b"not valid wasm").is_err());
    }
}
