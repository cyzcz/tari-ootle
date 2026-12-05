//   Copyright 2023 The Tari Project
//   SPDX-License-Identifier: BSD-3-Clause

use std::{
    fmt::{Debug, Formatter},
    hash::Hash,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

#[derive(Clone)]
pub struct ConcurrentMapSemaphore<K: Hash + Eq> {
    map: Arc<dashmap::DashMap<K, Arc<Mutex<()>>>>,
    global: Arc<std_semaphore::Semaphore>,
}

impl<K: Hash + Eq + Clone> ConcurrentMapSemaphore<K> {
    pub fn new(max_global_access: isize) -> Self {
        assert!(
            max_global_access > 0,
            "ConcurrentMapSemaphore max_global_access must be positive, got {max_global_access}"
        );
        Self {
            map: Arc::new(dashmap::DashMap::new()),
            global: Arc::new(std_semaphore::Semaphore::new(max_global_access)),
        }
    }

    pub fn acquire(&self, key: K) -> ConcurrentMapSemaphoreGuard<'_, K> {
        let map_mutex = self
            .map
            .entry(key.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        ConcurrentMapSemaphoreGuard {
            global: &self.global,
            map: self.map.clone(),
            map_mutex,
            key,
        }
    }
}

impl<K: Hash + Eq> Debug for ConcurrentMapSemaphore<K> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CMapSemaphore")
            .field("map", &self.map.len())
            .field("global", &"...")
            .finish()
    }
}

pub struct ConcurrentMapSemaphoreGuard<'a, K: Hash + Eq> {
    global: &'a std_semaphore::Semaphore,
    map: Arc<dashmap::DashMap<K, Arc<Mutex<()>>>>,
    map_mutex: Arc<Mutex<()>>,
    key: K,
}

pub struct ConcurrentMapKeyGuard<'a> {
    _key_guard: MutexGuard<'a, ()>,
    global: &'a std_semaphore::Semaphore,
}

impl<'a> ConcurrentMapKeyGuard<'a> {
    pub fn acquire_global(&self) -> std_semaphore::SemaphoreGuard<'a> {
        self.global.access()
    }
}

pub struct ConcurrentMapAccessGuard<'a> {
    // Declared first so the global permit is released before waking queued waiters on the same key.
    _global_access: std_semaphore::SemaphoreGuard<'a>,
    _key_guard: MutexGuard<'a, ()>,
}

impl<K: Hash + Eq> ConcurrentMapSemaphoreGuard<'_, K> {
    pub fn lock_key(&self) -> ConcurrentMapKeyGuard<'_> {
        // The mutex guards `()`, so a panic under it leaves nothing half-written and the next
        // caller can take it. Propagating the poison instead would turn one panicking load into a
        // panic for every later caller of that key.
        let key_guard = self.map_mutex.lock().unwrap_or_else(PoisonError::into_inner);
        ConcurrentMapKeyGuard {
            _key_guard: key_guard,
            global: self.global,
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn access(&self) -> ConcurrentMapAccessGuard<'_> {
        // Lock the per-key mutex before acquiring a global permit so coalesced waiters on one key
        // never consume global permits while sleeping on that key's leader.
        let key_guard = self.map_mutex.lock().unwrap_or_else(PoisonError::into_inner);
        let global_access = self.global.access();
        ConcurrentMapAccessGuard {
            _global_access: global_access,
            _key_guard: key_guard,
        }
    }
}

impl<K: Hash + Eq> Drop for ConcurrentMapSemaphoreGuard<'_, K> {
    fn drop(&mut self) {
        // The entry must outlive every guard that took a reference to it, so that a thread arriving
        // later contends on the same mutex as the waiters already queued on it. Two references are
        // the map's own and this guard's; `remove_if` holds the shard lock across the count and the
        // removal, which is the same lock `acquire` takes to create an entry.
        self.map.remove_if(&self.key, |_, mutex| Arc::strong_count(mutex) == 2);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A guard released while another still holds the key must leave the entry behind. Otherwise a
    /// thread arriving next creates a second mutex and enters the critical section alongside the
    /// guard already in it.
    #[test]
    fn an_entry_outlives_every_guard_but_the_last() {
        let sem = ConcurrentMapSemaphore::new(10);
        let first = sem.acquire(1);
        let second = sem.acquire(1);

        drop(first);

        let entry = sem.map.get(&1).expect("a guard still holds this key");
        assert!(
            Arc::ptr_eq(entry.value(), &second.map_mutex),
            "the surviving guard and the next arrival must contend on one mutex",
        );
        drop(entry);

        drop(second);
        assert!(sem.map.is_empty(), "the last guard leaves no entry behind");
    }

    /// Two keys are independent, so releasing one says nothing about the other.
    #[test]
    fn releasing_one_key_leaves_another_alone() {
        let sem = ConcurrentMapSemaphore::new(10);
        let first = sem.acquire(1);
        let second = sem.acquire(2);

        drop(first);

        assert!(!sem.map.contains_key(&1));
        assert!(sem.map.contains_key(&2));
        drop(second);
        assert!(sem.map.is_empty());
    }

    /// The critical section admits one holder at a time.
    #[test]
    fn one_key_admits_one_holder() {
        let sem = ConcurrentMapSemaphore::new(10);
        let guard = sem.acquire(1);
        let _access = guard.access();

        let other = sem.acquire(1);
        assert!(
            other.map_mutex.try_lock().is_err(),
            "a second holder must wait on the mutex the first took",
        );
    }

    #[test]
    #[should_panic(expected = "max_global_access")]
    fn non_positive_global_limit_is_rejected() {
        let _sem = ConcurrentMapSemaphore::<u32>::new(0);
    }

    #[test]
    fn coalesced_waiters_on_one_key_do_not_starve_other_keys() {
        use std::{sync::mpsc, thread, time::Duration};

        let sem = ConcurrentMapSemaphore::new(2);
        let leader = sem.acquire(1u32);
        let leader_access = leader.access();

        let (queued_tx, queued_rx) = mpsc::channel();
        let (follower_done_tx, follower_done_rx) = mpsc::channel();
        let sem_follower = sem.clone();
        let follower = thread::spawn(move || {
            let guard = sem_follower.acquire(1u32);
            queued_tx.send(()).unwrap();
            let _access = guard.access();
            follower_done_tx.send(()).unwrap();
        });

        // Wait until the follower has acquired the entry for key 1 (or blocked trying).
        let _ = queued_rx.recv_timeout(Duration::from_millis(100));
        thread::sleep(Duration::from_millis(20));

        // Key 2 is independent and only 1 active load (key 1's leader) is running under limit=2.
        let (other_tx, other_rx) = mpsc::channel();
        let sem_other = sem.clone();
        let other = thread::spawn(move || {
            let guard = sem_other.acquire(2u32);
            let _access = guard.access();
            other_tx.send(()).unwrap();
        });

        let other_res = other_rx.recv_timeout(Duration::from_millis(300));
        drop(leader_access);
        drop(leader);
        follower_done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        follower.join().unwrap();
        other.join().unwrap();

        assert!(
            other_res.is_ok(),
            "a coalesced waiter on key 1 starved an independent key 2 from acquiring the second global permit"
        );
    }
}
