//! Which idle group makes room for a new key, found without looking at every
//! group each time.

use std::{
    collections::{HashSet, VecDeque},
    hash::Hash,
    sync::Arc,
    time::Duration,
};

use tokio::time::Instant;

use super::registry::{Creation, Group, Owner, Peek};
use crate::{ControllerEvent, ControllerState, DynamicKey, engine::Engine};

/// The groups that were idle at the last scan, longest idle first.
///
/// A group that is not listed was in use at the scan, or did not exist yet, so
/// it cannot have been idle for a whole time to live before that much time has
/// passed since the scan. Only then is the next scan worth making, and until
/// then a refusal costs no more than a look at the head of the list.
pub(super) struct Sweep<K> {
    candidates: VecDeque<(Instant, K)>,
    scanned_at: Option<Instant>,
}

impl<K> Default for Sweep<K> {
    fn default() -> Self {
        Self {
            candidates: VecDeque::new(),
            scanned_at: None,
        }
    }
}

impl<K: Clone + Eq + Hash> Sweep<K> {
    /// Whether a scan made now could list a group that the last one did not.
    fn is_stale(&self, now: Instant, time_to_live: Duration) -> bool {
        self.scanned_at
            .is_none_or(|at| now.saturating_duration_since(at) >= time_to_live)
    }

    /// Replaces the list with the groups a scan found idle, each with the
    /// moment it became idle.
    fn relist(&mut self, now: Instant, mut idle: Vec<(Instant, K)>) {
        idle.sort_by_key(|&(since, _)| since);
        self.candidates = idle.into();
        self.scanned_at = Some(now);
    }

    /// The listed group that has been idle longest, if that is at least the
    /// time to live, `claimed` does not hold it and `still_idle` agrees. A
    /// group that `still_idle` turns down has had work since the scan: it
    /// leaves the list. The group that is returned stays listed.
    fn first(
        &mut self,
        now: Instant,
        time_to_live: Duration,
        claimed: &HashSet<K>,
        mut still_idle: impl FnMut(&K) -> bool,
    ) -> Option<K> {
        let mut at = 0;
        while let Some((since, key)) = self.candidates.get(at) {
            if now.saturating_duration_since(*since) < time_to_live {
                return None;
            }
            if claimed.contains(key) {
                at += 1;
            } else if still_idle(key) {
                return Some(key.clone());
            } else {
                self.candidates.remove(at);
            }
        }
        None
    }

    fn forget(&mut self, key: &K) {
        if let Some(at) = self.candidates.iter().position(|(_, each)| each == key) {
            self.candidates.remove(at);
        }
    }

    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }
}

impl<K: DynamicKey> Owner<K> {
    /// The group that would make room now: the one idle longest, if that is at
    /// least the time to live and no group being created counts on its place
    /// already. Nothing is removed.
    pub(super) fn evictable(&self, creation: &mut Creation<K>, now: Instant) -> Option<K> {
        let time_to_live = self.config.idle_time_to_live;
        let still_idle = |key: &K| {
            let since = self
                .engine_of(key)
                .and_then(|engine| engine.idle_since(now));
            since.is_some_and(|since| now.saturating_duration_since(since) >= time_to_live)
        };
        let Creation { sweep, claimed, .. } = creation;
        if let Some(key) = sweep.first(now, time_to_live, claimed, still_idle) {
            return Some(key);
        }
        if !sweep.is_stale(now, time_to_live) {
            return None;
        }
        sweep.relist(now, self.idle_groups(now));
        sweep.first(now, time_to_live, claimed, still_idle)
    }

    /// Every group that holds no job now, with the moment it became idle.
    ///
    /// The groups are copied out under the lookup lock, which other lookups
    /// share, and each child is asked after that lock is released: a
    /// submission for a key that has a group does not wait for the scan.
    fn idle_groups(&self, now: Instant) -> Vec<(Instant, K)> {
        let groups: Vec<(K, Arc<Engine>)> = {
            let live = self.live();
            let groups = live.groups.iter();
            groups
                .map(|(key, group)| (key.clone(), Arc::clone(&group.engine)))
                .collect()
        };
        let idle = groups.into_iter();
        idle.filter_map(|(key, engine)| Some((engine.idle_since(now)?, key)))
            .collect()
    }

    /// Removes the group that has been idle longest, if that is at least the
    /// time to live. The group is returned to be dropped outside the locks.
    pub(super) fn evict_one(&self, creation: &mut Creation<K>, now: Instant) -> Option<Group> {
        let time_to_live = self.config.idle_time_to_live;
        loop {
            let key = self.evictable(creation, now)?;
            creation.sweep.forget(&key);
            // The engine decides, under its own lock: work may have arrived
            // since the look, and none can arrive once it has retired. The
            // group leaves the lookups in the same step, so no submission
            // finds a retired child twice.
            let retired = {
                let mut live = self.live_mut();
                let group = live.groups.get(&key);
                let idle_for =
                    group.and_then(|group| group.engine.retire_if_idle(now, time_to_live));
                idle_for.and_then(|idle_for| Some((live.groups.remove(&key)?, idle_for)))
            };
            let Some((group, idle_for)) = retired else {
                continue;
            };
            match group.concurrency {
                Some(concurrency) => {
                    creation.rate_slots = creation.rate_slots.saturating_sub(concurrency as u128);
                }
                None => creation.throughput_groups = creation.throughput_groups.saturating_sub(1),
            }
            creation.evictions += 1;
            let config = &self.config;
            config.hub.push(|| ControllerEvent::GroupEvicted {
                controller_id: Arc::clone(&config.name),
                occurred_at: now,
                group: group.label.to_string(),
                idle_for,
            });
            return Some(group);
        }
    }

    /// Whether `key` has a child, or could get one now. Creates and evicts
    /// nothing.
    pub(super) fn peek(&self, key: &K) -> Peek {
        match self.find(key) {
            Some(Ok(engine)) => return Peek::Live(engine),
            Some(Err(_)) => return Peek::NoRoom,
            None => {}
        }
        let now = self.config.clock.now();
        let mut creation = self.creation();
        let groups = {
            let live = self.live();
            let open = matches!(
                live.phase,
                ControllerState::Created | ControllerState::Running
            );
            if !open {
                return Peek::NoRoom;
            }
            if let Some(group) = live.groups.get(key) {
                return Peek::Live(Arc::clone(&group.engine));
            }
            live.groups.len()
        };
        let room = creation.used(groups) < self.config.max_active_groups
            || self.evictable(&mut creation, now).is_some();
        if room { Peek::Room } else { Peek::NoRoom }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TTL: Duration = Duration::from_secs(60);

    fn listed(sweep: &Sweep<&'static str>) -> Vec<&'static str> {
        sweep.candidates.iter().map(|&(_, key)| key).collect()
    }

    // DGC-016, and the choice for DGC-029: the group idle longest is offered
    // first, and only once it has been idle for the time to live
    #[test]
    fn the_longest_idle_group_comes_first() {
        let start = Instant::now();
        let mut sweep = Sweep::default();
        let idle = vec![(start + TTL / 2, "later"), (start, "first")];
        sweep.relist(start + TTL / 2, idle);
        let nobody = HashSet::new();

        let early = sweep.first(start + TTL / 2, TTL, &nobody, |_| true);
        assert_eq!(early, None, "nothing has been idle for long enough");
        let due = sweep.first(start + TTL, TTL, &nobody, |_| true);
        assert_eq!(due, Some("first"));
        assert_eq!(listed(&sweep), ["first", "later"], "a look removes nothing");
    }

    // DGC-017: a group that one newcomer counts on is not offered to the next,
    // and is offered again when the first gives it up
    #[test]
    fn a_claimed_group_is_passed_over_and_stays_listed() {
        let start = Instant::now();
        let mut sweep = Sweep::default();
        sweep.relist(start, vec![(start, "a"), (start, "b")]);
        let now = start + TTL;

        let claimed = HashSet::from(["a"]);
        assert_eq!(sweep.first(now, TTL, &claimed, |_| true), Some("b"));
        let both = HashSet::from(["a", "b"]);
        assert_eq!(sweep.first(now, TTL, &both, |_| true), None);
        assert_eq!(sweep.first(now, TTL, &HashSet::new(), |_| true), Some("a"));
    }

    // DGC-012: a listed group that has had work since the scan leaves the list,
    // and the next one is offered
    #[test]
    fn a_group_that_had_work_leaves_the_list() {
        let start = Instant::now();
        let mut sweep = Sweep::default();
        sweep.relist(start, vec![(start, "busy"), (start, "idle")]);
        let nobody = HashSet::new();

        let found = sweep.first(start + TTL, TTL, &nobody, |key| *key == "idle");
        assert_eq!(found, Some("idle"));
        assert_eq!(listed(&sweep), ["idle"]);
        sweep.forget(&"idle");
        assert_eq!(sweep.first(start + TTL, TTL, &nobody, |_| true), None);
    }

    // D-121: a refusal does not scan again before a group that was in use at
    // the last scan can have been idle for the time to live
    #[test]
    fn the_next_scan_waits_for_a_time_to_live() {
        let start = Instant::now();
        let mut sweep = Sweep::<&'static str>::default();
        assert!(sweep.is_stale(start, TTL), "never scanned");
        sweep.relist(start, Vec::new());
        assert!(!sweep.is_stale(start + TTL - Duration::from_nanos(1), TTL));
        assert!(sweep.is_stale(start + TTL, TTL));
        sweep.clear();
        assert!(sweep.is_stale(start, TTL));
    }
}
