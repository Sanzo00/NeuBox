//! Bounded trial-window policy for blocked FIFO heads.

use std::cmp::Ordering;

use crate::model::{PendingRow, RequestRef, RunningRow, WindowDecision, WindowMode};

/// Numeric slack used when comparing planning deadlines.
pub const EPS: f64 = 1e-9;

/// Window policy configuration.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct WindowConfig {
    pub initial: f64,
    pub maximum: f64,
    pub growth: f64,
    pub margin: f64,
}

impl Default for WindowConfig {
    fn default() -> Self {
        Self {
            initial: 300.0,
            maximum: 1200.0,
            growth: 1.5,
            margin: 30.0,
        }
    }
}

/// Ephemeral per-head window state; Python resets it by head key.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowState {
    pub width: f64,
    pub deadline: Option<f64>,
    pub draining: bool,
    pub mode: Option<WindowMode>,
    pub growth_count: i64,
    pub max_width_seen: f64,
}

impl Default for WindowState {
    fn default() -> Self {
        Self {
            width: 0.0,
            deadline: None,
            draining: false,
            mode: None,
            growth_count: 0,
            max_width_seen: 0.0,
        }
    }
}

/// Compute per-mode availability masks from the physical free mask and the
/// running rows.  Exclusive work only sees physical cards free of every
/// running or external allocation.  Shared work may also reuse cards currently
/// occupied by other shared tasks, but never cards held by exclusive work.
pub fn availability_masks(
    free_mask: &[bool],
    running: &[RunningRow<'_>],
    running_shared: &[bool],
) -> (Vec<bool>, Vec<bool>) {
    let mut exclusive = free_mask.to_vec();
    let mut shared = free_mask.to_vec();
    for (index, item) in running.iter().enumerate() {
        let item_shared = running_shared.get(index).copied().unwrap_or(false);
        for &device in item.devices {
            let Some(slot_index) = usize::try_from(device).ok() else {
                continue;
            };
            if slot_index >= exclusive.len() {
                continue;
            }
            if item_shared {
                shared[slot_index] = true;
                exclusive[slot_index] = false;
            } else {
                exclusive[slot_index] = false;
                shared[slot_index] = false;
            }
        }
    }
    (exclusive, shared)
}

/// Update per-head state and choose an optional bounded backfill row.
///
/// This compatibility entry point treats every row as exclusive.
#[allow(clippy::too_many_arguments)]
pub fn observe(
    config: &WindowConfig,
    state: &WindowState,
    now: f64,
    pending: &[PendingRow<'_>],
    running: &[RunningRow<'_>],
    free_mask: &[bool],
    free_unique: usize,
    managed_mask: &[bool],
    managed_count: usize,
    head_enqueue_seq: Option<i64>,
) -> (WindowState, WindowDecision) {
    let defaults = vec![false; pending.len().max(running.len())];
    let pending_shared = &defaults[..pending.len()];
    let running_shared = &defaults[..running.len()];
    observe_with_sharing(
        config,
        state,
        now,
        pending,
        running,
        free_mask,
        free_unique,
        managed_mask,
        managed_count,
        head_enqueue_seq,
        pending_shared,
        running_shared,
    )
}

/// Mode-aware observation entry point used by the queue.
///
/// `pending_shared` and `running_shared` are indexed parallel to `pending` and
/// `running`.  Missing entries default to exclusive.
#[allow(clippy::too_many_arguments)]
pub fn observe_with_sharing(
    config: &WindowConfig,
    state: &WindowState,
    now: f64,
    pending: &[PendingRow<'_>],
    running: &[RunningRow<'_>],
    free_mask: &[bool],
    _free_unique: usize,
    managed_mask: &[bool],
    managed_count: usize,
    head_enqueue_seq: Option<i64>,
    pending_shared: &[bool],
    running_shared: &[bool],
) -> (WindowState, WindowDecision) {
    let mut next = state.clone();
    if pending.is_empty() {
        next.width = 0.0;
        next.deadline = None;
        next.draining = false;
        next.mode = None;
        return (next, WindowDecision::default());
    }

    if next.draining {
        return drain_decision(next);
    }

    let (exclusive_mask, shared_mask) = availability_masks(free_mask, running, running_shared);
    let exclusive_len = exclusive_mask.iter().filter(|value| **value).count();
    let shared_len = shared_mask.iter().filter(|value| **value).count();
    let head = pending[0];
    let head_shared = pending_shared.first().copied().unwrap_or(false);
    let head_fits_now = fits_request(
        head.request,
        head_shared,
        &exclusive_mask,
        &shared_mask,
        exclusive_len,
        shared_len,
    );
    let head_blocked = !head_fits_now;
    let head_multi = needs_multiple_cards(head.request);

    let protected = earliest_head_start(
        now,
        head.request,
        head_shared,
        running,
        running_shared,
        &exclusive_mask,
        managed_mask,
        managed_count,
    );

    let overtakers: Vec<usize> = running
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            let later = match (head_enqueue_seq, item.dispatch_seq) {
                (Some(head_seq), Some(dispatch_seq)) => dispatch_seq > head_seq,
                _ => false,
            };
            if !later {
                return None;
            }
            let item_shared = running_shared.get(index).copied().unwrap_or(false);
            if head_shared && item_shared {
                return None;
            }
            Some(index)
        })
        .collect();
    if head_blocked && head_multi && !overtakers.is_empty() {
        let mut baseline = if head_shared {
            shared_mask.clone()
        } else {
            exclusive_mask.clone()
        };
        for index in overtakers {
            for &device in running[index].devices {
                let Some(slot_index) = usize::try_from(device).ok() else {
                    continue;
                };
                if slot_index < baseline.len()
                    && managed_mask.get(slot_index).copied().unwrap_or(false)
                {
                    baseline[slot_index] = true;
                }
            }
        }
        let baseline_len = baseline.iter().filter(|value| **value).count();
        if fits_request(
            head.request,
            head_shared,
            &baseline,
            &baseline,
            baseline_len,
            baseline_len,
        ) {
            let safety_window = if next.mode == Some(WindowMode::Speculative) && next.width > 0.0 {
                next.width
            } else {
                config.initial
            };
            let exceeds_window = match protected {
                None => true,
                Some(expected) => expected - now > safety_window + EPS,
            };
            if exceeds_window {
                return drain_decision(next);
            }
        }
    }

    if let Some(protected) = protected {
        next.mode = Some(WindowMode::Known);
        next.deadline = None;
        for (index, candidate) in pending.iter().enumerate().skip(1) {
            let candidate_shared = pending_shared.get(index).copied().unwrap_or(false);
            if !fits_request(
                candidate.request,
                candidate_shared,
                &exclusive_mask,
                &shared_mask,
                exclusive_len,
                shared_len,
            ) {
                continue;
            }
            let in_budget = candidate
                .timeout
                .is_some_and(|timeout| now + timeout + config.margin <= protected + EPS);
            if requires_devices(candidate.request) {
                if in_budget {
                    return (
                        next.clone(),
                        WindowDecision {
                            dispatch_index: Some(index),
                            mode: Some(WindowMode::Known),
                            protected_time: Some(protected),
                            ..WindowDecision::default()
                        },
                    );
                }
                if head_blocked && head_multi {
                    return drain_decision(next);
                }
                continue;
            }
            if in_budget {
                return (
                    next.clone(),
                    WindowDecision {
                        dispatch_index: Some(index),
                        mode: Some(WindowMode::Known),
                        protected_time: Some(protected),
                        ..WindowDecision::default()
                    },
                );
            }
        }
        return (
            next.clone(),
            WindowDecision {
                mode: Some(WindowMode::Known),
                protected_time: Some(protected),
                ..WindowDecision::default()
            },
        );
    }

    if next.mode != Some(WindowMode::Speculative) || next.deadline.is_none() {
        next.width = config.initial;
        next.deadline = Some(now + next.width);
        next.mode = Some(WindowMode::Speculative);
        next.max_width_seen = next.max_width_seen.max(next.width);
    } else if next.deadline.is_some_and(|deadline| now >= deadline) {
        let previous = next.width;
        next.width = config.maximum.min(previous * config.growth);
        next.deadline = Some(now + next.width);
        if next.width > previous + EPS {
            next.growth_count += 1;
        }
        next.max_width_seen = next.max_width_seen.max(next.width);
    }

    let deadline = next.deadline.unwrap_or(now + next.width);
    for (index, candidate) in pending.iter().enumerate().skip(1) {
        let candidate_shared = pending_shared.get(index).copied().unwrap_or(false);
        if !fits_request(
            candidate.request,
            candidate_shared,
            &exclusive_mask,
            &shared_mask,
            exclusive_len,
            shared_len,
        ) {
            continue;
        }
        let in_budget = candidate
            .timeout
            .is_some_and(|timeout| now + timeout + config.margin <= deadline + EPS);
        if requires_devices(candidate.request) {
            if in_budget {
                return (
                    next.clone(),
                    WindowDecision {
                        dispatch_index: Some(index),
                        mode: Some(WindowMode::Speculative),
                        width: Some(next.width),
                        deadline: next.deadline,
                        ..WindowDecision::default()
                    },
                );
            }
            if head_blocked && head_multi {
                return drain_decision(next);
            }
            continue;
        }
        if in_budget {
            return (
                next.clone(),
                WindowDecision {
                    dispatch_index: Some(index),
                    mode: Some(WindowMode::Speculative),
                    width: Some(next.width),
                    deadline: next.deadline,
                    ..WindowDecision::default()
                },
            );
        }
    }
    (
        next.clone(),
        WindowDecision {
            mode: Some(WindowMode::Speculative),
            width: Some(next.width),
            deadline: next.deadline,
            ..WindowDecision::default()
        },
    )
}

fn drain_decision(mut next: WindowState) -> (WindowState, WindowDecision) {
    let width = next.width;
    let deadline = next.deadline;
    next.draining = true;
    next.mode = Some(WindowMode::Drain);
    (
        next,
        WindowDecision {
            draining: true,
            mode: Some(WindowMode::Drain),
            width: Some(width),
            deadline,
            ..WindowDecision::default()
        },
    )
}

fn is_shared(flags: &[bool], index: usize) -> bool {
    flags.get(index).copied().unwrap_or(false)
}

fn requires_devices(request: RequestRef<'_>) -> bool {
    !request.device_ids.is_empty() || request.device_num > 0
}

fn needs_multiple_cards(request: RequestRef<'_>) -> bool {
    if !request.device_ids.is_empty() {
        request.device_ids.len() >= 2
    } else {
        request.device_num >= 2
    }
}

fn fits_mask(request: RequestRef<'_>, mask: &[bool], len: usize) -> bool {
    if !request.device_ids.is_empty() {
        request
            .device_ids
            .iter()
            .all(|device| mask.get(*device as usize).copied().unwrap_or(false))
    } else if request.device_num <= 0 {
        true
    } else {
        request.device_num <= i64::try_from(len).unwrap_or(i64::MAX)
    }
}

fn fits_request(
    request: RequestRef<'_>,
    shared: bool,
    exclusive_mask: &[bool],
    shared_mask: &[bool],
    exclusive_len: usize,
    shared_len: usize,
) -> bool {
    if shared {
        fits_mask(request, shared_mask, shared_len)
    } else {
        fits_mask(request, exclusive_mask, exclusive_len)
    }
}

fn earliest_head_start(
    now: f64,
    head: RequestRef<'_>,
    head_shared: bool,
    running: &[RunningRow<'_>],
    running_shared: &[bool],
    free_mask: &[bool],
    managed_mask: &[bool],
    managed_count: usize,
) -> Option<f64> {
    if managed_count == 0 {
        return fits_mask(head, managed_mask, 0).then_some(now);
    }

    let len = managed_mask.len();
    let mut permanent = vec![false; len];
    let mut allocated = vec![false; len];
    let mut known: Vec<(f64, Vec<u32>)> = Vec::new();
    for (index, item) in running.iter().enumerate() {
        let item_shared = is_shared(running_shared, index);
        let mut managed_devices = Vec::new();
        for &device in item.devices {
            let index = match usize::try_from(device) {
                Ok(index) if index < len => index,
                _ => continue,
            };
            if managed_mask[index] {
                allocated[index] = true;
                if (!head_shared || !item_shared) && !managed_devices.contains(&device) {
                    managed_devices.push(device);
                }
            }
        }
        if head_shared && item_shared {
            // Shared work may coexist with a shared head immediately.
            continue;
        }
        match item.deadline {
            None => {
                for device in managed_devices {
                    permanent[device as usize] = true;
                }
            }
            Some(deadline) => {
                managed_devices.sort_unstable();
                known.push((deadline, managed_devices));
            }
        }
    }
    for index in 0..len {
        if managed_mask[index] && !free_mask[index] && !allocated[index] {
            permanent[index] = true;
        }
    }

    let mut times = vec![now];
    let mut moments: Vec<f64> = known
        .iter()
        .map(|(deadline, _devices)| *deadline)
        .filter(|deadline| *deadline > now)
        .collect();
    moments.sort_by(|left, right| left.partial_cmp(right).unwrap_or(Ordering::Equal));
    for moment in moments {
        if !times.contains(&moment) {
            times.push(moment);
        }
    }

    for moment in times {
        let mut unavailable = permanent.clone();
        let threshold = moment + EPS;
        for (deadline, devices) in &known {
            if *deadline > threshold {
                for device in devices {
                    unavailable[*device as usize] = true;
                }
            }
        }
        let mut available_count = 0usize;
        for index in 0..len {
            if managed_mask[index] && !unavailable[index] {
                available_count += 1;
            }
        }
        let fits_now = if !head.device_ids.is_empty() {
            head.device_ids.iter().all(|device| {
                let index = match usize::try_from(*device) {
                    Ok(index) if index < len => index,
                    _ => return false,
                };
                managed_mask[index] && !unavailable[index]
            })
        } else if head.device_num <= 0 {
            true
        } else {
            head.device_num <= i64::try_from(available_count).unwrap_or(i64::MAX)
        };
        if fits_now {
            return Some(moment);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const MANAGED: [u32; 5] = [0, 1, 2, 3, 4];

    fn config() -> WindowConfig {
        WindowConfig {
            initial: 5.0,
            maximum: 20.0,
            growth: 1.5,
            margin: 0.0,
        }
    }

    fn row(ids: &[u32], num: i64, timeout: Option<f64>) -> PendingRow<'static> {
        let ids: &'static [u32] = Box::leak(ids.to_vec().into_boxed_slice());
        PendingRow {
            request: RequestRef {
                device_ids: ids,
                device_num: num,
            },
            timeout,
        }
    }

    fn running(
        devices: &[u32],
        deadline: Option<f64>,
        dispatch_seq: Option<i64>,
    ) -> RunningRow<'static> {
        let devices: &'static [u32] = Box::leak(devices.to_vec().into_boxed_slice());
        RunningRow {
            devices,
            deadline,
            dispatch_seq,
        }
    }

    fn masks(free: &[u32], managed: &[u32], count: usize) -> (Vec<bool>, Vec<bool>) {
        let mut free_mask = vec![false; count];
        for &id in free {
            free_mask[id as usize] = true;
        }
        let mut managed_mask = vec![false; count];
        for &id in managed {
            managed_mask[id as usize] = true;
        }
        (free_mask, managed_mask)
    }

    fn call(
        cfg: &WindowConfig,
        state: &WindowState,
        now: f64,
        pending: &[PendingRow<'_>],
        running: &[RunningRow<'_>],
        free: &[u32],
    ) -> (WindowState, WindowDecision) {
        let managed: Vec<u32> = MANAGED.to_vec();
        let (free_mask, managed_mask) = masks(free, &managed, MANAGED.len());
        let free_unique = free_mask.iter().filter(|value| **value).count();
        observe(
            cfg,
            state,
            now,
            pending,
            running,
            &free_mask,
            free_unique,
            &managed_mask,
            managed.len(),
            None,
        )
    }

    #[test]
    fn known_window_admits_fitting_finite_candidate_without_simulation() {
        let head = row(&[0, 1, 2], 0, None);
        let b8 = row(&[2], 0, Some(8.0));
        let b11 = row(&[2], 0, Some(11.0));
        let bnone = row(&[2], 0, None);
        let run = [running(&[0, 1], Some(10.0), None)];
        let (_, decision) = call(
            &config(),
            &WindowState::default(),
            0.0,
            &[head, b8, b11, bnone],
            &run,
            &[2, 3],
        );
        assert_eq!(decision.dispatch_index, Some(1));
        assert_eq!(decision.mode, Some(WindowMode::Known));
        assert_eq!(decision.protected_time, Some(10.0));
    }

    #[test]
    fn known_window_accounts_for_margin_and_explicit_ids() {
        let cfg = WindowConfig {
            margin: 2.0,
            ..config()
        };
        let (_, decision) = call(
            &cfg,
            &WindowState::default(),
            0.0,
            &[
                row(&[0, 1], 0, None),
                row(&[1], 0, Some(6.0)),
                row(&[1], 0, Some(11.0)),
                row(&[0], 0, Some(2.0)),
            ],
            &[running(&[0], Some(12.0), None)],
            &[1, 2],
        );
        assert_eq!(decision.protected_time, Some(12.0));
        assert_eq!(decision.dispatch_index, Some(1));
    }

    #[test]
    fn unknown_occupancy_opens_speculative_window_for_finite_backfill() {
        let (state, decision) = call(
            &config(),
            &WindowState::default(),
            0.0,
            &[row(&[], 4, None), row(&[], 2, Some(4.0)), row(&[], 1, None)],
            &[running(&[0, 1], None, None)],
            &[2, 3, 4],
        );
        assert_eq!(decision.mode, Some(WindowMode::Speculative));
        assert_eq!(decision.width, Some(5.0));
        assert_eq!(decision.dispatch_index, Some(1));
        assert_eq!(state.width, 5.0);
    }

    #[test]
    fn window_grows_only_at_expiry_and_caps_without_sliding() {
        let cfg = config();
        let head = row(&[], 4, None);
        let run = [running(&[0, 1], None, None)];
        let free = [2, 3, 4];
        let (mut state, decision) = call(
            &cfg,
            &WindowState::default(),
            0.0,
            std::slice::from_ref(&head),
            &run,
            &free,
        );
        assert_eq!(decision.width, Some(5.0));
        assert_eq!(
            call(
                &cfg,
                &state,
                4.95,
                &[head, row(&[], 1, Some(1.0))],
                &run,
                &free
            )
            .1
            .deadline,
            Some(5.0)
        );
        let (next, grown) = call(&cfg, &state, 5.0, &[head], &run, &free);
        state = next;
        assert_eq!(grown.width, Some(7.5));
        assert_eq!(grown.deadline, Some(12.5));
        let (next, _) = call(&cfg, &state, 12.5, &[head], &run, &free);
        state = next;
        assert_eq!(state.width, 11.25);
        let (next, _) = call(&cfg, &state, 23.75, &[head], &run, &free);
        state = next;
        assert_eq!(state.width, 16.875);
        let (next, capped) = call(&cfg, &state, 40.625, &[head], &run, &free);
        state = next;
        assert_eq!(capped.width, Some(20.0));
        assert_eq!(capped.deadline, Some(60.625));
        let (final_state, _) = call(&cfg, &state, 80.0, &[head], &run, &free);
        assert_eq!(final_state.growth_count, 4);
    }

    #[test]
    fn drain_triggers_for_overtaker_and_persists() {
        let head = row(&[0, 1], 0, None);
        let run = [running(&[0], Some(10.0), Some(6))];
        let cfg = config();
        let managed = vec![0, 1];
        let (free_mask, managed_mask) = masks(&[1], &managed, 2);
        let (state, decision) = observe(
            &cfg,
            &WindowState::default(),
            0.0,
            &[head, row(&[1], 0, Some(1.0))],
            &run,
            &free_mask,
            1,
            &managed_mask,
            2,
            Some(5),
        );
        assert!(decision.draining);
        let (_, persisted) = observe(
            &cfg,
            &state,
            1.0,
            &[head],
            &run,
            &free_mask,
            1,
            &managed_mask,
            2,
            Some(5),
        );
        assert!(persisted.draining);
        let reset_state = WindowState {
            width: 0.0,
            deadline: None,
            draining: false,
            mode: None,
            growth_count: state.growth_count,
            max_width_seen: state.max_width_seen,
        };
        let (_, reset) = observe(
            &cfg,
            &reset_state,
            2.0,
            &[row(&[1], 0, None)],
            &[],
            &free_mask,
            1,
            &managed_mask,
            2,
            None,
        );
        assert!(!reset.draining);
    }

    #[test]
    fn multi_card_head_budget_threshold_dispatches_inside_and_drains_outside() {
        let cfg = config();
        let head = row(&[], 2, None);
        let run = [running(&[0], None, None)];
        let (_state, inside) = call(
            &cfg,
            &WindowState::default(),
            0.0,
            &[head, row(&[1], 0, Some(5.0))],
            &run,
            &[1],
        );
        assert!(!inside.draining);
        assert_eq!(inside.dispatch_index, Some(1));
        assert_eq!(inside.mode, Some(WindowMode::Speculative));

        let (state, outside) = call(
            &cfg,
            &WindowState::default(),
            0.0,
            &[head, row(&[1], 0, Some(5.5))],
            &run,
            &[1],
        );
        assert!(outside.draining);
        assert_eq!(outside.dispatch_index, None);
        assert_eq!(outside.mode, Some(WindowMode::Drain));
        let (_, persisted) = call(
            &cfg,
            &state,
            1.0,
            &[head, row(&[1], 0, Some(1.0))],
            &run,
            &[1],
        );
        assert!(persisted.draining);
        assert_eq!(persisted.dispatch_index, None);
    }

    #[test]
    fn shared_head_coexists_with_running_shared_but_exclusive_head_waits() {
        let cfg = config();
        let managed = vec![0, 1];
        let (free_mask, managed_mask) = masks(&[1], &managed, 2);
        let run = [running(&[0], Some(10.0), None)];
        let running_shared = [true];
        let head = row(&[0], 0, None);

        let (_, shared_decision) = observe_with_sharing(
            &cfg,
            &WindowState::default(),
            0.0,
            &[row(&[0], 0, None)],
            &run,
            &free_mask,
            1,
            &managed_mask,
            2,
            None,
            &[true],
            &running_shared,
        );
        assert_eq!(shared_decision.protected_time, Some(0.0));
        assert!(!shared_decision.draining);

        let (_, exclusive_decision) = observe_with_sharing(
            &cfg,
            &WindowState::default(),
            0.0,
            &[head],
            &run,
            &free_mask,
            1,
            &managed_mask,
            2,
            None,
            &[false],
            &running_shared,
        );
        assert_eq!(exclusive_decision.protected_time, Some(10.0));
        assert!(!exclusive_decision.draining);
    }

    #[test]
    fn empty_managed_set_with_explicit_head_does_not_panic() {
        let cfg = config();
        let head = row(&[0, 1], 0, None);
        let managed_mask = vec![false; 2];
        let free_mask = vec![false; 2];
        let (state, decision) = observe(
            &cfg,
            &WindowState::default(),
            0.0,
            &[head],
            &[],
            &free_mask,
            0,
            &managed_mask,
            0,
            None,
        );
        assert_eq!(decision.mode, Some(WindowMode::Speculative));
        assert_eq!(decision.dispatch_index, None);
        assert_eq!(state.width, 5.0);
    }

    #[test]
    fn preexisting_job_is_not_an_overtaker_and_empty_resets_state() {
        let cfg = config();
        let managed = vec![0, 1];
        let (free_mask, managed_mask) = masks(&[1], &managed, 2);
        let (_, decision) = observe(
            &cfg,
            &WindowState::default(),
            0.0,
            &[row(&[0, 1], 0, None), row(&[1], 0, Some(4.0))],
            &[running(&[0], None, Some(2))],
            &free_mask,
            1,
            &managed_mask,
            2,
            Some(5),
        );
        assert!(!decision.draining);
        assert_eq!(decision.dispatch_index, Some(1));
        let (state, decision) = observe(
            &cfg,
            &WindowState {
                width: 7.5,
                deadline: Some(12.5),
                draining: true,
                mode: Some(WindowMode::Drain),
                growth_count: 3,
                max_width_seen: 7.5,
            },
            0.0,
            &[],
            &[],
            &free_mask,
            1,
            &managed_mask,
            2,
            None,
        );
        assert_eq!(state.width, 0.0);
        assert!(!state.draining);
        assert_eq!(state.growth_count, 3);
        assert_eq!(decision, WindowDecision::default());
    }
}
