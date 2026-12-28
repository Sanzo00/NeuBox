//! Priority/CPU/disjoint arbitration while a queue head is blocked.

use crate::model::{Card, PendingRow, RequestRef};
use crate::selection::select_devices;

/// Whether `request` can be satisfied from the supplied free cards.
///
/// Explicit ids all have to be free; automatic requests need at most the
/// number of free cards (`device_num <= 0` is CPU-only and fits).
pub fn is_schedulable(request: RequestRef<'_>, free_mask: &[bool], free_len: usize) -> bool {
    if !request.device_ids.is_empty() {
        request
            .device_ids
            .iter()
            .all(|device| free_mask[*device as usize])
    } else {
        let len = i64::try_from(free_len).unwrap_or(i64::MAX);
        request.device_num <= len
    }
}

/// Pick the first CPU-only schedulable row starting at `start`.
pub fn pick_cpu_later(
    rows: &[PendingRow<'_>],
    start: usize,
    free_mask: &[bool],
    free_len: usize,
) -> Option<usize> {
    for (index, row) in rows.iter().enumerate().skip(start) {
        if !is_schedulable(row.request, free_mask, free_len) {
            continue;
        }
        if row.request.device_ids.is_empty() && row.request.device_num <= 0 {
            return Some(index);
        }
    }
    None
}

/// Admission for later high/normal rows while the high head is blocked.
///
/// `rows[..high_count]` is the high bucket and `rows[high_count..]` is the
/// normal bucket.  Returns the chosen row index into `rows`.
pub fn pick_safe_later(
    cards: &[Card],
    rows: &[PendingRow<'_>],
    high_count: usize,
    free_mask: &[bool],
    device_count: usize,
) -> Option<usize> {
    let free_len = cards.len();
    let mut reserved = vec![false; device_count];
    let mut reserved_any = false;
    let mut reserve_all = false;
    for row in &rows[..high_count] {
        let request = row.request;
        for &device in request.device_ids {
            reserved[device as usize] = true;
            reserved_any = true;
        }
        if request.device_num > 0 && request.device_ids.is_empty() {
            reserve_all = true;
        }
    }

    for (index, row) in rows.iter().enumerate().take(high_count).skip(1) {
        let request = row.request;
        if request.device_ids.is_empty() && request.device_num <= 0 {
            return Some(index);
        }
    }

    for (index, row) in rows.iter().enumerate().skip(high_count) {
        let request = row.request;
        if !is_schedulable(request, free_mask, free_len) {
            continue;
        }
        if request.device_ids.is_empty() && request.device_num <= 0 {
            return Some(index);
        }
        if !request.device_ids.is_empty()
            && (reserve_all
                || request
                    .device_ids
                    .iter()
                    .any(|device| reserved[*device as usize]))
        {
            continue;
        }
        if request.device_num > 0 {
            if reserve_all {
                continue;
            }
            if reserved_any {
                let selected = select_devices(&[], request.device_num, cards);
                if selected.iter().any(|device| reserved[*device as usize]) {
                    continue;
                }
            }
        }
        return Some(index);
    }
    None
}

fn request_requires_devices(request: RequestRef<'_>) -> bool {
    !request.device_ids.is_empty() || request.device_num > 0
}

fn fits_mode(
    request: RequestRef<'_>,
    shared: bool,
    exclusive_mask: &[bool],
    shared_mask: &[bool],
) -> bool {
    let mask = if shared { shared_mask } else { exclusive_mask };
    if !request.device_ids.is_empty() {
        request
            .device_ids
            .iter()
            .all(|device| mask.get(*device as usize).copied().unwrap_or(false))
    } else if request.device_num <= 0 {
        true
    } else {
        let len = mask.iter().filter(|value| **value).count();
        request.device_num <= i64::try_from(len).unwrap_or(i64::MAX)
    }
}

fn select_automatic_for_mask(
    cards: &[Card],
    device_num: i64,
    mask: &[bool],
    device_count: usize,
) -> Vec<u32> {
    let allowed: Vec<Card> = cards
        .iter()
        .copied()
        .filter(|card| {
            let index = card.device_id as usize;
            index < device_count && mask.get(index).copied().unwrap_or(false)
        })
        .collect();
    select_devices(&[], device_num, &allowed)
}

/// Mode-aware admission for later high/normal rows while the high head is
/// blocked.  Shared candidates may reuse shared-available cards, but conflicts
/// reserved by exclusive high rows still block them; exclusive candidates can
/// never use shared-reserved cards.
pub fn pick_safe_later_with_modes(
    cards: &[Card],
    rows: &[PendingRow<'_>],
    row_shared: &[bool],
    high_count: usize,
    exclusive_mask: &[bool],
    shared_mask: &[bool],
) -> Option<usize> {
    let max_card = cards
        .iter()
        .map(|card| card.device_id as usize)
        .max()
        .unwrap_or(0)
        .saturating_add(1);
    let device_count = exclusive_mask.len().max(shared_mask.len()).max(max_card);
    let mut reserved_any = vec![false; device_count];
    let mut reserved_exclusive = vec![false; device_count];
    let mut reserve_all = false;
    for (index, row) in rows.iter().enumerate().take(high_count) {
        let row_is_shared = row_shared.get(index).copied().unwrap_or(false);
        let request = row.request;
        for &device in request.device_ids {
            if let Some(slot) = reserved_any.get_mut(device as usize) {
                *slot = true;
            }
            if !row_is_shared && let Some(slot) = reserved_exclusive.get_mut(device as usize) {
                *slot = true;
            }
        }
        if request.device_num > 0 && request.device_ids.is_empty() {
            reserve_all = true;
        }
    }

    for (index, row) in rows.iter().enumerate().take(high_count).skip(1) {
        if !request_requires_devices(row.request) {
            return Some(index);
        }
    }

    for (index, row) in rows.iter().enumerate().skip(high_count) {
        let request = row.request;
        let row_is_shared = row_shared.get(index).copied().unwrap_or(false);
        if !fits_mode(request, row_is_shared, exclusive_mask, shared_mask) {
            continue;
        }
        if !request_requires_devices(request) {
            return Some(index);
        }
        if row_is_shared {
            if !request.device_ids.is_empty() {
                if reserve_all {
                    continue;
                }
                if request
                    .device_ids
                    .iter()
                    .any(|device| reserved_exclusive[*device as usize])
                {
                    continue;
                }
                return Some(index);
            }
            if reserve_all {
                continue;
            }
            let selected =
                select_automatic_for_mask(cards, request.device_num, shared_mask, device_count);
            if selected.is_empty() {
                continue;
            }
            if selected
                .iter()
                .any(|device| reserved_exclusive[*device as usize])
            {
                continue;
            }
            return Some(index);
        }
        if !request.device_ids.is_empty() {
            if reserve_all {
                continue;
            }
            if request
                .device_ids
                .iter()
                .any(|device| reserved_any[*device as usize])
            {
                continue;
            }
            return Some(index);
        }
        if reserve_all {
            continue;
        }
        let selected =
            select_automatic_for_mask(cards, request.device_num, exclusive_mask, device_count);
        if selected.is_empty() {
            continue;
        }
        if selected.iter().any(|device| reserved_any[*device as usize]) {
            continue;
        }
        return Some(index);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn card(device_id: u32, node: Option<i64>, minor: i64) -> Card {
        Card {
            device_id,
            node,
            minor,
        }
    }

    fn row(ids: &[u32], num: i64) -> PendingRow<'static> {
        // Test-only leaks keep borrowed slices simple.
        let ids: &'static [u32] = Box::leak(ids.to_vec().into_boxed_slice());
        PendingRow {
            request: RequestRef {
                device_ids: ids,
                device_num: num,
            },
            timeout: None,
        }
    }

    #[test]
    fn high_reservation_blocks_conflict_but_allows_cpu() {
        let free = [card(1, Some(0), 1)];
        let free_mask = [false, true];
        let rows = [row(&[0, 1], 0), row(&[1], 0), row(&[], 0)];
        assert_eq!(pick_safe_later(&free, &rows, 1, &free_mask, 2), Some(2));
        assert_eq!(pick_cpu_later(&rows, 1, &free_mask, 1), Some(2));
    }

    #[test]
    fn automatic_high_count_reserves_all_cards() {
        let free = [card(1, None, 1), card(2, None, 2)];
        let rows = [row(&[], 4), row(&[], 1)];
        let free_mask = [false, true, true];
        assert_eq!(pick_safe_later(&free, &rows, 1, &free_mask, 3), None);
    }

    #[test]
    fn automatic_normal_uses_deterministic_disjoint_prefix() {
        let free = [card(1, None, 1), card(2, None, 2)];
        let rows = [row(&[0, 2], 0), row(&[], 1)];
        let free_mask = [false, true, true];
        assert_eq!(pick_safe_later(&free, &rows, 1, &free_mask, 3), Some(1));
        let blocking = [card(2, Some(0), 2), card(1, Some(1), 1)];
        let blocked_rows = [row(&[2], 0), row(&[], 1)];
        assert_eq!(
            pick_safe_later(&blocking, &blocked_rows, 1, &free_mask, 3),
            None
        );
    }

    #[test]
    fn later_high_cpu_runs_before_normal_entries() {
        let rows = [row(&[0], 0), row(&[], 0), row(&[], 0)];
        assert_eq!(pick_safe_later(&[], &rows, 2, &[false], 1), Some(1));
    }

    #[test]
    fn cpu_later_respects_schedulability_and_cpu_only() {
        let free_mask = [false, true];
        let pairs = [row(&[0], 0), row(&[1], 0), row(&[], 0)];
        assert_eq!(pick_cpu_later(&pairs, 0, &free_mask, 1), Some(2));
        assert!(is_schedulable(
            RequestRef {
                device_ids: &[],
                device_num: 0,
            },
            &[],
            0
        ));
    }
}
