//! Pure planning rules for the CI metrics sync.
//!
//! The sync is level-triggered: each run compares the coverage it wants with
//! the stored per-day state and works off the difference. These functions
//! hold every ordering, freshness, settling and finality decision so they can
//! be tested without network or database access.

use std::collections::BTreeMap;

use chrono::{DateTime, Days, NaiveDate, TimeDelta, Utc};

/// Re-list a day younger than [`FINAL_AFTER_DAYS`] when its last listing is
/// older than this. Shorter than the hourly schedule, so every sync re-lists.
const RELIST_INTERVAL: TimeDelta = TimeDelta::minutes(50);
/// Days after which no run of a day can change: GitHub's 30-day re-run window
/// and 35-day maximum run lifetime have both passed.
pub(super) const FINAL_AFTER_DAYS: u64 = 35;
/// GitHub log and artifact retention for this repository.
pub(super) const ARTIFACT_RETENTION_DAYS: u64 = 90;
/// Non-final days this close to artifact expiry are synced first.
const EXPIRY_WARNING_DAYS: u64 = 10;
/// Recent days whose jobs are re-fetched in full once per [`REFETCH_INTERVAL`].
const REFETCH_WINDOW_DAYS: u64 = 7;
/// Interval of the full job re-fetch for recent days.
const REFETCH_INTERVAL: TimeDelta = TimeDelta::hours(24);
/// A run's details count as settled only when fetched this long after its
/// last update, which absorbs GitHub's eventual consistency.
pub(super) const SETTLE_MARGIN: TimeDelta = TimeDelta::hours(2);
/// First backoff after a failed day.
const BASE_BACKOFF: TimeDelta = TimeDelta::minutes(5);
/// Longest backoff after repeated failures of one day.
const MAX_BACKOFF: TimeDelta = TimeDelta::hours(24);

/// Stored sync state of one UTC day.
#[derive(Clone, Debug, Default)]
pub(super) struct DayState {
    pub(super) listed_at: Option<DateTime<Utc>>,
    pub(super) final_at: Option<DateTime<Utc>>,
    pub(super) detail_refetched_at: Option<DateTime<Utc>>,
    pub(super) retry_after: Option<DateTime<Utc>>,
}

/// One day to sync, in planned order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DayTask {
    pub(super) day: NaiveDate,
    /// Re-fetch jobs for every run of the day, not only changed ones.
    pub(super) refetch_details: bool,
}

/// Stored state of a run's latest attempt, used to skip unchanged runs.
#[derive(Clone, Debug)]
pub(super) struct StoredRun {
    pub(super) latest_attempt: i32,
    pub(super) updated_at: DateTime<Utc>,
    pub(super) status: String,
    pub(super) detail_fetched_at: Option<DateTime<Utc>>,
}

/// Orders the days a sync should process.
///
/// Today and yesterday come first so a large catch-up never freezes the
/// dashboard. Next come non-final days close to artifact expiry (oldest
/// first), because their manifests are the only data GitHub will drop. Then
/// recent days due for re-listing and finally older non-final days (newest
/// first), which also performs the initial backfill. Final days and days in
/// backoff are skipped.
pub(super) fn plan_days(
    now: DateTime<Utc>,
    history_since: NaiveDate,
    states: &BTreeMap<NaiveDate, DayState>,
) -> Vec<DayTask> {
    let today = now.date_naive();
    let default_state = DayState::default();
    let state = |day: NaiveDate| states.get(&day).unwrap_or(&default_state);
    let age = |day: NaiveDate| u64::try_from((today - day).num_days()).unwrap_or(0);
    let eligible = |day: NaiveDate| {
        let state = state(day);
        day >= history_since
            && day <= today
            && state.final_at.is_none()
            && state.retry_after.is_none_or(|retry_after| retry_after <= now)
    };
    let task = |day: NaiveDate| DayTask {
        day,
        refetch_details: age(day) < REFETCH_WINDOW_DAYS
            && state(day).detail_refetched_at.is_none_or(|at| at <= now - REFETCH_INTERVAL),
    };

    let mut tasks = Vec::new();
    let push = |tasks: &mut Vec<DayTask>, day: NaiveDate| {
        if eligible(day) && !tasks.iter().any(|task: &DayTask| task.day == day) {
            tasks.push(task(day));
        }
    };

    push(&mut tasks, today);
    if let Some(yesterday) = today.checked_sub_days(Days::new(1)) {
        push(&mut tasks, yesterday);
    }

    let days: Vec<NaiveDate> = history_since.iter_days().take_while(|day| *day <= today).collect();

    let expiry_start = ARTIFACT_RETENTION_DAYS - EXPIRY_WARNING_DAYS;
    for day in days.iter().copied() {
        if (expiry_start..ARTIFACT_RETENTION_DAYS).contains(&age(day)) {
            push(&mut tasks, day);
        }
    }

    for day in days.iter().rev().copied() {
        let due = state(day).listed_at.is_none_or(|at| at <= now - RELIST_INTERVAL);
        if age(day) <= FINAL_AFTER_DAYS && due {
            push(&mut tasks, day);
        }
    }

    for day in days.iter().rev().copied() {
        if age(day) > FINAL_AFTER_DAYS {
            push(&mut tasks, day);
        }
    }

    tasks
}

/// Returns whether a complete listing of `day` taken at `listed_at` makes the
/// day final.
pub(super) fn listing_finalizes(day: NaiveDate, listed_at: DateTime<Utc>) -> bool {
    day.checked_add_days(Days::new(FINAL_AFTER_DAYS + 1))
        .and_then(|end| end.and_hms_opt(0, 0, 0))
        .is_some_and(|threshold| listed_at.naive_utc() >= threshold)
}

/// Returns whether GitHub has dropped logs and artifacts of a run created at
/// `created_at`.
pub(super) fn artifacts_expired(now: DateTime<Utc>, created_at: DateTime<Utc>) -> bool {
    created_at
        .checked_add_days(Days::new(ARTIFACT_RETENTION_DAYS))
        .is_none_or(|expiry| now >= expiry)
}

/// Returns whether a listed run needs its jobs and manifests fetched.
///
/// New, changed and unsettled runs are fetched. A run is settled once it is
/// completed and its details were fetched at least [`SETTLE_MARGIN`] after
/// its last update; until then it is fetched on every sync.
pub(super) fn needs_details(
    stored: Option<&StoredRun>,
    run_attempt: i32,
    updated_at: DateTime<Utc>,
    refetch: bool,
) -> bool {
    let Some(stored) = stored else {
        return true;
    };
    let settled = stored.status == "completed"
        && stored
            .detail_fetched_at
            .is_some_and(|fetched_at| fetched_at >= stored.updated_at + SETTLE_MARGIN);
    refetch || run_attempt > stored.latest_attempt || updated_at > stored.updated_at || !settled
}

/// Returns the attempts below `latest` to fetch: those not stored yet, and
/// those stored before they completed. The run listing only returns the
/// latest attempt, so an earlier attempt would otherwise stay unfinished.
pub(super) fn attempts_to_refresh(stored: &[(i32, bool)], latest: i32) -> Vec<i32> {
    (1..latest)
        .filter(|attempt| {
            !stored.iter().any(|&(stored, completed)| stored == *attempt && completed)
        })
        .collect()
}

/// Returns whether an attempt below `latest` was stored before it completed.
///
/// Such a run is re-fetched even when its latest attempt is settled. Attempts
/// never stored are not counted: GitHub may no longer return them, and they
/// would otherwise be requested on every sync.
pub(super) fn has_unfinished_attempt(stored: &[(i32, bool)], latest: i32) -> bool {
    stored.iter().any(|&(attempt, completed)| attempt < latest && !completed)
}

/// Returns when a day that has now failed `failures` times may be retried.
pub(super) fn retry_after(now: DateTime<Utc>, failures: u32) -> DateTime<Utc> {
    let exponent = failures.saturating_sub(1).min(16);
    let backoff = BASE_BACKOFF
        .checked_mul(1_i32 << exponent)
        .map_or(MAX_BACKOFF, |backoff| backoff.min(MAX_BACKOFF));
    now + backoff
}

#[cfg(test)]
#[path = "plan_test.rs"]
mod tests;
