use super::*;

fn at(value: &str) -> DateTime<Utc> {
    value.parse().unwrap()
}

fn day(value: &str) -> NaiveDate {
    value.parse().unwrap()
}

fn days(tasks: &[DayTask]) -> Vec<NaiveDate> {
    tasks.iter().map(|task| task.day).collect()
}

#[test]
fn empty_state_plans_today_then_every_day_newest_first() {
    let tasks = plan_days(at("2026-10-27T12:00:00Z"), day("2026-10-24"), &BTreeMap::new());

    assert_eq!(
        days(&tasks),
        [day("2026-10-27"), day("2026-10-26"), day("2026-10-25"), day("2026-10-24")]
    );
    assert!(tasks.iter().all(|task| task.refetch_details));
}

#[test]
fn recently_listed_days_wait_but_today_and_yesterday_never_do() {
    let now = at("2026-10-27T12:00:00Z");
    let fresh = DayState { listed_at: Some(now - TimeDelta::minutes(10)), ..DayState::default() };
    let states = BTreeMap::from([
        (day("2026-10-27"), fresh.clone()),
        (day("2026-10-26"), fresh.clone()),
        (day("2026-10-25"), fresh),
    ]);

    let tasks = plan_days(now, day("2026-10-25"), &states);

    assert_eq!(days(&tasks), [day("2026-10-27"), day("2026-10-26")]);
}

#[test]
fn final_and_backed_off_days_are_skipped() {
    let now = at("2026-10-27T12:00:00Z");
    let states = BTreeMap::from([
        (day("2026-10-26"), DayState { final_at: Some(now), ..DayState::default() }),
        (
            day("2026-10-25"),
            DayState { retry_after: Some(now + TimeDelta::hours(1)), ..DayState::default() },
        ),
        (
            day("2026-10-24"),
            DayState { retry_after: Some(now - TimeDelta::hours(1)), ..DayState::default() },
        ),
    ]);

    let tasks = plan_days(now, day("2026-10-24"), &states);

    assert_eq!(days(&tasks), [day("2026-10-27"), day("2026-10-24")]);
}

#[test]
fn near_expiry_days_precede_ordinary_freshness_and_backfill() {
    let now = at("2026-10-27T12:00:00Z");
    let tasks = plan_days(now, day("2026-07-20"), &BTreeMap::new());
    let order = days(&tasks);

    // Days aged 80-89 come right after today and yesterday, oldest first.
    assert_eq!(order[2], day("2026-07-30"));
    assert_eq!(order[11], day("2026-08-08"));
    // Then the recent window, newest first.
    assert_eq!(order[12], day("2026-10-25"));
    // Older backfill last, newest first.
    assert_eq!(order.last(), Some(&day("2026-07-20")));
    assert_eq!(order.len(), 100);
}

#[test]
fn only_recent_days_get_the_daily_full_refetch() {
    let now = at("2026-10-27T12:00:00Z");
    let refetched = DayState {
        listed_at: Some(now - TimeDelta::hours(2)),
        detail_refetched_at: Some(now - TimeDelta::hours(2)),
        ..DayState::default()
    };
    let states = BTreeMap::from([(day("2026-10-25"), refetched)]);

    let tasks = plan_days(now, day("2026-10-10"), &states);
    let refetch =
        |date: &str| tasks.iter().find(|task| task.day == day(date)).unwrap().refetch_details;

    assert!(refetch("2026-10-27"));
    assert!(!refetch("2026-10-25"));
    assert!(refetch("2026-10-21"));
    assert!(!refetch("2026-10-20"));
}

#[test]
fn days_finalize_only_after_the_full_run_lifetime() {
    assert!(!listing_finalizes(day("2026-09-01"), at("2026-10-06T23:59:59Z")));
    assert!(listing_finalizes(day("2026-09-01"), at("2026-10-07T00:00:00Z")));
}

#[test]
fn details_are_fetched_until_settled() {
    let updated_at = at("2026-10-27T10:00:00Z");
    let stored = |status: &str, fetched: Option<&str>| StoredRun {
        latest_attempt: 1,
        updated_at,
        status: status.to_owned(),
        detail_fetched_at: fetched.map(at),
    };

    assert!(needs_details(None, 1, updated_at, false));
    assert!(needs_details(
        Some(&stored("in_progress", Some("2026-10-27T13:00:00Z"))),
        1,
        updated_at,
        false
    ));
    assert!(needs_details(
        Some(&stored("completed", Some("2026-10-27T11:59:59Z"))),
        1,
        updated_at,
        false
    ));
    assert!(!needs_details(
        Some(&stored("completed", Some("2026-10-27T12:00:00Z"))),
        1,
        updated_at,
        false
    ));

    let settled = stored("completed", Some("2026-10-27T12:00:00Z"));
    assert!(needs_details(Some(&settled), 2, updated_at, false));
    assert!(needs_details(Some(&settled), 1, updated_at + TimeDelta::seconds(1), false));
    assert!(needs_details(Some(&settled), 1, updated_at, true));
    // An older listing never counts as a change.
    assert!(!needs_details(Some(&settled), 1, updated_at - TimeDelta::hours(1), false));
}

#[test]
fn earlier_attempts_are_fetched_until_completed() {
    assert_eq!(attempts_to_refresh(&[], 1), Vec::<i32>::new());
    assert_eq!(attempts_to_refresh(&[(3, false)], 3), [1, 2]);
    assert_eq!(attempts_to_refresh(&[(1, true), (3, true)], 3), [2]);
    // An attempt stored while running is fetched again once a re-run
    // exists.
    assert_eq!(attempts_to_refresh(&[(1, false), (2, true)], 2), [1]);
    assert_eq!(attempts_to_refresh(&[(1, true), (2, false)], 2), Vec::<i32>::new());
    assert!(has_unfinished_attempt(&[(1, false), (2, true)], 2));
    // The latest attempt is not earlier; never-stored attempts do not
    // count.
    assert!(!has_unfinished_attempt(&[(1, true), (2, false)], 2));
    assert!(!has_unfinished_attempt(&[(3, true)], 3));
}

#[test]
fn backoff_doubles_and_is_capped() {
    let now = at("2026-10-27T12:00:00Z");
    assert_eq!(retry_after(now, 1), now + TimeDelta::minutes(5));
    assert_eq!(retry_after(now, 3), now + TimeDelta::minutes(20));
    assert_eq!(retry_after(now, 20), now + TimeDelta::hours(24));
    assert_eq!(retry_after(now, u32::MAX), now + TimeDelta::hours(24));
}

#[test]
fn artifacts_expire_after_retention() {
    let created = at("2026-07-29T12:00:00Z");
    assert!(!artifacts_expired(at("2026-10-27T11:59:59Z"), created));
    assert!(artifacts_expired(at("2026-10-27T12:00:00Z"), created));
}
