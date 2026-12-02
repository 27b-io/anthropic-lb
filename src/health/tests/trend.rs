//! The `seven_day` trend figures as `pool_health` scopes them.

use super::*;

#[tokio::test]
async fn trend_is_scoped_to_the_callers_allowed_endpoints() {
    let state = health_state("http://127.0.0.1:9", |s| s.soft_limit = 0.9);
    let (_, r7a) = set_util(&state, 0, 0.1, 0.4).await;
    let (_, r7b) = set_util(&state, 1, 0.1, 0.95).await;
    let now = AppState::now_epoch();
    state
        .apply_pool_snapshots(now, &opening_snapshots(now, r7a, r7b))
        .await;

    // EP_A alone: burned 0.3 of 0.9.
    let scoped = state
        .pool_health(&state.caller(SCOPED))
        .await
        .seven_day
        .trend;
    assert_eq!(scoped.capacity, Some(0.9));
    assert_eq!(scoped.headroom, Some(0.5));
    assert_eq!(scoped.pace_24h, Some(2.33), "0.3 × 7 / 0.9");
    assert_eq!(scoped.pace_6h, Some(9.33), "0.3 × 28 / 0.9");

    // Both, EP_B clamped at the ceiling: 0.3 + 0.7 burned of 1.8.
    let wide = state.pool_health(&state.caller(WIDE)).await.seven_day.trend;
    assert_eq!(wide.capacity, Some(1.8));
    assert_eq!(wide.headroom, Some(0.5), "1.8 - 0.4 - 0.9");
    assert_eq!(wide.refill_24h, Some(0.0));
    assert_eq!(wide.pace_24h, Some(3.89), "1.0 × 7 / 1.8");
}

#[tokio::test]
async fn an_account_with_no_seven_day_reading_is_not_in_the_set() {
    let state = health_state("http://127.0.0.1:9", |s| s.soft_limit = 0.9);
    set_util(&state, 0, 0.1, 0.4).await;
    let trend = state.pool_health(&state.caller(WIDE)).await.seven_day.trend;
    assert_eq!(
        trend.capacity,
        Some(0.9),
        "EP_B has no reading; the OpenAI endpoint none"
    );
    assert_eq!(trend.headroom, Some(0.5));

    // No reading anywhere: every figure null.
    let state = health_state("http://127.0.0.1:9", |s| s.soft_limit = 0.9);
    let trend = state.pool_health(&state.caller(WIDE)).await.seven_day.trend;
    assert_eq!(trend, SevenDayTrend::default());
}

#[tokio::test]
async fn pace_stays_null_until_a_snapshot_opens_its_window() {
    let state = health_state("http://127.0.0.1:9", |s| s.soft_limit = 0.9);
    let (_, r7a) = set_util(&state, 0, 0.1, 0.4).await;
    let (_, r7b) = set_util(&state, 1, 0.1, 0.5).await;
    let now = AppState::now_epoch();
    // Only the 6 h window has a start snapshot so far.
    let mut snaps = opening_snapshots(now, r7a, r7b);
    snaps.truncate(1);
    state.apply_pool_snapshots(now, &snaps).await;
    let trend = state.pool_health(&state.caller(WIDE)).await.seven_day.trend;
    assert_eq!(trend.pace_6h, Some(9.33), "(0.3 + 0.3) × 28 / 1.8");
    assert_eq!(trend.pace_24h, None);
}
