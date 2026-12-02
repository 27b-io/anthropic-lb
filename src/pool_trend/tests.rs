use super::*;

const C: f64 = 0.9;
const W: u64 = BURN_6H_SECS;
const RESET: u64 = 1_800_000_000;

fn r(u: f64, reset: u64) -> Reading {
    Reading {
        u,
        reset: Some(reset),
    }
}

fn snap(at: u64, accounts: &[(&str, Reading)]) -> PoolSnapshot {
    PoolSnapshot {
        at,
        accounts: accounts
            .iter()
            .map(|(n, r)| ((*n).to_owned(), *r))
            .collect(),
    }
}

#[test]
fn a_rise_is_counted_clamped_at_the_ceiling() {
    assert!((account_burn(r(0.5, RESET), Some(r(0.2, RESET)), W, C) - 0.3).abs() < 1e-9);
    // 0.85 → 0.97: only the 0.05 below the ceiling is routable.
    assert!((account_burn(r(0.97, RESET), Some(r(0.85, RESET)), W, C) - 0.05).abs() < 1e-9);
    // Both over the ceiling: nothing routable was spent.
    assert_eq!(account_burn(r(1.0, RESET), Some(r(0.95, RESET)), W, C), 0.0);
}

#[test]
fn a_fall_without_a_roll_reads_zero() {
    assert_eq!(account_burn(r(0.2, RESET), Some(r(0.5, RESET)), W, C), 0.0);
}

#[test]
fn a_roll_counts_the_post_roll_clamped_value() {
    let week = 7 * 86400;
    assert!((account_burn(r(0.1, RESET + week), Some(r(0.8, RESET)), W, C) - 0.1).abs() < 1e-9);
    // Rolled and already past the ceiling: clamped.
    assert_eq!(
        account_burn(r(0.95, RESET + week), Some(r(0.8, RESET)), W, C),
        C
    );
    // Rolled by just over the window.
    assert!((account_burn(r(0.3, RESET + W + 1), Some(r(0.5, RESET)), W, C) - 0.3).abs() < 1e-9);
}

#[test]
fn a_reset_that_moves_later_by_under_the_window_is_not_a_roll() {
    // Seconds of upstream jitter, then exactly the window: neither rolls.
    for later in [3, W] {
        assert_eq!(
            account_burn(r(0.2, RESET + later), Some(r(0.5, RESET)), W, C),
            0.0,
            "+{later}s"
        );
        assert!(
            (account_burn(r(0.6, RESET + later), Some(r(0.5, RESET)), W, C) - 0.1).abs() < 1e-9,
            "+{later}s"
        );
    }
    // A missing reset on either side is never a roll.
    let no_reset = Reading {
        u: 0.2,
        reset: None,
    };
    assert_eq!(account_burn(no_reset, Some(r(0.5, RESET)), W, C), 0.0);
    assert_eq!(
        account_burn(r(0.2, RESET + 86400), Some(no_reset), W, C),
        0.0
    );
}

#[test]
fn an_account_with_no_reading_at_the_window_start_adds_zero() {
    assert_eq!(account_burn(r(0.7, RESET), None, W, C), 0.0);
}

#[test]
fn the_window_opens_on_the_latest_snapshot_in_the_hour_before_its_start() {
    let now = 2_000_000_000;
    let start = now - W;
    let readings = [
        ("a", Some(r(0.6, RESET))),
        ("b", Some(r(0.4, RESET))),
        ("c", None),
    ];
    let snaps = [
        // Too old: before the look-back hour.
        snap(start - 3601, &[("a", r(0.0, RESET)), ("b", r(0.0, RESET))]),
        snap(start - 3600, &[("a", r(0.1, RESET)), ("b", r(0.1, RESET))]),
        // The latest in range; `b` missing from it.
        snap(start - 300, &[("a", r(0.5, RESET)), ("c", r(0.3, RESET))]),
        // Inside the window: not its start.
        snap(start + 1, &[("a", r(0.55, RESET)), ("b", r(0.35, RESET))]),
    ];
    let burns = window_burns(&readings, &snaps, now, W, C).expect("a start snapshot exists");
    assert_eq!(burns.len(), 3);
    assert!((burns[0] - 0.1).abs() < 1e-9, "{burns:?}");
    assert_eq!(burns[1], 0.0, "no reading at the start");
    assert_eq!(burns[2], 0.0, "no reading now");

    // The hour's first second still opens it.
    let burns = window_burns(&readings, &snaps[..2], now, W, C).unwrap();
    assert!((burns[0] - 0.5).abs() < 1e-9, "{burns:?}");
}

#[test]
fn no_snapshot_at_the_window_start_leaves_the_window_unmeasured() {
    let now = 2_000_000_000;
    let readings = [("a", Some(r(0.6, RESET)))];
    assert_eq!(window_burns(&readings, &[], now, W, C), None);
    // Only snapshots younger than the window, as after a fresh deploy.
    let snaps = [snap(now - W + 60, &[("a", r(0.1, RESET))])];
    assert_eq!(window_burns(&readings, &snaps, now, W, C), None);
    assert_eq!(
        window_burns(&readings, &[snap(now - W - 3601, &[])], now, W, C),
        None
    );
}

#[test]
fn snapshot_wire_form_is_pinned() {
    let s = snap(1_800_000_123, &[("acct", r(0.25, 1_800_500_000))]);
    let json = serde_json::to_value(&s).unwrap();
    assert_eq!(
        json,
        serde_json::json!({"at": 1_800_000_123u64, "accounts": {"acct": {"u": 0.25, "reset": 1_800_500_000u64}}})
    );
    assert_eq!(pool_snapshot_key(6_000_000), "alb:pool_snap:6000000");
}

#[test]
fn trend_figures_follow_the_definitions() {
    let trend = PoolTrend::default();
    let now = 2_000_000_000;
    let mut acc = TrendAcc::default();
    acc.add(0, Some(r(0.3, now + 3 * 86400)), now, C);
    // Over the ceiling counts as the ceiling; resets within 24 h.
    acc.add(1, Some(r(0.97, now + 3600)), now, C);
    // No reading: not in the set.
    acc.add(2, None, now, C);
    // A reset already past is not a refill.
    acc.add(3, Some(r(0.2, now - 10)), now, C);
    let fig = acc.finish(&trend, now, C);
    assert_eq!(fig.capacity, Some(2.7));
    assert_eq!(fig.headroom, Some(1.3), "2.7 - (0.3 + 0.9 + 0.2)");
    assert_eq!(fig.refill_24h, Some(0.9));
    assert_eq!((fig.pace_24h, fig.pace_6h), (None, None), "no burns cached");

    // Every account at or over the ceiling: 0, never -0.0 from the float sum.
    let mut spent = TrendAcc::default();
    for i in 0..10 {
        spent.add(i, Some(r(0.95, now + 3 * 86400)), now, C);
    }
    let fig = spent.finish(&trend, now, C);
    assert_eq!(fig.headroom.map(f64::to_bits), Some(0.0f64.to_bits()));

    assert_eq!(
        TrendAcc::default().finish(&trend, now, C),
        SevenDayTrend::default(),
        "an empty set is all null"
    );
}

#[test]
fn pace_is_burn_as_a_share_of_a_weeks_capacity() {
    let trend = PoolTrend::default();
    let now = 2_000_000_000;
    *trend.cache.lock().unwrap() = Some(BurnCache {
        at: now,
        burn_6h: Some(vec![0.03, 0.015, 9.0]),
        burn_24h: Some(vec![0.12, 0.06, 9.0]),
    });
    let mut acc = TrendAcc::default();
    acc.add(
        0,
        Some(Reading {
            u: 0.5,
            reset: None,
        }),
        now,
        C,
    );
    acc.add(
        1,
        Some(Reading {
            u: 0.5,
            reset: None,
        }),
        now,
        C,
    );
    let fig = acc.finish(&trend, now, C);
    // 0.18 × 7 / 1.8 and 0.045 × 4 × 7 / 1.8: on pace for the week, 0.7.
    assert_eq!(fig.pace_24h, Some(0.7));
    assert_eq!(fig.pace_6h, Some(0.7));

    // A cache past CACHE_STALE_SECS is not served.
    let mut acc = TrendAcc::default();
    acc.add(
        0,
        Some(Reading {
            u: 0.5,
            reset: None,
        }),
        now,
        C,
    );
    let fig = acc.finish(&trend, now + CACHE_STALE_SECS + 1, C);
    assert_eq!((fig.pace_24h, fig.pace_6h), (None, None));
    assert_eq!(fig.capacity, Some(0.9), "the snapshot figures stay");
}

#[tokio::test]
async fn a_fable_band_claim_does_not_move_the_reading() {
    let state = test_state_with(vec![
        mk_endpoint("acct-a", "sk-ant-api-test-aaa"),
        mk_endpoint("acct-b", "sk-ant-api-test-bbb"),
    ]);
    let now = AppState::now_epoch();
    let reset = (now + 302_400).to_string();
    let headers = |pairs: &[(&'static str, &str)]| {
        let mut h = reqwest::header::HeaderMap::new();
        for (k, v) in pairs {
            h.insert(*k, HeaderValue::from_str(v).unwrap());
        }
        h
    };
    let band = [
        ("anthropic-ratelimit-unified-7d_oi-utilization", "0.80"),
        ("anthropic-ratelimit-unified-7d_oi-reset", reset.as_str()),
        ("anthropic-ratelimit-unified-7d_oi-status", "allowed"),
    ];
    let mut with_general = vec![
        ("anthropic-ratelimit-unified-7d-utilization", "0.15"),
        ("anthropic-ratelimit-unified-7d-reset", reset.as_str()),
    ];
    with_general.extend(band);
    state.update_rate_info(0, &headers(&with_general)).await;
    // A Fable band alone: no general 7-day reading.
    state.update_rate_info(1, &headers(&band)).await;

    let readings = state.pool_readings().await;
    assert_eq!(readings[0].1, Some(r(0.15, now + 302_400)));
    assert_eq!(readings[1].1, None, "a band claim alone is no reading");
}

#[tokio::test]
async fn without_a_coordination_store_refresh_does_nothing() {
    let state = test_state_with(vec![mk_endpoint("acct-a", "sk-ant-api-test-aaa")]);
    assert!(state.redis.is_none());
    state.refresh_pool_trend(AppState::now_epoch()).await;
    assert!(state.pool_trend.cache.lock().unwrap().is_none());
    assert_eq!(state.pool_trend.last_refresh.load(Ordering::Relaxed), 0);
}
