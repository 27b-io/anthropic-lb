use super::*;

// Distinctive names, so the disclosure test can search the body for them.
const EP_A: &str = "acct-zulu-alpha";
const EP_B: &str = "acct-zulu-bravo";
const EP_OAI: &str = "gw-zulu-openai";
const SCOPED: &str = "client-scoped-kilo";
const WIDE: &str = "client-wide-lima";
const OPS: &str = "client-ops-mike";
const READER: &str = "client-reader-november";

fn scoped_client() -> ClientConfig {
    let mut c = mk_client(SCOPED, &test_key("scoped"), &[]);
    c.allowed_endpoints = vec![EP_A.to_string()];
    c
}

/// Two Anthropic endpoints and an OpenAI one, at `base_url`; a scoped client
/// allowed only `EP_A`, an unscoped one, an operator and an admin reader.
/// `WIDE` has a budget.
fn health_state(base_url: &str, tweak: impl FnOnce(&mut AppState)) -> Arc<AppState> {
    let mut oai = make_endpoint(EP_OAI, Protocol::OpenAI);
    oai.base_url = base_url.to_string();
    let mut base = AppState {
        endpoints: vec![
            mk_endpoint_at(EP_A, "sk-ant-api-a", base_url),
            mk_endpoint_at(EP_B, "sk-ant-api-b", base_url),
            oai,
        ],
        ..test_state_base()
    };
    tweak(&mut base);
    Arc::new(
        TestPolicy::clients(vec![
            scoped_client(),
            mk_client(WIDE, &test_key("wide"), &[]),
            mk_client(OPS, &test_key("ops"), &[]),
            mk_client(READER, &test_key("reader"), &[]),
        ])
        .operators(&[OPS])
        .admin_readers(&[READER])
        .budgets([(WIDE.to_string(), 1_000)].into())
        .install(base),
    )
}

/// `(5h, 7d)` utilisation on endpoint `idx`, both windows resetting well
/// clear of the near-reset discount.
async fn set_util(state: &AppState, idx: usize, u5: f64, u7: f64) -> (u64, u64) {
    let now = AppState::now_epoch();
    let (r5, r7) = (now + 3 * 3600 + idx as u64, now + 3 * 86400 + idx as u64);
    set_account_utilization(state, idx, u5, u7, r5, r7).await;
    (r5, r7)
}

/// Snapshots that open both windows: EP_A at 0.1 and EP_B at 0.2, each
/// taken 5 minutes before its window's start.
fn opening_snapshots(now: u64, reset_a: u64, reset_b: u64) -> Vec<PoolSnapshot> {
    [BURN_6H_SECS, BURN_24H_SECS]
        .iter()
        .map(|w| PoolSnapshot {
            at: now - w - 300,
            accounts: [
                (
                    EP_A.to_owned(),
                    Reading {
                        u: 0.1,
                        reset: Some(reset_a),
                    },
                ),
                (
                    EP_B.to_owned(),
                    Reading {
                        u: 0.2,
                        reset: Some(reset_b),
                    },
                ),
            ]
            .into(),
        })
        .collect()
}

async fn get(addr: SocketAddr, header: Option<(&str, String)>) -> reqwest::Response {
    let mut req = Client::new().get(format!("http://{addr}{HEALTH_ROUTE}"));
    if let Some((k, v)) = header {
        req = req.header(k, v);
    }
    req.send().await.unwrap()
}

#[tokio::test]
async fn health_is_answered_locally_and_never_forwarded() {
    let (upstream, hits) = spawn_status_then_ok_upstream(0, "", ANTHROPIC_OK_BODY).await;
    let state = health_state(&upstream, |_| {});
    let addr = serve(build_router(state)).await;

    let resp = get(addr, Some(("x-api-key", test_key("wide")))).await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        resp.headers()["cache-control"],
        "no-store",
        "a scheduler must not read a cached view"
    );
    // A method the route does not serve is refused, not proxied.
    let post = Client::new()
        .post(format!("http://{addr}{HEALTH_ROUTE}"))
        .header("x-api-key", test_key("wide"))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(post.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(hits.load(Ordering::SeqCst), 0, "the upstream saw a request");
}

#[tokio::test]
async fn health_auth_accepts_client_and_operator_keys_and_401s_the_rest() {
    let state = health_state("http://127.0.0.1:9", |s| {
        s.auth_throttle = AuthThrottle::new(2, Duration::from_secs(300));
    });
    let addr = serve(build_router(state.clone())).await;

    for (header, key) in [
        ("x-api-key", test_key("wide")),
        ("authorization", format!("Bearer {}", test_key("wide"))),
        ("x-api-key", test_key("ops")),
        ("x-api-key", test_key("reader")),
    ] {
        let resp = get(addr, Some((header, key))).await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK, "{header}");
    }
    assert_eq!(
        get(addr, None).await.status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        get(addr, Some(("x-api-key", test_key("nobody"))))
            .await
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    // Counted under its own route, and throttled like any failed auth.
    let failures: u64 = lock_recovering(&state.auth_failures, "auth_failures")
        .iter()
        .filter(|((route, _), _)| *route == "health")
        .map(|(_, n)| *n)
        .sum();
    assert_eq!(failures, 2);
    let throttled = get(addr, Some(("x-api-key", test_key("nobody")))).await;
    assert_eq!(throttled.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    assert!(throttled.headers().contains_key("retry-after"));
    // A valid key still passes the throttled IP.
    assert_eq!(
        get(addr, Some(("x-api-key", test_key("wide"))))
            .await
            .status(),
        reqwest::StatusCode::OK
    );
}

#[tokio::test]
async fn health_records_no_usage_or_budget() {
    let state = health_state("http://127.0.0.1:9", |_| {});
    let addr = serve(build_router(state.clone())).await;
    for _ in 0..3 {
        let resp = get(addr, Some(("x-api-key", test_key("wide")))).await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
    }
    assert!(state.lock_budget_usage().is_empty());
    assert!(state.lock_client_usage().is_empty());
    assert!(state.lock_client_request_rates().is_empty());
}

#[tokio::test]
async fn health_body_schema_is_pinned() {
    let state = health_state("http://127.0.0.1:9", |s| s.soft_limit = 0.9);
    let (r5, r7) = set_util(&state, 0, 0.2, 0.4).await;
    let addr = serve(build_router(state.clone())).await;
    let body: serde_json::Value = get(addr, Some(("x-api-key", test_key("wide"))))
        .await
        .json()
        .await
        .unwrap();
    let today = AppState::now_epoch() / 86400;
    // EP_B reports nothing yet: the windows average EP_A alone, and the
    // trend's set is EP_A alone. No coordination store, so no pace.
    assert_eq!(
        body,
        serde_json::json!({
            "status": "healthy",
            "endpoints": {"available": 3, "total": 3},
            "five_hour": {"utilization": 0.2, "resets_at": r5},
            "seven_day": {
                "utilization": 0.4,
                "resets_at": r7,
                "capacity": 0.9,
                "headroom": 0.5,
                "refill_24h": 0.0,
                "pace_24h": null,
                "pace_6h": null,
            },
            "emergency_brake": false,
            "budget": {"daily_limit": 1000, "used_today": 0, "resets_at": (today + 1) * 86400},
        })
    );
}

#[tokio::test]
async fn health_is_scoped_to_the_callers_allowed_endpoints() {
    let state = health_state("http://127.0.0.1:9", |_| {});
    set_util(&state, 0, 0.8, 0.1).await;
    set_util(&state, 1, 0.2, 0.1).await;

    let scoped = state.pool_health(&state.caller(SCOPED)).await;
    assert_eq!((scoped.endpoints.available, scoped.endpoints.total), (1, 1));
    assert_eq!(scoped.five_hour.utilization, Some(0.8));
    assert_eq!(scoped.status, "elevated");

    // Unscoped: every endpoint counts, the OpenAI one too, but only the two
    // Anthropic endpoints make up the window figures.
    let wide = state.pool_health(&state.caller(WIDE)).await;
    assert_eq!((wide.endpoints.available, wide.endpoints.total), (3, 3));
    assert_eq!(wide.five_hour.utilization, Some(0.5));
    assert_eq!(wide.status, "healthy");
}

#[tokio::test]
async fn health_available_excludes_hard_limited_and_soft_limited_endpoints() {
    let state = health_state("http://127.0.0.1:9", |s| s.soft_limit = 0.9);
    set_util(&state, 0, 0.1, 0.1).await;
    set_util(&state, 1, 0.92, 0.1).await;
    let wide = state.pool_health(&state.caller(WIDE)).await;
    assert_eq!(
        wide.endpoints.available, 2,
        "soft-limited EP_B is unavailable"
    );
    let scoped = state.pool_health(&state.caller(SCOPED)).await;
    assert_eq!((scoped.endpoints.available, scoped.status), (1, "healthy"));

    state.endpoints[0]
        .rate_info
        .write()
        .await
        .hard_limited_until = Some(Instant::now() + Duration::from_secs(60));
    let scoped = state.pool_health(&state.caller(SCOPED)).await;
    assert_eq!(scoped.endpoints.available, 0);
    assert_eq!(scoped.status, "exhausted");
}

#[tokio::test]
async fn health_counts_the_soft_limited_endpoints_the_picker_degrades_into() {
    // The scoped client's only endpoint is over soft_limit, and the brake is
    // off: the picker still serves it, so the view must not say exhausted.
    let state = health_state("http://127.0.0.1:9", |s| {
        s.soft_limit = 0.9;
        s.emergency_brake = false;
    });
    set_util(&state, 0, 0.92, 0.1).await;
    set_util(&state, 1, 0.1, 0.1).await;
    let scoped = state.caller(SCOPED);
    let health = state.pool_health(&scoped).await;
    assert_eq!((health.endpoints.available, health.status), (1, "critical"));
    let picked = state
        .pick_endpoint_for_client(None, "", &[], &scoped, FastRequest::STANDARD, true)
        .await;
    assert_eq!(picked, Some(0), "the picker serves the degraded endpoint");
}

#[tokio::test]
async fn health_status_covers_all_four_values() {
    // Brake off, so the bands alone decide; the brake has its own case below.
    let state = health_state("http://127.0.0.1:9", |s| s.emergency_brake = false);
    let wide = state.caller(WIDE);
    for (u_a, u_b, want) in [
        (0.1, 0.3, "healthy"),     // mean 0.20
        (0.7, 0.8, "elevated"),    // mean 0.75
        (0.85, 0.95, "critical"),  // mean 0.90
        (0.95, 0.97, "exhausted"), // mean 0.96, the header's "emergency"
    ] {
        set_util(&state, 0, u_a, 0.0).await;
        set_util(&state, 1, u_b, 0.0).await;
        assert_eq!(state.pool_health(&wide).await.status, want, "{u_a}/{u_b}");
    }
    // The 7d window binds when it is the more utilised.
    set_util(&state, 0, 0.1, 0.9).await;
    set_util(&state, 1, 0.1, 0.9).await;
    assert_eq!(state.pool_health(&wide).await.status, "critical");
}

#[tokio::test]
async fn health_is_exhausted_while_the_emergency_brake_is_active() {
    let state = health_state("http://127.0.0.1:9", |_| {});
    // Both Anthropic endpoints over the 0.88 brake threshold, in the
    // "critical" band, with every endpoint still a candidate.
    set_util(&state, 0, 0.89, 0.0).await;
    set_util(&state, 1, 0.90, 0.0).await;
    let health = state.pool_health(&state.caller(WIDE)).await;
    assert!(health.emergency_brake);
    assert_eq!(health.endpoints.available, 3);
    assert_eq!(health.status, "exhausted");
}

#[tokio::test]
async fn health_status_matches_the_budget_status_header_rules() {
    let state = health_state("http://127.0.0.1:9", |s| s.emergency_brake = false);
    set_util(&state, 0, 0.75, 0.0).await;
    set_util(&state, 1, 0.75, 0.0).await;
    // The header's utilization-limit upgrade applies: 0.75 >= 0.8 * 0.9.
    TestPolicy::clients(vec![
        scoped_client(),
        mk_client(WIDE, &test_key("wide"), &[]),
        mk_client(OPS, &test_key("ops"), &[]),
    ])
    .operators(&[OPS])
    .utilization_limits([(WIDE.to_string(), 0.9)].into())
    .swap_into(&state);
    let wide = state.caller(WIDE);
    assert_eq!(compute_pressure_status(0.75, &wide), "critical");
    assert_eq!(state.pool_health(&wide).await.status, "critical");
    // An operator reads the pool's band, not the header's constant "healthy".
    assert_eq!(
        state.pool_health(&state.caller(OPS)).await.status,
        "elevated"
    );
}

#[tokio::test]
async fn health_is_exhausted_while_the_callers_utilization_limit_refuses_it() {
    let state = health_state("http://127.0.0.1:9", |s| s.emergency_brake = false);
    set_util(&state, 0, 0.65, 0.0).await;
    set_util(&state, 1, 0.65, 0.0).await;
    TestPolicy::clients(vec![
        scoped_client(),
        mk_client(WIDE, &test_key("wide"), &[]),
        mk_client(OPS, &test_key("ops"), &[]),
    ])
    .operators(&[OPS])
    .utilization_limits([(WIDE.to_string(), 0.6), (OPS.to_string(), 0.6)].into())
    .swap_into(&state);
    // The gate refuses every WIDE request: the view must agree.
    let wide = state.caller(WIDE);
    assert!(state.pre_request_gate("t", &wide, "").await.is_err());
    let health = state.pool_health(&wide).await;
    assert_eq!(
        (health.endpoints.available, health.status),
        (3, "exhausted")
    );
    // An operator bypasses the limit, so its view is the band.
    let ops = state.caller(OPS);
    assert!(state.pre_request_gate("t", &ops, "").await.is_ok());
    assert_eq!(state.pool_health(&ops).await.status, "healthy");
    // One endpoint under the limit relieves it, as it does in the gate.
    set_util(&state, 1, 0.5, 0.0).await;
    assert!(state.pre_request_gate("t", &wide, "").await.is_ok());
    // Mean 0.575 is past 80% of the 0.6 limit: the header's upgrade applies.
    assert_eq!(state.pool_health(&wide).await.status, "elevated");
}

#[tokio::test]
async fn health_windows_count_a_reset_window_as_empty_and_report_the_earliest_reset() {
    let state = health_state("http://127.0.0.1:9", |_| {});
    let now = AppState::now_epoch();
    let (r5_a, _) = set_util(&state, 0, 0.6, 0.2).await;
    set_account_utilization(&state, 1, 0.8, 0.2, now - 10, now + 7 * 86400).await;
    let wide = state.pool_health(&state.caller(WIDE)).await;
    // EP_B's 5h window already reset: 0, not its stale 0.8.
    assert_eq!(wide.five_hour.utilization, Some(0.3));
    assert_eq!(
        wide.five_hour.resets_at,
        Some(r5_a),
        "past resets are skipped"
    );
}

#[tokio::test]
async fn health_budget_reports_todays_use_and_null_when_unbudgeted() {
    let state = health_state("http://127.0.0.1:9", |_| {});
    let today = AppState::now_epoch() / 86400;
    state
        .lock_budget_usage()
        .insert(WIDE.to_string(), (today, 250));
    let budget = state.pool_health(&state.caller(WIDE)).await.budget.unwrap();
    assert_eq!((budget.daily_limit, budget.used_today), (1_000, 250));
    state
        .lock_budget_usage()
        .insert(WIDE.to_string(), (today - 1, 900));
    let budget = state.pool_health(&state.caller(WIDE)).await.budget.unwrap();
    assert_eq!(budget.used_today, 0, "yesterday's use does not count");
    assert!(
        state
            .pool_health(&state.caller(SCOPED))
            .await
            .budget
            .is_none()
    );
}

#[tokio::test]
async fn health_body_discloses_no_endpoint_or_client_name() {
    let state = health_state("http://127.0.0.1:9", |_| {});
    set_util(&state, 0, 0.5, 0.5).await;
    set_util(&state, 1, 0.5, 0.5).await;
    let addr = serve(build_router(state)).await;
    for key in ["scoped", "wide", "ops", "reader"] {
        let body = get(addr, Some(("x-api-key", test_key(key))))
            .await
            .text()
            .await
            .unwrap();
        for name in [
            EP_A, EP_B, EP_OAI, SCOPED, WIDE, OPS, READER, "zulu", "sk-ant",
        ] {
            assert!(!body.contains(name), "{key}'s body names {name}: {body}");
        }
    }
}

mod headers;
mod trend;
