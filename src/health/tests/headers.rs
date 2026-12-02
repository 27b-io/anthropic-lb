//! The `x-alb-pool-*` response headers: `pool_health` on every proxied
//! response and on the two pool-wide 429s.

use super::*;
use std::collections::BTreeMap;

const POOL_HEADERS: [&str; 10] = [
    POOL_STATUS,
    POOL_ENDPOINTS,
    POOL_UTILIZATION_5H,
    POOL_RESET_5H,
    POOL_UTILIZATION_7D,
    POOL_RESET_7D,
    POOL_HEADROOM_7D,
    POOL_REFILL_24H,
    POOL_PACE_24H,
    POOL_PACE_6H,
];

const MESSAGES: &str = "/v1/messages";
const CHAT: &str = "/v1/chat/completions";

/// `health_state` without the OpenAI endpoint, so every request lands on an
/// Anthropic endpoint at `base_url` and the brake reads the whole pool.
fn anthropic_state(base_url: &str, tweak: impl FnOnce(&mut AppState)) -> Arc<AppState> {
    health_state(base_url, |s| {
        s.endpoints.truncate(2);
        tweak(s);
    })
}

/// Axum upstream that counts requests and answers each with Anthropic's SSE
/// stream (`stream`) or its JSON message. No rate-limit headers, so the
/// utilisation a test sets stays put.
async fn counting_upstream(stream: bool) -> (String, Arc<AtomicUsize>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let app = Router::new().fallback(any(move || {
        let h = h.clone();
        async move {
            h.fetch_add(1, Ordering::SeqCst);
            let (ct, body): (&str, &[u8]) = if stream {
                ("text/event-stream", MOCK_ANTHROPIC_SSE.as_bytes())
            } else {
                ("application/json", ANTHROPIC_OK_BODY)
            };
            ([(axum::http::header::CONTENT_TYPE, ct)], body).into_response()
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}"), hits)
}

/// POST to `path` as client `key`, streaming or not.
async fn post(addr: SocketAddr, path: &str, key: &str, stream: bool) -> reqwest::Response {
    let body = serde_json::json!({
        "model": "claude-sonnet-4-6",
        "max_tokens": 1,
        "stream": stream,
        "messages": [{"role": "user", "content": "hi"}],
    });
    let req = Client::new().post(format!("http://{addr}{path}"));
    let req = if path == CHAT {
        req.header("authorization", format!("Bearer {}", test_key(key)))
    } else {
        req.header("x-api-key", test_key(key))
    };
    req.json(&body).send().await.unwrap()
}

/// Every `x-alb-pool-*` header on `resp`, by name. Panics on a repeated one.
fn pool_headers_of(resp: &reqwest::Response) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (k, v) in resp.headers() {
        if k.as_str().starts_with("x-alb-pool-") {
            let prev = out.insert(k.to_string(), v.to_str().unwrap().to_owned());
            assert!(prev.is_none(), "{k} sent twice");
        }
    }
    out
}

/// What the headers must read for a `GET /v1/lb/health` body.
fn expected_from_body(body: &serde_json::Value) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    out.insert(
        POOL_STATUS.to_owned(),
        body["status"].as_str().unwrap().to_owned(),
    );
    out.insert(
        POOL_ENDPOINTS.to_owned(),
        format!(
            "{}/{}",
            body["endpoints"]["available"], body["endpoints"]["total"]
        ),
    );
    for (window, util, reset) in [
        ("five_hour", POOL_UTILIZATION_5H, POOL_RESET_5H),
        ("seven_day", POOL_UTILIZATION_7D, POOL_RESET_7D),
    ] {
        if let Some(u) = body[window]["utilization"].as_f64() {
            out.insert(util.to_owned(), format!("{u:.2}"));
        }
        if let Some(r) = body[window]["resets_at"].as_u64() {
            out.insert(reset.to_owned(), r.to_string());
        }
    }
    let seven = &body["seven_day"];
    if let (Some(h), Some(c)) = (seven["headroom"].as_f64(), seven["capacity"].as_f64()) {
        out.insert(POOL_HEADROOM_7D.to_owned(), format!("{h:.1}/{c:.1}"));
    }
    if let Some(r) = seven["refill_24h"].as_f64() {
        out.insert(POOL_REFILL_24H.to_owned(), format!("{r:.1}"));
    }
    for (field, name) in [("pace_24h", POOL_PACE_24H), ("pace_6h", POOL_PACE_6H)] {
        if let Some(p) = seven[field].as_f64() {
            out.insert(name.to_owned(), format!("{p:.2}"));
        }
    }
    out
}

async fn health_body(addr: SocketAddr, key: &str) -> serde_json::Value {
    get(addr, Some(("x-api-key", test_key(key))))
        .await
        .json()
        .await
        .unwrap()
}

#[test]
fn pool_headers_names_and_formats_are_pinned() {
    let health = PoolHealth {
        status: "elevated",
        endpoints: EndpointCounts {
            available: 3,
            total: 4,
        },
        five_hour: WindowHealth {
            utilization: Some(0.7449),
            resets_at: Some(1_764_590_400),
        },
        seven_day: SevenDayHealth {
            window: WindowHealth {
                utilization: Some(0.41),
                resets_at: Some(1_764_892_800),
            },
            trend: SevenDayTrend {
                capacity: Some(66.6),
                headroom: Some(14.9),
                refill_24h: Some(9.9),
                pace_24h: Some(0.79),
                pace_6h: Some(0.5),
            },
        },
        emergency_brake: false,
        budget: Some(BudgetHealth {
            daily_limit: 5,
            used_today: 1,
            resets_at: 9,
        }),
    };
    let got: Vec<(String, String)> = health
        .headers()
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap().to_owned()))
        .collect();
    let want: Vec<(String, String)> = [
        ("x-alb-pool-status", "elevated"),
        ("x-alb-pool-endpoints", "3/4"),
        ("x-alb-pool-utilization-5h", "0.74"),
        ("x-alb-pool-reset-5h", "1764590400"),
        ("x-alb-pool-utilization-7d", "0.41"),
        ("x-alb-pool-reset-7d", "1764892800"),
        ("x-alb-pool-headroom-7d", "14.9/66.6"),
        ("x-alb-pool-refill-24h", "9.9"),
        ("x-alb-pool-pace-24h", "0.79"),
        ("x-alb-pool-pace-6h", "0.50"),
    ]
    .iter()
    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
    .collect();
    assert_eq!(got, want, "brake and budget are not carried");
}

#[test]
fn pool_headers_omit_null_fields() {
    let health = PoolHealth {
        status: "healthy",
        endpoints: EndpointCounts {
            available: 2,
            total: 2,
        },
        five_hour: WindowHealth {
            utilization: None,
            resets_at: Some(7),
        },
        seven_day: SevenDayHealth {
            window: WindowHealth {
                utilization: Some(0.0),
                resets_at: None,
            },
            trend: SevenDayTrend {
                capacity: Some(1.8),
                headroom: Some(0.0),
                refill_24h: Some(0.0),
                pace_24h: None,
                pace_6h: Some(0.0),
            },
        },
        emergency_brake: false,
        budget: None,
    };
    let h = health.headers();
    assert!(!h.contains_key(POOL_UTILIZATION_5H));
    assert!(!h.contains_key(POOL_RESET_7D));
    assert_eq!(h[POOL_RESET_5H], "7");
    assert_eq!(h[POOL_UTILIZATION_7D], "0.00", "a known 0 is still sent");
    assert!(!h.contains_key(POOL_PACE_24H));
    assert_eq!(h[POOL_PACE_6H], "0.00");
    assert_eq!(h[POOL_HEADROOM_7D], "0.0/1.8");
    assert_eq!(h[POOL_REFILL_24H], "0.0");

    // An empty set: none of the trend headers.
    let mut empty = health;
    empty.seven_day.trend = SevenDayTrend::default();
    let h = empty.headers();
    for name in [
        POOL_HEADROOM_7D,
        POOL_REFILL_24H,
        POOL_PACE_24H,
        POOL_PACE_6H,
    ] {
        assert!(!h.contains_key(name), "{name}");
    }
}

/// Streaming and non-streaming, on both forwarding surfaces: the pool
/// headers equal the route's body for the same caller and routing state,
/// `x-budget-status` is still there, and the upstream saw one request.
#[tokio::test]
async fn pool_headers_on_every_forwarded_response_match_the_health_route() {
    for (path, stream) in [
        (MESSAGES, false),
        (MESSAGES, true),
        (CHAT, false),
        (CHAT, true),
    ] {
        let (upstream, hits) = counting_upstream(stream).await;
        let state = anthropic_state(&upstream, |s| s.soft_limit = 0.9);
        let (_, r7a) = set_util(&state, 0, 0.62, 0.30).await;
        let (_, r7b) = set_util(&state, 1, 0.80, 0.10).await;
        let now = AppState::now_epoch();
        state
            .apply_pool_snapshots(now, &opening_snapshots(now, r7a, r7b))
            .await;
        let addr = serve(build_router(state.clone())).await;

        let resp = post(addr, path, "wide", stream).await;
        assert_eq!(resp.status(), 200, "{path} stream={stream}");
        // The served account's band, whichever one served: unchanged.
        let budget_status = resp.headers()["x-budget-status"].to_str().unwrap();
        assert!(
            ["healthy", "elevated"].contains(&budget_status),
            "{path} stream={stream}: x-budget-status {budget_status}"
        );
        let got = pool_headers_of(&resp);
        resp.bytes().await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1, "{path} stream={stream}");

        let body = health_body(addr, "wide").await;
        assert_eq!(
            got,
            expected_from_body(&body),
            "{path} stream={stream}: {body}"
        );
        assert_eq!(
            got.len(),
            POOL_HEADERS.len(),
            "{path} stream={stream}: every field is known here"
        );
        assert_eq!(got[POOL_STATUS], "elevated", "{path} stream={stream}");
        assert_eq!(got[POOL_ENDPOINTS], "2/2", "{path} stream={stream}");
        assert_eq!(
            got[POOL_UTILIZATION_5H], "0.71",
            "{path} stream={stream}: mean of 0.62 and 0.80"
        );
        assert_eq!(
            got[POOL_HEADROOM_7D], "1.4/1.8",
            "{path} stream={stream}: 2 × 0.9 less 0.30 and 0.10"
        );
        assert_eq!(
            got[POOL_PACE_24H], "0.78",
            "{path} stream={stream}: EP_A burned 0.2 of 1.8, EP_B fell"
        );
    }
}

/// Allowed set with room, every other endpoint hard-limited: healthy, and
/// only the allowed endpoint counts.
#[tokio::test]
async fn pool_headers_read_healthy_when_only_the_out_of_set_endpoints_are_spent() {
    for path in [MESSAGES, CHAT] {
        let (upstream, _) = counting_upstream(false).await;
        let state = anthropic_state(&upstream, |_| {});
        set_util(&state, 0, 0.2, 0.1).await;
        set_util(&state, 1, 0.99, 0.99).await;
        state.endpoints[1]
            .rate_info
            .write()
            .await
            .hard_limited_until = Some(Instant::now() + Duration::from_secs(3600));
        let addr = serve(build_router(state.clone())).await;

        let resp = post(addr, path, "scoped", false).await;
        assert_eq!(resp.status(), 200, "{path}");
        let got = pool_headers_of(&resp);
        assert_eq!(got[POOL_STATUS], "healthy", "{path}");
        assert_eq!(got[POOL_ENDPOINTS], "1/1", "{path}");
        assert_eq!(got[POOL_UTILIZATION_5H], "0.20", "{path}: EP_B left out");
        assert_eq!(got, expected_from_body(&health_body(addr, "scoped").await));
    }
}

/// Allowed set spent, the rest healthy: the pool-exhaustion 429 reads
/// exhausted, while an unscoped caller sees the room it has.
#[tokio::test]
async fn pool_exhaustion_429_carries_the_callers_exhausted_view() {
    for path in [MESSAGES, CHAT] {
        let (upstream, hits) = counting_upstream(false).await;
        let state = anthropic_state(&upstream, |_| {});
        set_util(&state, 0, 0.2, 0.1).await;
        set_util(&state, 1, 0.2, 0.1).await;
        state.endpoints[0]
            .rate_info
            .write()
            .await
            .hard_limited_until = Some(Instant::now() + Duration::from_secs(3600));
        let addr = serve(build_router(state.clone())).await;

        let resp = post(addr, path, "scoped", false).await;
        assert_eq!(resp.status(), 429, "{path}");
        let got = pool_headers_of(&resp);
        let json = parse_wire_error_envelope(resp).await;
        assert_eq!(json["error"]["message"], "exhausted all endpoints");
        assert_eq!(hits.load(Ordering::SeqCst), 0, "{path}");
        assert_eq!(got[POOL_STATUS], "exhausted", "{path}");
        assert_eq!(got[POOL_ENDPOINTS], "0/1", "{path}");
        assert_eq!(got, expected_from_body(&health_body(addr, "scoped").await));

        let wide = post(addr, path, "wide", false).await;
        assert_eq!(wide.status(), 200, "{path}");
        assert_eq!(pool_headers_of(&wide)[POOL_ENDPOINTS], "1/2", "{path}");
    }
}

#[tokio::test]
async fn emergency_brake_429_carries_the_pool_headers() {
    for path in [MESSAGES, CHAT] {
        let (upstream, hits) = counting_upstream(false).await;
        let state = anthropic_state(&upstream, |_| {});
        set_util(&state, 0, 0.89, 0.2).await;
        set_util(&state, 1, 0.90, 0.2).await;
        let addr = serve(build_router(state.clone())).await;

        let resp = post(addr, path, "wide", false).await;
        assert_eq!(resp.status(), 429, "{path}");
        let got = pool_headers_of(&resp);
        let json = parse_wire_error_envelope(resp).await;
        assert_eq!(
            json["error"]["message"],
            "emergency: all accounts near exhaustion"
        );
        assert_eq!(hits.load(Ordering::SeqCst), 0, "{path}");
        assert_eq!(got[POOL_STATUS], "exhausted", "{path}");
        assert_eq!(got[POOL_ENDPOINTS], "2/2", "{path}");
        assert_eq!(got, expected_from_body(&health_body(addr, "wide").await));
    }
}

/// A window no endpoint reports is left out, never sent as 0 or empty.
#[tokio::test]
async fn pool_headers_omit_windows_no_endpoint_reports() {
    let (upstream, _) = counting_upstream(false).await;
    let state = anthropic_state(&upstream, |_| {});
    let addr = serve(build_router(state.clone())).await;
    let resp = post(addr, MESSAGES, "wide", false).await;
    assert_eq!(resp.status(), 200);
    let got = pool_headers_of(&resp);
    assert_eq!(
        got.keys().map(String::as_str).collect::<Vec<_>>(),
        [POOL_ENDPOINTS, POOL_STATUS],
        "{got:?}"
    );
    assert!(got.values().all(|v| !v.is_empty()));
    assert_eq!(got, expected_from_body(&health_body(addr, "wide").await));
}

#[tokio::test]
async fn pool_headers_disclose_no_endpoint_or_client_name() {
    let (upstream, _) = counting_upstream(false).await;
    let state = anthropic_state(&upstream, |_| {});
    set_util(&state, 0, 0.5, 0.5).await;
    set_util(&state, 1, 0.5, 0.5).await;
    let addr = serve(build_router(state)).await;
    for key in ["scoped", "wide", "ops"] {
        for path in [MESSAGES, CHAT] {
            let resp = post(addr, path, key, false).await;
            assert_eq!(resp.status(), 200, "{key} {path}");
            let got = pool_headers_of(&resp);
            assert!(!got.is_empty(), "{key} {path}");
            for (k, v) in &got {
                for name in [EP_A, EP_B, EP_OAI, SCOPED, WIDE, OPS, READER, "zulu"] {
                    assert!(!v.contains(name), "{key} {path}: {k} names {name}");
                }
            }
        }
    }
}

/// A coordination store that cannot be reached: the request is served, the
/// snapshot figures are there, and pace is left out until a cache exists,
/// then served from it.
#[tokio::test]
async fn pool_headers_serve_without_a_reachable_coordination_store() {
    let (upstream, hits) = counting_upstream(false).await;
    let unreachable = RedisClient::new(
        RedisConfig::from_url("redis://127.0.0.1:9").unwrap(),
        None,
        None,
        None,
    );
    let state = anthropic_state(&upstream, |s| {
        s.soft_limit = 0.9;
        s.redis = Some(unreachable);
        s.redis_ever_connected = AtomicBool::new(false);
    });
    let (_, r7a) = set_util(&state, 0, 0.5, 0.3).await;
    let (_, r7b) = set_util(&state, 1, 0.5, 0.1).await;
    let addr = serve(build_router(state.clone())).await;

    // The off-path refresh returns at once and leaves nothing behind.
    let now = AppState::now_epoch();
    tokio::time::timeout(Duration::from_secs(1), state.refresh_pool_trend(now))
        .await
        .expect("refresh never waits on an unreachable store");

    let resp = post(addr, MESSAGES, "wide", false).await;
    assert_eq!(resp.status(), 200);
    let got = pool_headers_of(&resp);
    assert_eq!(got[POOL_HEADROOM_7D], "1.4/1.8");
    assert_eq!(got[POOL_REFILL_24H], "0.0");
    assert!(!got.contains_key(POOL_PACE_24H) && !got.contains_key(POOL_PACE_6H));

    // A cache computed before the store went away is still served.
    state
        .apply_pool_snapshots(now, &opening_snapshots(now, r7a, r7b))
        .await;
    state.refresh_pool_trend(now + 120).await;
    let resp = post(addr, MESSAGES, "wide", false).await;
    assert_eq!(resp.status(), 200);
    let got = pool_headers_of(&resp);
    assert_eq!(got[POOL_PACE_24H], "0.78");
    assert!(got.contains_key(POOL_PACE_6H));
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}
