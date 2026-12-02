use crate::*;

// ── Client-readable pool health ─────────────────────────────────────
//
// `GET /v1/lb/health`: what a client may know about the endpoints it can be
// routed to, so a scheduler can decide before it spends a token. Unlike
// `/_stats` it is open to every client key, so it carries aggregates only:
// no endpoint or account name, no other client, no upstream header.

/// The route. Under `/v1/` because a public edge that passes only the API
/// prefix must still reach it.
pub(crate) const HEALTH_ROUTE: &str = "/v1/lb/health";

/// One rate-limit window across the caller's routable Anthropic endpoints.
#[derive(Debug, serde::Serialize)]
pub(crate) struct WindowHealth {
    /// Mean time-adjusted utilisation, 0 to 1, of the endpoints that report
    /// the window. A window that has already reset counts as 0. Null when no
    /// endpoint reports it.
    pub(crate) utilization: Option<f64>,
    /// Earliest future reset across those endpoints, Unix seconds.
    pub(crate) resets_at: Option<u64>,
}

/// The 7-day window, plus the trend figures (`pool_trend`) of the same
/// set: one JSON object.
#[derive(Debug, serde::Serialize)]
pub(crate) struct SevenDayHealth {
    #[serde(flatten)]
    pub(crate) window: WindowHealth,
    #[serde(flatten)]
    pub(crate) trend: SevenDayTrend,
}

/// The caller's own daily token budget.
#[derive(Debug, serde::Serialize)]
pub(crate) struct BudgetHealth {
    pub(crate) daily_limit: u64,
    pub(crate) used_today: u64,
    /// The next UTC midnight, Unix seconds.
    pub(crate) resets_at: u64,
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct EndpointCounts {
    /// Candidates (not hard-limited, not circuit-broken, claim not rejected)
    /// that pass the healthy filter, or, when none does, those with routing
    /// weight left, which the picker degrades into. Counted pool-wide, not
    /// per priority tier, and model-agnostic (endpoint `models` lists are not
    /// applied), so it is not the picker's exact choice; the invariant is that
    /// it is 0 exactly when the picker has nothing to serve with.
    pub(crate) available: usize,
    pub(crate) total: usize,
}

/// The document. The schema is pinned by `health_body_schema_is_pinned`
/// and documented in the README; change all three together.
#[derive(Debug, serde::Serialize)]
pub(crate) struct PoolHealth {
    /// `healthy`, `elevated`, `critical` or `exhausted`.
    pub(crate) status: &'static str,
    pub(crate) endpoints: EndpointCounts,
    pub(crate) five_hour: WindowHealth,
    pub(crate) seven_day: SevenDayHealth,
    pub(crate) emergency_brake: bool,
    /// Null when the caller has no budget.
    pub(crate) budget: Option<BudgetHealth>,
}

// ── The same view as response headers ───────────────────────────────
//
// For a person reading responses rather than a scheduler polling the route:
// the `PoolHealth` of the caller who sent the request, set on every proxied
// response and on the pool-wide 429s. Names and formats are pinned by
// `pool_headers_names_and_formats_are_pinned` and documented in the README;
// change all three together.

pub(crate) const POOL_STATUS: &str = "x-alb-pool-status";
/// `<available>/<total>`.
pub(crate) const POOL_ENDPOINTS: &str = "x-alb-pool-endpoints";
/// Utilisation 0 to 1, two decimals.
pub(crate) const POOL_UTILIZATION_5H: &str = "x-alb-pool-utilization-5h";
pub(crate) const POOL_UTILIZATION_7D: &str = "x-alb-pool-utilization-7d";
/// Unix seconds, as `anthropic-ratelimit-unified-*-reset`.
pub(crate) const POOL_RESET_5H: &str = "x-alb-pool-reset-5h";
pub(crate) const POOL_RESET_7D: &str = "x-alb-pool-reset-7d";
/// `<headroom>/<capacity>`, account-weeks, one decimal each.
pub(crate) const POOL_HEADROOM_7D: &str = "x-alb-pool-headroom-7d";
/// Account-weeks, one decimal.
pub(crate) const POOL_REFILL_24H: &str = "x-alb-pool-refill-24h";
/// Burn pace, two decimals; 1.0 is on pace for the week.
pub(crate) const POOL_PACE_24H: &str = "x-alb-pool-pace-24h";
pub(crate) const POOL_PACE_6H: &str = "x-alb-pool-pace-6h";

impl PoolHealth {
    /// The headers. A null field is left out rather than sent as 0: an
    /// unknown window must not read as an empty one. `emergency_brake` and
    /// `budget` are not carried: `status` already reads `exhausted` under the
    /// brake, and the budget is the caller's own quota, not the pool's.
    pub(crate) fn headers(&self) -> hyper::HeaderMap {
        let mut h = hyper::HeaderMap::with_capacity(10);
        h.insert(POOL_STATUS, HeaderValue::from_static(self.status));
        let endpoints = format!("{}/{}", self.endpoints.available, self.endpoints.total);
        // Digits and `/` or `.` only, so neither conversion can fail.
        if let Ok(v) = HeaderValue::from_str(&endpoints) {
            h.insert(POOL_ENDPOINTS, v);
        }
        for (window, util_name, reset_name) in [
            (&self.five_hour, POOL_UTILIZATION_5H, POOL_RESET_5H),
            (&self.seven_day.window, POOL_UTILIZATION_7D, POOL_RESET_7D),
        ] {
            if let Some(v) = window
                .utilization
                .and_then(|u| HeaderValue::from_str(&format!("{u:.2}")).ok())
            {
                h.insert(util_name, v);
            }
            if let Some(r) = window.resets_at {
                h.insert(reset_name, HeaderValue::from(r));
            }
        }
        let trend = &self.seven_day.trend;
        let figures = [
            (
                POOL_HEADROOM_7D,
                trend
                    .headroom
                    .zip(trend.capacity)
                    .map(|(h, c)| format!("{h:.1}/{c:.1}")),
            ),
            (POOL_REFILL_24H, trend.refill_24h.map(|r| format!("{r:.1}"))),
            (POOL_PACE_24H, trend.pace_24h.map(|p| format!("{p:.2}"))),
            (POOL_PACE_6H, trend.pace_6h.map(|p| format!("{p:.2}"))),
        ];
        for (name, value) in figures {
            if let Some(v) = value.and_then(|v| HeaderValue::from_str(&v).ok()) {
                h.insert(name, v);
            }
        }
        h
    }
}

impl AppState {
    /// `pool_health(caller)` as headers: the one call per response.
    pub(crate) async fn pool_headers(&self, caller: &Caller) -> hyper::HeaderMap {
        self.pool_health(caller).await.headers()
    }
}

/// Set the pool headers on a response being built, replacing any of the
/// same name.
pub(crate) fn with_pool_headers(
    mut builder: axum::http::response::Builder,
    pool: hyper::HeaderMap,
) -> axum::http::response::Builder {
    if let Some(h) = builder.headers_mut() {
        h.extend(pool);
    }
    builder
}

/// Running mean and earliest future reset of one window.
#[derive(Default)]
struct WindowAcc {
    sum: f64,
    n: u32,
    resets_at: Option<u64>,
}

impl WindowAcc {
    /// Fold one endpoint's window. `adjusted` is `effective_utilization`'s
    /// value, which is None both when the window is unknown and when it has
    /// already reset; a reset in the past tells the two apart, and a reset
    /// window has nothing used.
    fn add(&mut self, adjusted: Option<f64>, reset: Option<u64>, now: u64) {
        let past_reset = reset.is_some_and(|r| r <= now);
        if let Some(u) = adjusted.or(past_reset.then_some(0.0)) {
            self.sum += u;
            self.n += 1;
        }
        if let Some(r) = reset.filter(|&r| r > now) {
            self.resets_at = Some(self.resets_at.map_or(r, |cur| cur.min(r)));
        }
    }

    fn finish(self) -> WindowHealth {
        WindowHealth {
            utilization: (self.n > 0).then(|| self.sum / f64::from(self.n)),
            resets_at: self.resets_at,
        }
    }
}

impl AppState {
    /// The health of `caller`'s routable set: its `allowed_endpoints` when
    /// it has them, else every endpoint, read through the picker's own
    /// filter (`reachable`) so both scope the same set. Model-agnostic, as
    /// the emergency brake is. OpenAI-protocol endpoints count towards the
    /// endpoint totals but not the windows: they report no utilisation.
    pub(crate) async fn pool_health(&self, caller: &Caller) -> PoolHealth {
        let now = Self::now_epoch();
        let allowed = caller.allowed_endpoints();
        let routable = |i: EndpointIdx| self.reachable(allowed, i);

        let mut candidates = self.routing_candidates("", &[]).await;
        candidates.retain(|c| routable(c.endpoint));
        let healthy = candidates
            .iter()
            .filter(|c| self.is_healthy(c.gate, c.weight))
            .count();
        // With no healthy candidate the picker degrades into the soft-limited
        // ones that still carry weight, and serves; 0 here only when it
        // returns None.
        let available = if healthy > 0 {
            healthy
        } else {
            candidates.iter().filter(|c| c.weight > 0.0).count()
        };

        let mut total = 0;
        let (mut five_hour, mut seven_day) = (WindowAcc::default(), WindowAcc::default());
        let mut trend = TrendAcc::default();
        for (i, ep) in self.endpoints.iter().enumerate() {
            if !routable(i) {
                continue;
            }
            total += 1;
            if ep.protocol != Protocol::Anthropic {
                continue;
            }
            let info = ep.rate_info.read().await;
            let (_, _, adj_5h, adj_7d) = effective_utilization(&info, now, "");
            five_hour.add(adj_5h, info.reset_5h, now);
            seven_day.add(adj_7d, info.reset_7d, now);
            // Raw, not time-adjusted, and only accounts with their own rate
            // state: the trend sums accounts (`pool_trend`).
            if ep.has_own_rate_state() {
                trend.add(i, info.utilization_7d, info.reset_7d, now, self.soft_limit);
            }
        }
        let (five_hour, seven_day) = (five_hour.finish(), seven_day.finish());

        let emergency_brake = self.is_emergency_brake_active().await;
        // The gate's own utilization-limit check (`pre_request_gate` step 2,
        // model-agnostic here): while it refuses every request, the body
        // must not say there is room. The limit itself is not disclosed.
        let over_limit = caller.principal.role != Role::Operator
            && self.check_utilization_limit(caller, "").await.is_err();
        let status = if available == 0 || emergency_brake || over_limit {
            "exhausted"
        } else {
            health_status(binding_utilization(&five_hour, &seven_day), caller)
        };

        PoolHealth {
            status,
            endpoints: EndpointCounts { available, total },
            five_hour,
            seven_day: SevenDayHealth {
                window: seven_day,
                trend: trend.finish(&self.pool_trend, now, self.soft_limit),
            },
            emergency_brake,
            budget: self.budget_health(caller, now),
        }
    }

    /// The caller's budget from this replica's mirror, which the Redis sync
    /// raises to the fleet-wide counter each pass (`fold_budget_mirror`).
    fn budget_health(&self, caller: &Caller, now: u64) -> Option<BudgetHealth> {
        let daily_limit = caller.budget()?;
        let today = now / 86400;
        let used_today = self
            .lock_budget_usage()
            .get(caller.name())
            .filter(|(day, _)| *day == today)
            .map_or(0, |(_, used)| *used);
        Some(BudgetHealth {
            daily_limit,
            used_today,
            resets_at: (today + 1) * 86400,
        })
    }
}

/// The more utilised window decides, as `effective_utilization` decides for
/// one endpoint. No data reads as 0: the brake fails open the same way.
fn binding_utilization(five_hour: &WindowHealth, seven_day: &WindowHealth) -> f64 {
    let u = |w: &WindowHealth| w.utilization.unwrap_or(0.0);
    u(five_hour).max(u(seven_day))
}

/// `x-budget-status`'s bands and its utilization-limit upgrade, with its top
/// band named `exhausted`. Unlike the header, an operator sees the pool's real
/// band rather than a constant `healthy`: the header says how the operator's
/// own request fared, which no gate refuses, while this route reports the pool.
fn health_status(util: f64, caller: &Caller) -> &'static str {
    let band = if caller.principal.role == Role::Operator {
        pressure_band(util)
    } else {
        compute_pressure_status(util, caller)
    };
    match band {
        "emergency" => "exhausted",
        other => other,
    }
}

/// `GET /v1/lb/health`. Any authenticated principal may read it, with its key
/// in `x-api-key` or `Authorization: Bearer`; a missing or bad key is a
/// counted, throttled 401 like any other failed auth. Nothing is forwarded,
/// and the call records no usage, so it never touches the caller's budget.
pub(crate) async fn health_handler(
    State(state): State<Arc<AppState>>,
    axum::extract::ConnectInfo(client_addr): axum::extract::ConnectInfo<SocketAddr>,
    headers: hyper::HeaderMap,
) -> Response {
    // AC-8: the ONLY client_addr.ip() read in this handler.
    let client_ip = state.resolve_client_ip(client_addr.ip(), &headers);
    if !state.is_ip_allowed(&client_ip) {
        warn!(client = %client_ip, "rejected: IP not in allowlist");
        return proxy_error_response(StatusCode::FORBIDDEN, "permission_error", "forbidden");
    }
    // Bearer is accepted because nothing here is forwarded: on the native
    // proxy `Authorization` may carry a passthrough caller's upstream token,
    // which this route never sends anywhere.
    let auth = match state.authenticate_throttled(&client_ip, client_addr, &headers, true, "health")
    {
        Ok(auth) => auth,
        Err(resp) => return *resp,
    };
    let caller = RequestContext::from_request(&state, &client_ip, &headers, auth).caller;
    let health = state.pool_health(&caller).await;
    (
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        axum::Json(health),
    )
        .into_response()
}

#[cfg(test)]
mod tests;
