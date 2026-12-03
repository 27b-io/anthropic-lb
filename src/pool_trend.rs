use crate::*;

// ── Pool trend: 7-day headroom and burn pace ────────────────────────
//
// The `seven_day` figures `pool_health` adds to the health body and the
// `x-alb-pool-*` headers, in account-weeks: one account's whole weekly quota
// (utilisation 0 to 1) is one account-week, of which each account can route
// up to the `soft_limit` ceiling. They sum RAW `utilization_7d`
// clamped at the ceiling, unlike the window's `utilization`, which is a mean
// of time-adjusted values: the ceiling is where an account leaves the healthy
// set, so usage past it is no routable headroom.
//
// Pace needs history, which the per-account rate keys (latest reading only)
// do not hold. So once per 5-minute bucket one instance sharing the
// coordination store writes a pool snapshot, every account's (utilisation,
// reset), kept about 25 h. Off the request path, at most once a minute,
// each instance reads the snapshots that open its 6 h and 24 h windows and
// caches every endpoint's burn; a request only sums that cache over its
// caller's set. No store, or a cache gone stale, leaves pace null.

/// One snapshot per this many seconds, fleet-wide.
const SNAPSHOT_BUCKET_SECS: u64 = 300;
/// The 24 h window plus its 1 h look-back, with room to spare.
const SNAPSHOT_TTL_SECS: i64 = 25 * 3600;
/// Burns are recomputed at most this often per instance.
const REFRESH_SECS: u64 = 60;
/// A cache older than this is not served: pace is left out instead.
const CACHE_STALE_SECS: u64 = 300;
/// A window opens on the latest snapshot in the hour before its start, so
/// a gap in snapshots shorter than that does not blank the figure.
const WINDOW_LOOKBACK_SECS: u64 = 3600;
pub(crate) const BURN_6H_SECS: u64 = 6 * 3600;
pub(crate) const BURN_24H_SECS: u64 = 24 * 3600;
/// Accounts whose reset is this close count towards `refill_24h`.
const REFILL_SECS: u64 = 24 * 3600;
const DAY_SECS: f64 = 86_400.0;
const WEEK_DAYS: f64 = 7.0;

/// One account's 7-day reading: raw utilisation and reset (Unix seconds).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub(crate) struct Reading {
    pub(crate) u: f64,
    pub(crate) reset: Option<u64>,
}

impl Reading {
    /// The raw all-traffic 7-day utilisation and the 7-day reset, as
    /// `/metrics` exports them, so the figures match what is graphed from
    /// it. The Fable band is not an all-traffic claim and never moves it.
    pub(crate) fn of(info: &RateLimitInfo) -> Option<Self> {
        info.utilization_7d.map(|u| Reading {
            u,
            reset: info.reset_7d,
        })
    }
}

/// Every account's reading at `at` (Unix seconds), keyed by endpoint name,
/// which is the account's name in the shared keyspace.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct PoolSnapshot {
    pub(crate) at: u64,
    pub(crate) accounts: HashMap<String, Reading>,
}

pub(crate) fn pool_snapshot_key(bucket: u64) -> String {
    format!("alb:pool_snap:{bucket}")
}

/// What one account added to the pool's clamped utilisation over a window
/// of `window` seconds, from its reading now and at the window's start.
///
/// The window rolled when the reset moved later by more than the window
/// itself: then only the post-roll usage counts, and the pre-roll part is
/// dropped. A reset that moved later by less is upstream jitter, not a roll.
/// A fall without a roll reads 0, and no reading at the start reads 0, so
/// the first window after a deploy does not count all usage as burn.
pub(crate) fn account_burn(now: Reading, then: Option<Reading>, window: u64, ceiling: f64) -> f64 {
    let Some(then) = then else {
        return 0.0;
    };
    let now_clamped = now.u.min(ceiling);
    let rolled = matches!(
        (now.reset, then.reset),
        (Some(n), Some(t)) if n > t.saturating_add(window)
    );
    if rolled {
        now_clamped
    } else {
        (now_clamped - then.u.min(ceiling)).max(0.0)
    }
}

/// Where a window's opening snapshot may sit: `[now - window - 1h,
/// now - window]`, Unix seconds.
fn window_start(now: u64, window: u64) -> Option<std::ops::RangeInclusive<u64>> {
    let end = now.checked_sub(window)?;
    Some(end.saturating_sub(WINDOW_LOOKBACK_SECS)..=end)
}

/// Every endpoint's burn over `window`, by endpoint index, against the
/// latest snapshot in `window_start`. None when there is no such snapshot:
/// the window cannot be measured yet.
pub(crate) fn window_burns(
    readings: &[(&str, Option<Reading>)],
    snapshots: &[PoolSnapshot],
    now: u64,
    window: u64,
    ceiling: f64,
) -> Option<Vec<f64>> {
    let range = window_start(now, window)?;
    let opening = snapshots
        .iter()
        .filter(|s| range.contains(&s.at))
        .max_by_key(|s| s.at)?;
    Some(
        readings
            .iter()
            .map(|(name, r)| {
                r.map_or(0.0, |r| {
                    account_burn(r, opening.accounts.get(*name).copied(), window, ceiling)
                })
            })
            .collect(),
    )
}

/// Per-endpoint burns, as of `at`.
struct BurnCache {
    at: u64,
    burn_6h: Option<Vec<f64>>,
    burn_24h: Option<Vec<f64>>,
}

/// The instance's trend state on `AppState`.
#[derive(Default)]
pub(crate) struct PoolTrend {
    cache: Mutex<Option<BurnCache>>,
    /// Unix seconds of the last refresh attempt.
    last_refresh: AtomicU64,
}

impl PoolTrend {
    /// The cached burns summed over `members` (endpoint indices), as
    /// `(burn_6h, burn_24h)`. None for a window not yet measurable, and for
    /// both when the cache is missing or older than `CACHE_STALE_SECS`.
    fn burns(&self, members: &[EndpointIdx], now: u64) -> (Option<f64>, Option<f64>) {
        let cache = lock_recovering(&self.cache, "pool_trend.cache");
        let Some(c) = cache
            .as_ref()
            .filter(|c| now.saturating_sub(c.at) <= CACHE_STALE_SECS)
        else {
            return (None, None);
        };
        let sum = |burns: &Option<Vec<f64>>| {
            burns
                .as_ref()
                .map(|b| members.iter().filter_map(|&i| b.get(i)).sum())
        };
        (sum(&c.burn_6h), sum(&c.burn_24h))
    }
}

/// The `seven_day` trend figures of one caller's account set. All null when
/// the set is empty: an unknown pool must not read as a spent one.
#[derive(Debug, Default, PartialEq, Serialize)]
pub(crate) struct SevenDayTrend {
    /// Account-weeks, one decimal: ceiling × accounts with a 7-day reading.
    pub(crate) capacity: Option<f64>,
    /// Account-weeks, one decimal: capacity less the clamped utilisation.
    pub(crate) headroom: Option<f64>,
    /// Account-weeks, one decimal: clamped utilisation of the accounts that
    /// reset within 24 hours.
    pub(crate) refill_24h: Option<f64>,
    /// Two decimals: the last 24 h of burn as a share of a week's capacity.
    /// 1.0 spends every account to the ceiling exactly once a week.
    pub(crate) pace_24h: Option<f64>,
    /// Two decimals: as `pace_24h`, over the last 6 h.
    pub(crate) pace_6h: Option<f64>,
}

/// Accumulates a caller's account set in `pool_health`'s endpoint walk.
#[derive(Default)]
pub(crate) struct TrendAcc {
    members: Vec<EndpointIdx>,
    used: f64,
    refill: f64,
}

impl TrendAcc {
    /// Fold endpoint `i`'s reading. An endpoint with none is not in the set.
    /// A reading whose reset has passed still counts as read, as `/metrics`
    /// exports it, until the account's next response or probe evicts the
    /// expired claim; only `refill_24h` skips a past reset.
    pub(crate) fn add(&mut self, i: EndpointIdx, reading: Option<Reading>, now: u64, ceiling: f64) {
        let Some(Reading { u, reset }) = reading else {
            return;
        };
        let clamped = u.min(ceiling);
        self.members.push(i);
        self.used += clamped;
        if reset.is_some_and(|r| r > now && r - now <= REFILL_SECS) {
            self.refill += clamped;
        }
    }

    pub(crate) fn finish(self, trend: &PoolTrend, now: u64, ceiling: f64) -> SevenDayTrend {
        let capacity = ceiling * self.members.len() as f64;
        if capacity <= 0.0 {
            return SevenDayTrend::default();
        }
        let (burn_6h, burn_24h) = trend.burns(&self.members, now);
        // A window's burn scaled to a day, then to a week of capacity.
        let pace =
            |burn: f64, window: u64| round2(burn * DAY_SECS / window as f64 * WEEK_DAYS / capacity);
        SevenDayTrend {
            capacity: Some(round1(capacity)),
            // Never below 0 by construction; the floor stops a float sum of
            // N clamped accounts that lands a hair over c·N from reading -0.0.
            headroom: Some(round1((capacity - self.used).max(0.0))),
            refill_24h: Some(round1(self.refill)),
            pace_24h: burn_24h.map(|b| pace(b, BURN_24H_SECS)),
            pace_6h: burn_6h.map(|b| pace(b, BURN_6H_SECS)),
        }
    }
}

fn round1(x: f64) -> f64 {
    (x * 10.0).round() / 10.0
}

fn round2(x: f64) -> f64 {
    (x * 100.0).round() / 100.0
}

impl AppState {
    /// Every endpoint's name and 7-day reading, by index. Only endpoints
    /// with their own rate state have one: OpenAI-protocol and passthrough
    /// endpoints report none.
    async fn pool_readings(&self) -> Vec<(&str, Option<Reading>)> {
        let mut out = Vec::with_capacity(self.endpoints.len());
        for ep in &self.endpoints {
            let reading = if ep.has_own_rate_state() {
                Reading::of(&*ep.rate_info.read().await)
            } else {
                None
            };
            out.push((ep.name.as_str(), reading));
        }
        out
    }

    /// Recompute the cached burns from `snapshots` and the readings now.
    pub(crate) async fn apply_pool_snapshots(&self, now: u64, snapshots: &[PoolSnapshot]) {
        let readings = self.pool_readings().await;
        let ceiling = self.soft_limit;
        let cache = BurnCache {
            at: now,
            burn_6h: window_burns(&readings, snapshots, now, BURN_6H_SECS, ceiling),
            burn_24h: window_burns(&readings, snapshots, now, BURN_24H_SECS, ceiling),
        };
        *lock_recovering(&self.pool_trend.cache, "pool_trend.cache") = Some(cache);
    }

    /// The off-path half, run by the Redis sync task after a successful rate
    /// sync (so this instance's readings are the fleet's): store this
    /// bucket's snapshot unless one is already stored, then recompute the
    /// burns. At most once per `REFRESH_SECS`; a no-op without a coordination
    /// store. A failed read keeps the old cache, which goes stale on its own.
    /// A clock that steps back does not hold the refresh off.
    pub(crate) async fn refresh_pool_trend(&self, now: u64) {
        let Some(redis) = self.coordination_redis() else {
            return;
        };
        let last = self.pool_trend.last_refresh.load(Ordering::Relaxed);
        if (last..last.saturating_add(REFRESH_SECS)).contains(&now) {
            return;
        }
        self.pool_trend.last_refresh.store(now, Ordering::Relaxed);

        self.write_pool_snapshot(redis, now).await;

        let keys: Vec<String> = [BURN_6H_SECS, BURN_24H_SECS]
            .into_iter()
            .filter_map(|w| window_start(now, w))
            .flat_map(|r| {
                (r.start() / SNAPSHOT_BUCKET_SECS..=r.end() / SNAPSHOT_BUCKET_SECS)
                    .map(pool_snapshot_key)
            })
            .collect();
        let values = match redis.mget::<Vec<Option<String>>, _>(keys.clone()).await {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, "pool snapshot read failed, pace served from cache until stale");
                return;
            }
        };
        let snapshots: Vec<PoolSnapshot> = keys
            .iter()
            .zip(&values)
            .filter_map(|(key, json)| match serde_json::from_str(json.as_deref()?) {
                Ok(s) => Some(s),
                Err(e) => {
                    warn!(key, error = %e, "unreadable pool snapshot skipped");
                    None
                }
            })
            .collect();
        self.apply_pool_snapshots(now, &snapshots).await;
    }

    /// SET NX, so the first instance in a bucket writes it and the rest
    /// leave it. A pool with no 7-day reading yet writes nothing: an empty
    /// snapshot would later read as "no reading" for every account.
    async fn write_pool_snapshot(&self, redis: &RedisClient, now: u64) {
        let accounts: HashMap<String, Reading> = self
            .pool_readings()
            .await
            .into_iter()
            .filter_map(|(name, r)| Some((name.to_owned(), r?)))
            .collect();
        if accounts.is_empty() {
            return;
        }
        let json = match serde_json::to_string(&PoolSnapshot { at: now, accounts }) {
            Ok(j) => j,
            Err(e) => {
                warn!(error = %e, "pool snapshot not serialised");
                return;
            }
        };
        let key = pool_snapshot_key(now / SNAPSHOT_BUCKET_SECS);
        let stored: Result<Option<String>, fred::error::RedisError> = redis
            .set(
                key.as_str(),
                json,
                Some(Expiration::EX(SNAPSHOT_TTL_SECS)),
                Some(SetOptions::NX),
                false,
            )
            .await;
        if let Err(e) = stored {
            warn!(key, error = %e, "pool snapshot write failed, retried next refresh");
        }
    }
}

#[cfg(test)]
mod tests;
