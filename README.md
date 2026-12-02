# anthropic-lb

<div align="center">

**Load-balancing reverse proxy for multiple Anthropic API accounts.**

[![Crates.io](https://img.shields.io/crates/v/anthropic-lb.svg)](https://crates.io/crates/anthropic-lb)
[![CI](https://github.com/27b-io/anthropic-lb/actions/workflows/ci.yml/badge.svg)](https://github.com/27b-io/anthropic-lb/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[Quick Start](#quick-start) · [Configuration](#configuration) · [Client Setup](#client-setup) · [Security](#security) · [Upstreams](#openai-compatible-upstreams)

</div>

---

## Overview

Routes requests across multiple Anthropic accounts using dynamic capacity-based selection. Tracks utilization per account via Anthropic's rate-limit headers and prefers the one with the most headroom. When an account gets rate-limited (429), it cools down and traffic rotates to the next.

```
                        ┌──────────────────┐
                        │   anthropic-lb    │
  Client ──► auth ──────┤                  ├──► Account A (util: 0.12) ──► api.anthropic.com
             + budget   │  weighted-bucket │
             + backpres │  routing by      ├──► Account B (util: 0.67)
             check      │  headroom        │
                        │                  ├──► Account C (429 — cooling)
                        └────────┬─────────┘
                                 │
                            shadow log
                          + token tracking
                          + Redis sync (opt)
```

| Feature | Description |
|:--------|:------------|
| **Weighted routing** | Headroom-proportional bucket hashing with client affinity |
| **Per-claim utilization** | Model-aware 7d claim windows (e.g. Sonnet vs Opus sub-budgets) |
| **Soft utilization ceiling** | Accounts above `soft_limit` excluded from routing, breaking sticky affinity |
| **Time-adjusted utilization** | Discounts utilization near window reset; accounts about to reset get more traffic |
| **Status-based routing** | Parses API status headers — `warning`/`throttled`/`rejected` enforce utilization floors |
| **429 rotation** | Rate-limited accounts cool down, traffic shifts instantly |
| **5xx retry** | Automatic retry on 500/502/503/504/529 (picks different account) |
| **Token tracking** | Per-account and per-client input/output/cache token counters, plus a per-(client, model) breakdown (`anthropic_client_model_token_usage_total{client,model,type}`) for model-mix and API-price attribution, and the same breakdown for tokens served on paid extra usage (`anthropic_overage_token_usage_total{client,model,type}`) |
| **Client budgets** | Daily per-client token budgets with automatic reset |
| **Utilization limits** | Per-client utilization ceiling — 429 when all Anthropic endpoints exceed limit |
| **Operator bypass** | Designated client bypasses all budget, utilization, and emergency checks |
| **Emergency brake** | Auto-block all non-operator traffic when all Anthropic endpoints exceed threshold |
| **Distributed state** | Optional Redis/Valkey backend for cross-replica budget + hard-limit sync |
| **Auto-cache** | Injects prompt caching beta header automatically |
| **Shadow logging** | Optional JSONL file with request metadata, tokens, latency |
| **Model routing** | Per-account model allowlists with wildcard prefix matching |
| **Client identification** | Via `X-Client-ID` header or IP-based mapping |
| **Streaming** | SSE/streaming responses flow through with usage extraction (streams from `openai` endpoints are forwarded but not debited — see [What doesn't translate](#what-doesnt-translate)) |
| **State persistence** | Utilization + reset times + status survive restarts |
| **OpenAI-compatible endpoints** | Route to OpenAI-format APIs as first-class endpoints (`protocol = "openai"`) |
| **~6 MB binary** | Zero runtime dependencies |

---

## Quick Start

```bash
cargo install anthropic-lb

cp config.toml.example config.toml
# Edit config.toml with your account tokens

anthropic-lb config.toml
```

Or build from source:

```bash
cargo build --release
./target/release/anthropic-lb config.toml
```

---

## Configuration

```toml
listen = "127.0.0.1:8082"
rate_limit_cooldown_secs = 60
probe_interval_secs = 300

# Authentication — per-client keys. The key IS the identity: the matched
# entry's name becomes client_id, and x-client-id is ignored.
# [[clients]]
# name = "alice"
# key = "<openssl rand -hex 32>"
# models = ["claude-sonnet-*", "claude-haiku-*"]  # optional; empty = all

# LEGACY single shared secret. Mutually exclusive with [[clients]] —
# configuring both fails startup.
# proxy_key = "<openssl rand -hex 32>"

# Startup FAILS unless [[clients]], proxy_key, or this flag is set.
# Trusted-network-only (NetworkPolicy / tailnet) — never on a public ingress.
# allow_unauthenticated = true

# IP allowlist (optional — omit to allow all source IPs)
# allowed_ips = ["100.64.0.0/10", "10.0.0.0/8"]

# Load balancers whose x-forwarded-for is trusted (optional). Client IP =
# rightmost XFF entry not in this list when the TCP peer is listed;
# otherwise the peer address, and the header is ignored.
# trusted_proxies = ["192.0.2.0/24"]

# Failed-auth throttle: after this many failures per client IP inside the
# window, further invalid credentials get 429 + retry-after. Valid credentials
# always pass so one caller cannot lock out authenticated NAT/LB neighbours.
# 0 disables.
# auth_failure_limit = 10
# auth_failure_window_secs = 300

# Auto-inject prompt caching beta header (default: true)
# auto_cache = true

# Shadow log — JSONL file with request metadata (optional)
# shadow_log = "shadow.jsonl"

# Utilization soft ceiling (0.0–1.0). Accounts above this are excluded
# from routing unless all accounts exceed it. Default: 0.90
# soft_limit = 0.90

# Per-client daily token budgets (optional)
# [client_budgets]
# "alice" = 5000000    # 5M tokens/day
# "bob" = 1000000      # 1M tokens/day

# Per-client utilization limits (optional, 0.0–1.0)
# Client gets 429 when ALL model-compatible Anthropic endpoints exceed their limit.
# [client_utilization_limits]
# "alice" = 0.85
# "bob" = 0.95

# Operators — bypass all budget, utilization, and emergency checks
# operators = ["ops", "claude"]

# Emergency brake — auto-block non-operator traffic when all Anthropic
# endpoints exceed this threshold (OpenAI endpoints carry no rate-limit
# data and are excluded). Default: 0.88
# emergency_threshold = 0.88

# Redis/Valkey for distributed state across replicas (optional)
# Supports redis:// (plaintext) and rediss:// (TLS)
# redis_url = "redis://redis.example.com:6379"

# IP-to-client-name mapping (optional, fallback when no X-Client-ID header)
# Values must be non-empty, trimmed, and not a reserved name ("-", "_operator",
# "_other") — rejected at startup.
# [client_names]
# "192.0.2.10" = "alice-desktop"
# "192.0.2.11" = "bob-laptop"

[[endpoints]]
name = "primary"
token = "sk-ant-oat01-..."
# protocol = "anthropic"   # default; "openai" for OpenAI-compatible upstreams
# models = ["claude-sonnet-4-6", "claude-opus-*"]

[[endpoints]]
name = "secondary"
token = "sk-ant-api03-..."
```

### Config Reference

| Field | Type | Default | Description |
|:------|:-----|:--------|:------------|
| `listen` | `String` | — | Bind address (e.g. `"127.0.0.1:8082"`) |
| `rate_limit_cooldown_secs` | `u64` | `5` | Fallback cooldown after a capacity 429 when upstream sends no usable `retry-after` (burst 429s use their own 5→60s backoff). Must be `1..=86400`; a value outside it is rejected at startup |
| `probe_interval_secs` | `u64` | `300` | Seconds between utilization probes (0 = disabled) |
| `clients[].name` | `String` | — | Identity this credential resolves to — becomes `client_id`. Must match `^[a-z0-9][a-z0-9_-]{0,62}$`; names starting with `_` are reserved |
| `clients[].key` | `String` | — | Per-client secret (`x-api-key`; also `Bearer` on `/v1/chat/completions`). At least 32 characters; held only as a digest |
| `clients[].models` | `[String]` | `[]` | Models this client may request (empty = all; `*` suffix wildcards) |
| `clients[].preferred_endpoints` | `[String]` | `[]` | Pin this client to named endpoint(s); spills to the full pool when none is healthy (incl. at paid overage). Names are startup-validated |
| `clients[].allowed_endpoints` | `[String]` | `[]` | Hard allow-list (empty = no restriction): every pick, retry and rotation for this client stays inside these endpoints, whatever state the pool is in. When none of them can serve, the client gets the same refusal a whole pool in that state gives (429 `rate_limit_error` "exhausted all endpoints" for spent or rate-limited accounts, the transient 503 for transport failures, the model-unsupported 404 or fast-mode 400 when every allowed account has refused the model or fast mode); it never spills. `preferred_endpoints` must lie inside it and keeps its soft meaning there, spilling only to the rest of the allow-list. Names are startup-validated. A client-store record for the same name keeps the file's list, and its pins outside the list are dropped with a warning; a store-only client has none. Serving log lines carry `pin=allowed` for this client (`allowed-pinned` / `allowed-spilled` when it also has `preferred_endpoints`). Pool-wide gates (emergency brake, `client_utilization_limits`) still read the whole pool |
| `proxy_key` | `String?` | `None` | **Legacy** shared secret. Mutually exclusive with `[[clients]]` |
| `allow_unauthenticated` | `bool` | `false` | The one escape hatch from default-deny: boot with no credentials at all. Trusted-network-only; incompatible with configured credentials |
| `allowed_ips` | `[String]?` | `None` | IP/CIDR allowlist (unset = **allow all**) |
| `trusted_proxies` | `[String]?` | `None` | IPs/CIDRs of load balancers whose `x-forwarded-for` is honoured (unset = header ignored) |
| `forward_caller_identity` | `bool` | `false` | Relay caller-identity headers (`x-forwarded-for`, `x-real-ip`, `forwarded`, `true-client-ip`, `x-client-id`, `x-agent-id`, `x-session-id`) to the upstream; off = stripped once the proxy has used them (see *Real client IP behind a load balancer*) |
| `auth_failure_limit` | `u32` | `10` | Failed-auth attempts per client IP inside the window before further invalid credentials get 429; valid credentials always pass (0 = throttle off) |
| `auth_failure_window_secs` | `u64` | `300` | Failed-auth throttle window |
| `auto_cache` | `bool` | `true` | Inject prompt caching beta header |
| `shadow_log` | `String?` | `None` | Path to JSONL shadow log file |
| `debug_log` | `String?` | `None` | Path to an additional `debug`-level `tracing` log file (see [Logging](#logging)); the stdout stream stays at `info` regardless |
| `soft_limit` | `f64` | `0.90` | Utilization ceiling — accounts above are excluded from routing |
| `client_names` | `{IP: name}` | `{}` | IP → client ID mapping |
| `client_budgets` | `{name: tokens}` | `{}` | Daily token budget per client |
| `client_utilization_limits` | `{name: f64}` | `{}` | Per-client utilization ceiling (0.0–1.0) |
| `operators` | `Vec<String>` | `[]` | Client IDs that bypass all enforcement |
| `admin_readers` | `Vec<String>` | `[]` | Client IDs granted `/_stats` + `/metrics` (and, like any credential, `GET /v1/lb/health`) — every proxied `/v1` surface answers 403. The role for a scrape or a dashboard. Requires `[[clients]]`; a name in both `admin_readers` and `operators` is a startup error |
| `strategy` | `String` | `dynamic-capacity-v1` | Routing strategy (see note below) |
| `emergency_threshold` | `f64` | `0.88` | Utilization threshold for emergency brake |
| `redis_url` | `String?` | `None` | Redis/Valkey URL for distributed state |
| `expose_upstream_ratelimit_headers` | `bool` | `false` | Reflect upstream `anthropic-ratelimit-*` headers to callers — they reveal the pooled capacity of every account, so enable on trusted networks only |
| `allowed_client_betas` | `[String]?` | built-in list | Client `anthropic-beta` flags forwarded upstream on OAuth endpoints (`*` suffix wildcard); a configured list **replaces** the built-in default — copy the defaults alongside additions. Unlisted flags are dropped, logged, and counted (`anthropic_beta_flag_dropped_total`) so a caller can't activate arbitrary beta features against the operator's accounts. A drop also strips any top-level body field belonging to a dropped flag (`anthropic_beta_body_field_stripped_total`), so a paired beta degrades off instead of failing the request |
| `endpoints[].name` | `String` | — | Display name for the endpoint |
| `endpoints[].protocol` | `String` | `"anthropic"` | `"anthropic"` (default) or `"openai"` |
| `endpoints[].base_url` | `String?` | `https://api.anthropic.com` | Base URL; required and must be `https://` for `openai` |
| `endpoints[].token` | `String` | — | API key, OAuth token, or `"passthrough"` |
| `endpoints[].models` | `[String]` | `[]` | Model allowlist (empty = all) |
| `endpoints[].priority` | `u32` | `0` | Priority tier (lower tried first) |
| `endpoints[].fable_included` | `bool` | `true` | Plan includes Fable band; set `false` for Pro / standard Team |
| `endpoints[].allow_nonstandard_host` | `bool` | `false` | Allow an `anthropic` endpoint whose `base_url` host isn't `api.anthropic.com` — without it startup fails, because the endpoint token would be sent to that host |
| `session_registry_max` | `usize` | `1000` | Max live-session entries tracked for `/_stats` `sessions` (0 = disabled) |
| `session_registry_ttl_secs` | `u64` | `1800` | Seconds after a session's last request before its entry is evicted |
| `client_store.poll_url` | `String` | — | Read ordinary clients from a client store polled at this URL (see [Client store](#client-store-client_store)). Requires `[[clients]]` |
| `client_store.token` | `String?` | `None` | Sent as `Authorization: Bearer` on every poll; only over `https://` |
| `log_sink.url` | `String?` | `None` | Also POST every stdout log line, batched as JSON lines, to this `http(s)://` collector (see [Logging](#logging)). A URL carrying credentials is refused at startup |

> [!NOTE]
> **Strategy normalization**: Both `"dynamic-capacity"` and `"dynamic-capacity-v1"` are accepted in config, but the runtime normalizes to `"dynamic-capacity-v1"` in logs and `/_stats` output. Similarly, `"sticky-weighted"` normalizes to `"sticky-weighted-v2"`.

### Token Types

| Prefix | Auth method | Notes |
|:-------|:------------|:------|
| `passthrough` | Caller's headers | Exact match, checked before prefix dispatch; forwards client auth as-is |
| `sk-ant-oat*` | `Authorization: Bearer` | OAuth token; beta headers injected automatically |
| Any other token | `x-api-key` | Standard API keys, and anything not matching the OAuth prefix |

> [!TIP]
> Use `passthrough` when clients have their own Anthropic credentials and you only want load-balancing without token injection.
> A model rejection (`404 model: …`) or an out-of-extra-usage `400` from a passthrough endpoint describes the caller's own plan, so it reaches the caller unchanged: the proxy neither re-sends it to another account nor marks the endpoint for other callers.

### Model Routing

Restrict endpoints to specific models with the `models` field:

```toml
[[endpoints]]
name = "opus-only"
token = "sk-ant-oat01-..."
models = ["claude-opus-*"]  # Wildcard prefix match

[[endpoints]]
name = "sonnet-only"
token = "sk-ant-api03-..."
models = ["claude-sonnet-4-6"]  # Exact match

[[endpoints]]
name = "general"
token = "sk-ant-oat01-..."
# Empty models = serves all models
```

When a request specifies a model, only accounts whose `models` list matches (exact or prefix wildcard) are considered. Accounts with an empty `models` list serve all models.
A server-side refusal fallback (`fallbacks`) could be served by a model this
list does not name, so when the chosen endpoint or the client (see
`[[clients]]` below) has a non-empty `models` list, the proxy strips the
top-level `fallbacks` field and a refusal is returned as a refusal.
The same rule covers `/v1/chat/completions` requests forwarded to a
`protocol = "openai"` endpoint: they lose the body-level fallback lists an
OpenAI-compatible gateway may honour (`fallbacks`, `context_window_fallbacks`,
`content_policy_fallbacks` and `router_settings_override`). Only the client's
lists go, so fallbacks configured on the gateway itself still apply.
`router_settings_override` is dropped whole, including any retry, timeout or
routing settings it carries.

---

## Client Setup

### Local / trusted network (no credentials)

Set `allow_unauthenticated = true` — startup **fails** without a credential
otherwise, and the flag logs a warning at boot naming the risk. This mode is
for networks where access control already exists outside the proxy (a
Kubernetes NetworkPolicy, a tailnet). Point Claude Code at the proxy:

```bash
export ANTHROPIC_BASE_URL=http://localhost:8082
```

Clients can use their own OAuth login (`claude login`) or set a dummy `ANTHROPIC_API_KEY` — either way the proxy strips client auth and injects the real account token.

### Authenticated clients (`[[clients]]`)

Give each caller its own key. The key **is** the identity:

```toml
[[clients]]
name = "alice"
key = "<openssl rand -hex 32>"
models = ["claude-sonnet-*", "claude-haiku-*"]   # optional; empty = all models

[[clients]]
name = "bob"
key = "<openssl rand -hex 32>"
```

```bash
export ANTHROPIC_BASE_URL=https://your-proxy.example.com
export ANTHROPIC_API_KEY=<that client's key>
```

Claude Code sends it as `x-api-key`; the proxy validates it and swaps in the real account token, so no Anthropic credentials or OAuth login are needed on the client. `/v1/chat/completions` additionally accepts `Authorization: Bearer <key>`, since OpenAI SDKs send nothing else.

> [!IMPORTANT]
> With `[[clients]]` configured, **`x-client-id` and the `client_names` IP map are ignored entirely** — `client_id` comes from the verified credential. That is what makes per-client budgets, utilization ceilings, operator status, model allow-lists and response-cache tenancy enforceable rather than advisory: all five key on `client_id`.

Once started, the proxy holds client keys only as SHA-256 digests: a presented key is digested and looked up. A presented key shorter than 32 characters never matches. Names must match `^[a-z0-9][a-z0-9_-]{0,62}$`, and names starting with `_` are reserved for internal labels. Startup rejects anything that would otherwise fail silently at runtime: duplicate names, duplicate keys, a name with stray whitespace, and any `client_budgets` / `client_utilization_limits` / `operators` / `admin_readers` / `[response_cache].clients` entry naming no configured client. That last class matters — an unknown client passes the budget and utilization checks, so a one-character typo would mean *unlimited* spend with no log line and no metric.

`[[clients]]` is also incompatible with `token = "passthrough"` endpoints, and that combination is rejected at startup. Passthrough forwards the caller's auth headers upstream untouched, but under `[[clients]]` those headers carry the caller's *proxy* credential — forwarding them would hand every client key to the upstream.

### Legacy shared secret (`proxy_key`)

```toml
proxy_key = "your-secret-key-here"
```

One secret for everyone, sent as `x-api-key`. It authenticates but does **not** identify — every caller presents the same string, so `client_id` still comes from the client-asserted `X-Client-ID` header and a per-client model allow-list would be defeated by editing one header.

**Migration is a flag day, not a rolling cutover.** Setting both `proxy_key` and `[[clients]]` is rejected at startup with a named error rather than silently precedence-ordered — a half-applied migration cannot leave the weaker scheme quietly in force, but it also means there is no window where both credentials are accepted. Plan for it:

1. Mint one key per caller and stage it wherever each caller reads its credential from.
2. In a single config change, delete `proxy_key` and add the `[[clients]]` table; restart.
3. Flip every caller to its own key in the same maintenance window. Anything still sending the old shared secret gets a `401` from the moment the new config is live.

Keep the previous config to hand: rolling back is the same single-step swap in reverse.

> [!WARNING]
> Under `[[clients]]`, `/_stats` and `/metrics` require an **operator** credential (a client named in `operators`) — a plain client key gets `403`, no key gets `401`. If a Prometheus scrape, an uptime check, or a Kubernetes `httpGet` probe hits this proxy unauthenticated today, it will start failing — give those callers an operator key in the same change, or a failing probe becomes a restart loop. Under `allow_unauthenticated` both surfaces stay open (a `warn` fires at most once per route per 5 minutes so a scraper can't drown the log).

### Client Identification

With `[[clients]]`: the authenticated principal's `name`. Full stop.

Without it (legacy / open), identity is resolved from the request:

1. **`X-Client-ID` header** — explicit, takes priority
2. **`client_names` IP mapping** — fallback based on source IP
3. **`"-"`** — default when neither is set

Per-client token usage and budget status appear in `/_stats`.

### Per-client model allow-lists

`clients[].models` restricts which models a client may request, using the same exact-match + `*`-suffix wildcard semantics as `endpoints[].models`. Empty or absent = all models allowed. A non-empty list, on a client or an endpoint, never matches a model containing `,`, because an OpenAI-compatible upstream may read it as several models.

A request for a model outside the list is rejected with **403** — a policy denial, distinct from the 429s that mean "capacity, try later" — and counted as `anthropic_client_model_denied_total{client,model}`. Operators bypass it, as they do every other gate check. The check sits in `pre_request_gate`, which both `/v1/messages` and `/v1/chat/completions` route through, so it covers both surfaces.

To deny a client every model, set `models = [""]`. The single empty pattern matches no model, so every proxied `/v1` request from that client gets 403 while its credential still authenticates (`GET /v1/lb/health` still answers) — useful for a principal that should only read the admin surfaces. Do not write `models = []` for this: `[]`, like an omitted `models`, allows all models.

It **fails closed** on a model it cannot read. The proxy takes the model from the top-level `model` key of a JSON body; a multipart upload, or a route that nests the model elsewhere (`/v1/messages/batches` puts it under `requests[].params.model`), yields no model — and a client that has an allow-list is then denied rather than waved through. Clients with no allow-list are unaffected. Any other body that does not parse is refused before this check (see §Credential-path hardening).


### Client store (`[client_store]`)

A client store keeps the ordinary clients of a fleet in one place, so a key, a budget or a model list changes without a redeploy. The proxy reads it and never writes it: every instance polls the store and enforces what it receives. [`docs/client-store.md`](docs/client-store.md) is the protocol, and `tests/client-store/` the corpus a store and this reader both pass.

```toml
operators = ["ops"]
admin_readers = ["scraper"]

[[clients]]          # operators and admin readers stay in this file
name = "ops"
key = "<openssl rand -hex 32>"

[[clients]]
name = "scraper"
key = "<openssl rand -hex 32>"
models = [""]

[client_store]
poll_url = "https://store.example.com/_clients/poll"
token = "<the store's reader token>"   # optional; sent only over https
```

The store sends two things. The **document** grants: clients, their keys (as SHA-256 digests) and their policies. The **restrictions** deny: disabled names and revoked key digests. A document replaces the one held once it passes its checks; restrictions are merged into what the instance holds and never replaced, so a store that loses or rewinds a restriction cannot lift it on a running instance. Operators and admin readers live only in this file: a store can neither grant nor restrict them.

**It fails closed.** Until an instance holds a complete set of restrictions, it serves no ordinary client, keys from this file included; operators and admin readers work from the start. It is *loaded* once it also holds a document. Before that, an ordinary key, or a key that matches nothing yet, gets `503` with `retry-after: 1`, which never counts toward the failed-auth throttle. At boot the listener opens after the first answered poll, or after 3 seconds without one, so a store outage cannot hold the port shut. `GET /_ready` answers `200` once loaded and `503` until then. It needs no credential and is exempt from `allowed_ips`, so a readiness probe from the node can call it; it reveals nothing but that one bit. Polls run every 5 seconds, every second while unloaded.

| Refusal | Status | Body `error.message` |
|---|---|---|
| A disabled name, for every key of it, store or file | 403 | `client_disabled` |
| A store client whose policy fails this instance's checks: every key of the name | 403 | `client_quarantined` |
| An ordinary key before a complete set of restrictions; any unmatched key while unloaded | 503 | `client table not loaded yet` |

A name in both this file and the document is one client: keys from both authenticate, and the document's policy governs them. The file keeps only what the document's schema has no field for, the guard policy. A revoked digest refuses only a store key, and a disabled name refuses every key of an ordinary client of that name. A pin to an endpoint this instance lacks is dropped with a warning. `[response_cache].clients` may name a store client; its tenant stays inert until the client is loaded.

What an instance holds is saved beside the state file, as `<config>.client-store.json`, at every change, and a change is enforced only once it is saved, so a restart resumes no less than was enforced. A save that fails removes the file instead, so a restart waits for the store, and the `resume_unsaved` alert stands until a later save lands. Two cases are exceptions. A file that can be neither written nor durably removed is logged as an error, and the change is enforced anyway, so a restart in that state may resume less. A disk that hangs holds back new changes on that instance until it answers, and each part's last good arrival stops advancing meanwhile. A process restarted with that file in place resumes from it after the same checks, and counts as loaded only if the saved restrictions are complete.

Every install logs the document's exact bytes as base64, with its version and digest, and every change of restrictions logs the full set held, with its completeness mark and set hash; both are logged again once a day. Each line carries at most 9 KiB of the text, under 16 KiB in all, and the lines of one set reassemble into its set text. The `anthropic_client_store_*` series on `/metrics` export the document and records versions held and the hash of the set held (as labels), whether the instance is loaded, every alert (`anthropic_client_store_alert{alert}`: `store_behind`, `store_edited`, `clock_skew`, `restrictions_behind`, `restrictions_partial`, `enabled_ahead`, `document_refused`, `restrictions_refused`, `privileged_name`, `quarantined`, `revoked_outside_store`, `resume_unsaved`), the quarantined clients, unmatched disabled names (a count and at most 5 names), each part's last good arrival, refusals by reason, and one `anthropic_client_store_toml_client{client}` series per ordinary client in this file.

---

## Security

> [!IMPORTANT]
> **Authentication is default-deny.** A config with neither `[[clients]]` nor `proxy_key` **fails startup** with a named error. The single escape hatch is `allow_unauthenticated = true`, which boots with a startup warning and is meant for networks where access control exists outside the proxy (NetworkPolicy, tailnet) — never a public ingress. A misconfigured deploy is a crash loop, not a silently open proxy.

| Layer | Config | Effect | Unset behaviour |
|:------|:-------|:-------|:----------------|
| **Listen binding** | `listen = "127.0.0.1:8082"` | Only accepts connections on that interface | — (required) |
| **IP allowlist** | `allowed_ips = ["100.64.0.0/10"]` | Rejects unlisted source IPs (403) | **allow all** |
| **Per-client keys** | `[[clients]]` | Requires a per-client credential; identity = the credential (401) | **startup error** (unless `allow_unauthenticated`) |
| **Proxy key** (legacy) | `proxy_key = "<64 hex>"` | Requires a single shared `x-api-key` (401) | **startup error** (unless `allow_unauthenticated`) |
| **Admin surfaces** | `operators = ["ops"]` | `/_stats` + `/metrics` need an operator credential (401/403) | no one can read them under `[[clients]]` |
| **Read-only principal** | `admin_readers = ["vmagent"]` | Same two surfaces plus `GET /v1/lb/health`; every proxied `/v1` route answers 403 | scrapes need an operator key, which bypasses every limit |
| **Failed-auth throttle** | `auth_failure_limit` / `auth_failure_window_secs` | Further invalid credentials get 429 + `retry-after` per client IP after repeated failures; valid credentials always pass | on (10 / 300s) |
| **Trusted proxies** | `trusted_proxies = ["192.0.2.0/24"]` | Real client IP recovered from `x-forwarded-for` behind a listed LB | header ignored |
| **Caller-identity privacy** | `forward_caller_identity = false` | Caller IP and `x-client-id`/`x-agent-id`/`x-session-id` headers dropped before the upstream request | **stripped** |
| **Browser-context headers** | always | `origin`, `referer` and `sec-fetch-*` dropped before the upstream request: a forwarded `Origin` makes Anthropic answer a browser caller's valid request with a CORS 401 | **stripped** |
| **Model allow-list** | `clients[].models` | Rejects models outside a client's list (403) | all models |

IP check runs first, then the credential check; failed credentials are subject to the throttle. All apply to every route including `/_stats` and `/metrics`. Credentials are held and matched as digests. Startup rejects any configured credential shorter than 32 characters (generate with `openssl rand -hex 32`), and a presented credential that short never matches.

**TLS terminates at the ingress.** The proxy speaks plain HTTP and its container port must never be published directly to the internet — put it behind a TLS-terminating load balancer or ingress, list that LB in `trusted_proxies`, and let the ingress carry the certificate. Bearer credentials without TLS are credentials in cleartext.

### Admin surfaces are operator- and reader-only

`/_stats` disclosures are a reconnaissance report for anyone planning to spend the pool: raw `client_id`s, agent/session prefixes, models, **endpoint account names**, token counts, per-account utilisation and budgets. So under `[[clients]]` both `/_stats` and `/metrics` answer only to a client named in `operators` or `admin_readers` — unauthenticated gets `401`, a valid credential in neither list gets `403`. Under legacy `proxy_key` the (single) key holder is the operator by construction. Under `allow_unauthenticated` both surfaces serve, and unauthenticated access logs at `warn` — rate-limited to once per route per 5 minutes, so the open posture stays visible without a per-scrape firehose.

**Give a scrape `admin_readers`, not `operators`.** The two roles reach the same two surfaces, but `operators` also bypasses the model allow-list, the daily budget, the utilization ceiling and the emergency brake — so a monitoring credential handed out as an operator is unmetered authority to spend the pool, and any `client_budgets` entry written for that name is dead config the gate never reads. An `admin_readers` principal gets `403` on every proxied `/v1` surface before endpoint selection, so it cannot reach an upstream at all; it can read `GET /v1/lb/health`, which forwards nothing. Use it for Prometheus/vmagent, uptime checks and Grafana datasources; keep `operators` for the human who genuinely needs the bypass. A name may appear in one list or the other, never both, and `admin_readers` requires `[[clients]]` — under legacy `proxy_key` there is no per-principal identity to scope, so configuring it is a startup error rather than a control that quietly does nothing.

### Real client IP behind a load balancer

Behind a GCLB/Cloudflare/ingress, the TCP peer is the LB — without XFF handling, IP allowlists degenerate to "allow the LB", per-IP throttles rate-limit the LB, and every log line records the LB. Configure `trusted_proxies` with the LB's address range; the client IP then becomes the **rightmost `x-forwarded-for` entry not itself in `trusted_proxies`** — the last hop an attacker cannot append to. From any peer *not* in the list the header is ignored entirely (never trusted, never logged as authoritative), and malformed entries fall back to the peer address.

Those headers stop here. Once the client IP is resolved, the proxy drops `x-forwarded-for`, `x-real-ip`, `forwarded`, `true-client-ip` and its own `x-client-id`, `x-agent-id`, `x-session-id` from the upstream request on both forward paths, so a pooled-account request upstream is not labelled with the caller behind the proxy. `forward_caller_identity = true` restores relaying. Two things this does not cover. Edge-added `cf-*` headers (`cf-connecting-ip` carries the same caller IP) are the ingress's to strip, not the proxy's ([#166](https://github.com/27b-io/anthropic-lb/issues/166)): the Cloudflare Worker does, a plain cloudflared tunnel does not, so on that path the caller IP still reaches the upstream. And Claude Code's native `x-claude-code-session-id` passes through untouched pending [#171](https://github.com/27b-io/anthropic-lb/issues/171).

> [!IMPORTANT]
> Behind a load balancer, **`[[clients]]` credentials are the identity**. The `client_names` IP map is a lab-only convenience: it maps *source addresses*, and once traffic arrives through an LB the recovered XFF address is only as trustworthy as the LB's own header hygiene. Do not hang budgets or operator status on `client_names` on a public ingress.

### Failed-auth throttling

This in-process throttle bounds the volume of detailed `401` responses; it does not reduce credential-comparison throughput. Credential-stuffing and request-rate controls belong at the public ingress. After `auth_failure_limit` failures from one client IP inside `auth_failure_window_secs`, further **invalid** credentials from that IP get `429` with `retry-after`. Credential comparison runs first, before the throttle check, so a known-good principal still passes when NATs and load balancers collapse unrelated callers onto one resolved address. Successful requests do not clear the shared IP's failure window, so invalid traffic remains throttled until expiry. This trade relies on the enforced `MIN_KEY_LEN = 32`; if the credential floor is lowered, the throttle check should run before credential comparison instead. Failures are counted in `anthropic_auth_failures_total{route,cred}` and logged with the resolved client IP plus, because every caller behind a NAT gateway or TCP-forwarding VIP resolves to one address, the attribution the IP cannot give: the actual TCP `peer` socket address (IP:port — distinct from the resolved client IP once `trusted_proxies` is in play), the header shape the credential arrived in (`cred`: `none` / `x-api-key` / `bearer` / `auth-other`), a one-way 12-hex `key_fp` of the presented value for `x-api-key`/`bearer` (never the value or any prefix of it — `auth-other` gets no fingerprint, since there is no bare credential to hash), and the `ua` clipped to 64 chars. The user-agent is deliberately not a metric label: its series would be claimed by whoever fails first on a public ingress. To check whether a suspect key is the one being rejected, fingerprint it the same way and compare: `python3 -c 'import hashlib,sys; print(hashlib.blake2s(b"anthropic-lb/auth-fp\x1f" + sys.argv[1].encode()).hexdigest()[:12])' "$KEY"`. The throttle table is bounded (4096 IPs), so the tracking structure itself cannot be flooded into an OOM — and eviction is threat-aware: expired windows are purged first, then the least-established live entry (lowest failure count, oldest window as tie-breaker) is evicted, so a flood of fresh failures cannot flush an active lockout to reset it.

### Credential-path hardening

The proxy forwards operator OAuth/API tokens upstream, so the paths a request
can steer are locked down by default:

- **Endpoint hosts are pinned.** An `anthropic`-protocol endpoint whose
  `base_url` host isn't `api.anthropic.com` fails startup validation —
  a typo'd or tampered URL would ship the account token to that host.
  Deliberate mirrors opt in per endpoint with `allow_nonstandard_host = true`.
- **Redirects are never followed.** The upstream HTTP client uses
  `redirect::Policy::none()`; a `3xx` from an upstream surfaces to the caller
  as a `502` with a distinct log line instead of re-sending credentials to
  the `Location` target.
- **Unreadable bodies are refused.** On the Anthropic surface (every route
  but `/v1/chat/completions`, which answers invalid JSON with its own `400`),
  a non-empty request body that does not parse as JSON gets a
  `400 invalid_request_error` before routing, whatever its path or
  `Content-Type`, and is logged at `warn` with its client and path. Other JSON
  decoders read a model out of some bodies this proxy's parser refuses (a lone
  surrogate escape, a UTF-8 BOM, trailing bytes), so forwarding one would let
  the upstream act on a model the proxy never routed or gated on. A multipart
  upload (`/v1/files`) passes: it opens with its `--` boundary line, and no
  JSON text starts with `--`. The proxy decodes no content coding, so a
  non-empty body under any `Content-Encoding` but `identity`, or any
  `Transfer-Encoding` but `chunked`, gets the same `400` first: its raw bytes
  are not what the upstream would read.
- **Response headers are allow-listed.** Only `content-type`,
  `content-length`, `cache-control`, `request-id`, `retry-after`, and
  `x-should-retry` are reflected to callers (plus the proxy's own
  `x-budget-status` and `x-alb-pool-*` headers, see
  [Pool health](#pool-health-get-v1lbhealth)).
  `anthropic-ratelimit-*` (the pooled capacity of every account),
  `set-cookie`, and org-identifying headers are stripped;
  `expose_upstream_ratelimit_headers = true` restores the ratelimit
  passthrough for trusted networks.
- **Client beta flags are allow-listed.** On OAuth endpoints, client
  `anthropic-beta` values outside `allowed_client_betas` are dropped before
  forwarding, logged at `warn`, and counted in
  `anthropic_beta_flag_dropped_total{flag}`. The built-in default covers the
  flags the proxy itself needs, the flag families Claude Code sends, and
  `fast-mode-*`; the authoritative list is `DEFAULT_CLIENT_BETA_ALLOWLIST`
  in `src/utilization.rs`. Known body pairings — top-level ones degrade quietly
  when their flag is dropped (next bullet); nested ones still `400`, which is
  why their flags stay on the default list:
  - `context-management-*` ↔ top-level `context_management`
  - `fast-mode-*` ↔ top-level `speed: "fast"`
  - `dangerous-tool-use-*` + `auto-mode-classifier-*` ↔ top-level `safeguards`
  - `server-side-fallback-*` ↔ top-level `fallbacks`
  - *(nested)* `mid-conversation-tool-changes-*`, `per-turn-control-*`,
    `timing-*` ↔ `tool_addition`/`tool_removal` blocks and
    `output_config.effort`/`timing` on the `role: "system"` entry in `messages`
  - *(nested)* `thinking-display-updates-*`, `thinking-binding-controls-*` ↔
    `thinking.display`, `thinking.block_binding`
- **A dropped flag takes its body field with it.** Some beta families pair a
  header flag with a top-level request-body field that only exists when the
  flag is declared (the top-level pairings above). Forwarding
  that field without its flag is a hard upstream `400`, not a quiet downgrade,
  so when the filter drops anything the proxy also removes every top-level
  body field that is neither base `/v1/messages` schema nor owned by a flag
  that survived the SAME request. Scoped to `/v1/messages` and
  `/v1/messages/count_tokens` — every other route forwards its body
  byte-for-byte whatever the filter did to the header. Retained fields are
  spliced through as their original bytes, so nothing below the top level is
  reformatted.

  The keep-side depends on `BETA_BODY_FIELDS` being **total** over the
  allow-list: a surviving flag protects its body field only if a row claims
  it, and a family with no row would have its field deleted out from under a
  caller entitled to use it. A build-time test enforces that. If a flag
  survives that has no row at all — an operator's custom
  `allowed_client_betas` carrying a family this binary predates — the proxy
  cannot tell that family's fields from an orphan's, so it forwards the body
  untouched and forgoes the degrade for that request. Restoring a stripped
  feature therefore needs BOTH an allow-list entry and a `BETA_BODY_FIELDS`
  row: the allow-list stops the header being dropped, the row is what protects
  the body half. The feature turns off; the request still
  works — including for a beta family this proxy has never heard of, with no
  allow-list change. Strips are counted in
  `anthropic_beta_body_field_stripped_total{field}` and warned on first
  sighting; a non-zero rate means a paired family is in live traffic and
  needs both an allow-list entry and a row. A flag named `_other`, or a field
  named `_other` or `_invalid` (and `__other`, … likewise), is labelled with
  one extra leading `_`, so the `_other` label only ever means overflow and
  `_invalid` only a name the sanitiser rejected. Nested pairings
  (`extended-cache-ttl-*` → `cache_control.ttl`, and the per-turn family's
  fields inside `messages`) are out of scope — they are on the default
  allow-list and so are never dropped.
- **Fast mode routes around non-entitled orgs.** Fast mode is an
  org-level entitlement, and a pool can span several Anthropic orgs. When an
  account answers a `speed: "fast"` request with the upstream `400` "Fast
  mode is not enabled for your organization", the proxy rotates that request
  to another account and marks the endpoint fast-mode-disabled for 15
  minutes (`anthropic_fast_mode_disabled_total{account}` on `/metrics`,
  `fast_mode_disabled_remaining_secs` on `/_stats`). Later fast requests skip
  it — a client pinned to it via `preferred_endpoints` spills to the general
  pool — while requests without `speed: "fast"` keep using it. The proxy
  never strips `speed` to get around a non-entitled org: once every eligible
  account has answered with that `400`, the client gets a `400` with the
  upstream's error type and message rather than a silent downgrade or a
  synthetic `429`. A fast-mode `400` beside accounts that are merely
  rate-limited stays a retryable `429`, since those accounts may serve the
  request once they recover. The first
  such request gets the upstream response itself; while the marks last, the
  proxy answers with the same type and message and no upstream headers. A
  `passthrough` endpoint is never marked: it sends the caller's own
  credential, so its `400` is about the caller's org and reaches that caller
  unchanged.
- **A fast-mode `429` is forwarded to the caller, not treated as account
  exhaustion.** Fast mode (`speed: "fast"`) bills against its own rate bucket,
  separate from the account's 5h/7d windows, so a `429` on a fast request does
  not cool the account or rotate to another one — the caller gets the `429`
  with upstream's `retry-after`, exactly as a direct Anthropic client would.
  Without this, one client looping fast requests would hard-limit every
  account in turn and deny standard-speed traffic to everyone else. Occurrences
  are counted as `anthropic_fast_mode_429_total{account}`. Transient *burst*
  `429`s (`x-should-retry` with no `retry-after` and no rate-limit headers) are
  excluded: those are per-minute limits on the account itself, so they keep
  their usual backoff and rotation whatever speed was requested.
- **`speed` on a model that does not support it is dropped, not fatal.**
  Some models reject a top-level `speed` of any value with a `400` ("`'<model>'`
  does not support the `speed` parameter"), on every account. On
  `/v1/messages` and `/v1/messages/count_tokens` the proxy removes `speed` and
  re-sends once to the same account, and the request is served at standard
  speed. Nothing is cached or marked, and the `400` itself does not rotate the
  request to another account. If the re-send then gets a `429` or `5xx`, normal
  rotation applies, and the next account receives the body without `speed`. A
  `passthrough` endpoint forwards the `400` unchanged. Occurrences are counted
  as `anthropic_speed_unsupported_total{model}`.

### Known Limitations

- **Client ID spoofing (legacy configs only)**: without `[[clients]]`, the `x-client-id` header takes priority over the `client_names` IP mapping, so any authenticated client can claim any identity — including an operator name, another client's budget, or another client's response-cache tenant. Configure `[[clients]]` to close this; it is the reason that mode exists.
- **Emergency brake is model-blind**: The brake evaluates worst-case utilization across all model claims. If sonnet is exhausted but haiku has headroom, the brake blocks all traffic including haiku. This is intentional fail-safe behavior.

---

## Guardrails

An optional content-inspection layer scans each request for leaked secrets and
PII before it is forwarded upstream. It is **opt-in at build time** and **shadow
mode by default** — it counts and annotates, but blocks nothing, until you have
measured false-positive rates on your own traffic.

### Building with the guard

The layer lives behind the `guard` cargo feature and is **off by default**:

```bash
cargo build --release                    # no guard; unchanged behaviour, no extra deps
cargo build --release --features guard   # guard compiled in
```

With the feature off, the scanner crates are not compiled and request handling
is byte-for-byte unchanged. The two scanners are pure Rust (no C/C++ build
dependency): a secrets scanner over a bundled gitleaks/kingfisher ruleset, and a
PII scanner (emails, cards, IPs, JWTs, national ids, provider API-key shapes).

### What it scans

Only the **newest `user` turn** of the request body — the freshest untrusted
content: its `text` blocks, the text of its `document` and `search_result`
blocks, and the same inside its `tool_result` blocks. For a `document` that is a
`text` source's `data`, a `content` source's string or `text` blocks, and the
`title` and `context` of any document; for a `search_result`, its `text` blocks,
`title` and `source`; and a `text` field on any block. Those are the retrieval and web-fetch paths, where
indirect prompt injection arrives. The `system` prompt is never scanned (it is
operator-trusted and a known false-positive surface). Detection is strictly
read-only: the body forwarded upstream is byte-identical to what the client
sent, so prompt-cache prefixes and routing are never disturbed. To bound
hot-path latency, at most 32 KiB of that content is scanned per request; a
larger newest turn has its tail left unscanned (surfaced as `truncated` in the
guard log).

Scanning is content-driven: a proxied request is scanned when its JSON body
carries a Messages-shaped `messages` **array** — `/v1/messages`,
`/v1/messages/count_tokens`, and `/v1/chat/completions`. A request with no
body, such as `GET /v1/models`, has nothing to scan and passes through.

On `/v1/chat/completions` the body is scanned after translation to the Messages
shape, but judged **readable** on the body the client sent. The translator is
lossy in three places — a non-array `messages`, a `tool` message's non-string
`content` or a `tool` content part's fields other than `text`, and a
malformed `image_url` part all collapse to empty before the scanner sees them —
so a document that is unreadable on the wire would otherwise read as clean,
which is worse than reading as unscanned.

Content the Messages shape does not carry is not scanned: fields translation
drops outright (`messages[].name`, the top-level `user`), content the scanner
cannot read as text (images, and `document` blocks with a `base64`, `url` or
`file` source — PDF bytes, or content not in the request at all), blocks with
no text field (`tool_reference` tool names, `browser_state` tab titles and
URLs), older turns, and a body with no `messages` field at all
(`/v1/complete`'s `prompt`, batch requests). Those are **coverage** limits —
the guard read the document and there was nothing in it that it reads.

A `messages` the scanner cannot **read** is a different thing, and is treated as
one: an element that is not an object, a `role` that is absent, not a string, or
not `user`/`assistant`, or a newest-turn `content` that is present in a shape the
scanner cannot walk (an object, a text block whose `text` is not a string, a
`tool_result` whose content is neither string nor block array, a `document` or
`search_result` in a shape the API does not define), or a content block of a
type the scanner does not know that carries a `text`, `content`, `source`,
`title`, `context`, `refusal` or `thinking` field. That last pair covers the
OpenAI `refusal` and `thinking` content parts: the scanner does not read them
as text, but an OpenAI-compatible upstream may render them as model-visible
text in any role. Those are not "nothing to scan" — the guard could not tell what it was looking at, and under
`block` they fail closed (below). Note an absent field is not the same as a
present unreadable one: absent content cannot be hiding anything.

### Per-client policy

Each client sets its policy under `[[clients]]`:

```toml
[[clients]]
name = "alice"
key  = "<openssl rand -hex 32>"
guard = "annotate"   # "off" | "annotate" | "block"  (default: "annotate")
```

- `off` — skip scanning entirely.
- `annotate` (**default**) — scan, count, and log findings, but always forward
  the request. Shadow mode.
- `block` — reject a request carrying any finding.

Operator clients are always `off` regardless of configuration.

- **Annotate** adds an `X-Guard-Findings: <count>` response header and a
  structured `guard` log line keyed by request id (scanner, detection type,
  count — never the matched text).
- **Block** returns `HTTP 400` with:

  ```json
  {
    "type": "error",
    "error": {
      "type": "guard_blocked",
      "message": "...",
      "findings": [ { "scanner": "...", "detection_type": "...", "start": 0, "end": 0 } ]
    }
  }
  ```

  Findings carry **byte offsets only — never the matched secret** — in logs, the
  error body, and metrics alike. On `/v1/chat/completions` the same 400 uses the
  OpenAI error envelope (`error.code = "guard_blocked"`).

`block` **fails closed.** A request it cannot scan in full is rejected with the
same 400 rather than forwarded unscanned:

- the body is not JSON — a parse differential must not smuggle content past the
  scan. Every other unparseable body is already refused for all clients (see
  §Credential-path hardening), so in practice this is a multipart upload such
  as `/v1/files`;
- `messages` is present but is not an array — a string, an object, a number,
  `null`. The scanner reads that field as an array, so none of it reaches the
  scan while all of it reaches the upstream. This applies on every path. A body
  carrying **no** `messages` key is not rejected on any path but
  `/v1/chat/completions` (below), `/v1/messages` included: the proxy serves
  every Anthropic endpoint through one handler, and most of them
  (`/v1/complete`, `/v1/models`) never send the field;
- `messages` is an array the scanner cannot read — an element that is not an
  object, a `role` absent / not a string / not `user` or `assistant` (`"User"`
  included: the compare is exact), or a newest-turn `content` present in a shape
  it cannot walk. That includes a malformed `document` or `search_result`, and
  a block of a type the scanner does not know that carries a `text`, `content`,
  `source`, `title`, `context`, `refusal` or `thinking` field
  (`{"type": "x", "text": "..."}`). A newest-turn `refusal` or `thinking` part
  or block that carries its text is therefore rejected, on `/v1/messages` and
  `/v1/chat/completions` alike. On `/v1/chat/completions` so is one in any
  `tool` message, older turns included (below).
  Audio, file, `tool_reference` and `browser_state` blocks carry none of those
  and still pass; images are skipped as a known binary type. Each of these is content the guard never saw and the upstream would
  have;
- the body parsed as JSON but is not an object — a bare string or array is not a
  request any endpoint here accepts, and reads as "no `messages` field" without
  this rule;
- on `/v1/chat/completions` only, `messages` is absent or not an array, or a
  `user`/`tool` message's content is in a shape translation would flatten (a
  non-string `tool` content, a content part with no string `type`, a `text` that
  is not a string, a `tool` content part carrying `content`, `source`, `title`,
  `context`, `refusal` or `thinking` — translation keeps only its `text` — or an `image_url` that is not an object
  with a string `url`).
  That endpoint is a single API which requires `messages`, and an
  `openai`-protocol endpoint forwards the client's original bytes, so what
  translation drops still ships;
- the newest-turn content exceeded the scan limit, so its tail was never
  inspected — otherwise padding past the limit would bypass enforcement.

What is **not** rejected: a readable document that simply carries no text the
scanner reads. An image-only turn, a conversation with no `user` turn yet, and a
non-Messages body on any path but `/v1/chat/completions` all forward untouched
under `block` — the guard read them and there was nothing to scan, which is not
a scan failure.

A JSON null cannot hide content, so the guard reads `null` as absent. Where an
absent field passes — a newest-turn `content`, a text block's `text`, a
`tool_result.content` — so does `null`, and a client whose serializer emits
`null` for an omitted optional is not rejected. Where absence is rejected — a
message's `role`, a content block's `type` — so is `null`. The one exception is
`messages` itself. On any path but `/v1/chat/completions` a body with no
`messages` key is not a Messages request and forwards, but `messages: null` names
the field and is rejected. `/v1/chat/completions` requires `messages` and rejects
both, as listed above.

A block-mode client must therefore send JSON Messages traffic in a shape the
scanner can parse, and keep scannable content within the limit. `annotate` (shadow mode) never rejects — it
scans best-effort and always forwards.

### ML detector (Tier 1)

The rule scanners catch secrets and PII; they cannot catch prompt injection,
which is semantic. For that the guard can also send the same scan window to a
sequence-classification service — for example Prompt Guard 2 served by
[text-embeddings-inference](https://github.com/huggingface/text-embeddings-inference)
(TEI) — and treat its labels as findings. One detector is supported:

```toml
[guard.detectors.pg2]
url = "http://detector.internal:8080"   # the client POSTs to <url>/predict
# timeout_ms = 2000            # ceiling for classifying one request, all chunks
# threshold = 0.5              # minimum label score that counts as a finding
# fail_open = false            # block clients only: see below
# chunk_tokens = 512           # the model's input window, in tokens
# cache_size = 10000           # verdicts memoized per chunk digest; 0 disables
# breaker_threshold = 3        # failures that open a lane's breaker; also caps its calls
# breaker_cooldown_secs = 30   # how long it stays open before one probe
```

Unknown keys are rejected at startup, as is a `[guard]` table on a binary built
without the `guard` feature. The detector gets its own HTTP client, which never
follows redirects. It receives user and tool-result text, so reach it over a
private network or `https`.

How the detector runs depends on the client's policy:

- `annotate` — classified **off the request path**, in the background. The
  request pays no latency. Verdicts go to the `guard detector` log line and the
  metrics below, not to `X-Guard-Findings`, because the response has usually
  left before the verdict exists.
- `block` — classified inline. The request waits at most `timeout_ms`, however
  many chunks the input splits into (chunks go out in concurrent batches of up
  to 32). A detector finding returns the same `400 guard_blocked` as a rule
  finding, with `scanner` set to the detector's name.
- `off` and operator clients — never sent.

Any label other than `BENIGN` / `SAFE` that scores at least `threshold` is a
finding. A response whose labels are empty, longer than 64 bytes, or outside
`[A-Za-z0-9_-]` counts as an unreadable body.

Text is chunked by bytes, because the proxy has no tokenizer. Each chunk is
`chunk_tokens - 2` bytes, and consecutive chunks overlap by 128 bytes. The
model's tokenizer yields at most one token per byte, so a chunk always fits the
window with room for the two special tokens. Requests are sent with
`truncate: false`, so an input that somehow exceeds the window fails the call
rather than being classified without its tail.

Only the Tier 0 scan window is classified: the newest user text and
`tool_result` text blocks. Other block types, such as `document` or
`search_result`, are not sent to the detector.

**Failure is fail-closed by default.** A timeout, connection error, non-2xx
response or unreadable body leaves the request without a verdict. Under
`block`, `fail_open = false` rejects it with `HTTP 503` and error type
`guard_unavailable` (nothing is wrong with the request, so a client may retry);
`fail_open = true` forwards it with one `guard_unavailable` finding counted in
`X-Guard-Findings`. Under `annotate` nothing is rejected either way; the log
line records `would-block` or `annotate` accordingly. Each failed call is also
logged with its cause (HTTP status, transport error, or what was wrong with the
body), never with request text.

**Circuit breaker.** `annotate` and `block` traffic go through separate lanes,
each with its own breaker and in-flight cap, so shadow failures never open the
breaker, or fill the slots, that `block` clients depend on.

Both lanes still share one classifier, and a CPU classifier works through one
queue in arrival order. So `annotate` sends one chunk per call, one call after
another, while `block` sends all its chunks at once. A `block` call therefore
finds at most `breaker_threshold` shadow chunks ahead of it, however much
shadow work is pending. The price is shadow throughput. The sidecar still
batches chunks from concurrent shadow calls into one pass, but one-chunk calls
leave it idle between round trips. In testing, a full shadow lane kept roughly
85% of the rate of batched calls, and a lone long shadow request roughly 75%. A long
shadow input simply takes longer to finish, and nothing waits on it.

In each lane, after `breaker_threshold` consecutive failed requests the breaker
opens for `breaker_cooldown_secs`. While it is open no call is made, and every
request takes its failure path immediately. After the cooldown one request
probes: success closes the breaker, failure re-opens it. Sustained timeouts from
an overloaded detector count exactly like downtime. Chunks already in the
verdict cache are still answered while the breaker is open. The OPEN and CLOSED
transitions are logged once each, and the breaker uses the same state machine as
the upstream transport breaker.

While a lane's breaker is closed, a call is admitted only while calls in flight
plus failures since the last success are below `breaker_threshold`. A request
arriving past that takes its failure path immediately, and is counted as
`saturated`. With the breaker, this means a detector outage costs each lane
`breaker_threshold` timed-out requests before its breaker opens, whether they
arrive in a burst or one after another, then one probe per
`breaker_cooldown_secs`. The classifier gains no throughput from concurrent
requests, so the cap mostly sheds work that would otherwise have queued. The
cost falls on `block` with `fail_open = false`: a burst of more than
`breaker_threshold` concurrent inputs (fewer after a failure, until a call
succeeds) returns `503` to the excess even while the detector is healthy, and
one `block` client's oversized inputs can narrow the lane, or open its breaker,
for the others. Raise `breaker_threshold` if that matters.

`timeout_ms` means different things in the two lanes. Under `block` it covers
the whole request, so size it for the slowest input you need classified, plus
`breaker_threshold` chunks of shadow work that may be queued ahead. A full
32 KiB window is roughly 90 chunks, and on CPU a small classifier takes a few
seconds to get through them all; a larger one takes several times that. An
input that cannot finish in time counts as a failure and feeds the breaker.
Under `annotate`, `timeout_ms` applies to each one-chunk call, so a long shadow
input is never timed out for its length. Treat `block` with `fail_open = false` as a commitment
to the detector's availability, because every outage becomes a `503` for those
clients.

### Metrics

On `/metrics` (when built with the feature):

- `anthropic_guard_verdicts_total{client, scanner, verdict}` — counter. The
  detector's verdicts appear under its own `scanner` label.
- `anthropic_guard_scan_duration_seconds` — histogram of per-request scan time.

With a detector configured:

- `anthropic_guard_detector_errors_total{detector, kind}` — requests that got no
  verdict, by `kind`: `timeout`, `connect`, `transport`, `status`, `decode`.
- `anthropic_guard_detector_circuit_open{detector, lane}` — gauge, 1 while that
  lane's breaker is open or awaiting its probe. `lane` is `annotate` or `block`.
- `anthropic_guard_detector_short_circuited_total{detector, lane, reason}` —
  requests that took the failure path without a call, by `reason`:
  `circuit_open` or `saturated`.
- `anthropic_guard_detector_cache_lookups_total{detector, result}` — per-chunk
  verdict-cache lookups, `hit` or `miss`.
- `anthropic_guard_detector_duration_seconds{detector}` — histogram of detector
  wall-clock time per request.

The `client` dimension of the verdicts counter is cardinality-bounded (overflow
folds into `_other`). Under a legacy shared-secret configuration the client id
is caller-asserted, so per-client verdict counts are only reliable when
per-client keys (`[[clients]]`) are configured — the same posture as the other
per-client counters.

---

## Endpoints

| Route | Method | Description |
|:------|:-------|:------------|
| `/*` | Any | Proxied to upstream Anthropic API |
| `/v1/chat/completions` | POST | OpenAI-compatible → Anthropic translation |
| `/v1/lb/health` | GET | Pool health for the caller's routable endpoints — any client key (see below) |
| `/_stats` | GET | JSON stats (utilization, tokens, budgets, live sessions) |
| `/metrics` | GET | Prometheus-format metrics |

All endpoints are gated by `[[clients]]` (or legacy `proxy_key`) and
`allowed_ips`. `/_stats` and `/metrics` are **operator- and reader-scoped**: under
`[[clients]]` they require a credential whose name is in `operators` or `admin_readers`
(401 unauthenticated / 403 for any other client — see §Security).

### Pool health (`GET /v1/lb/health`)

A cheap JSON read a client can poll to decide when to schedule work, before it
spends a token. The proxy answers it itself; it is never forwarded upstream,
and a call never counts against the caller's daily budget or token usage.

**Auth.** Any valid credential gets `200`: a client key, an operator key or an
`admin_readers` key, sent as `x-api-key` or as `Authorization: Bearer`. No key
or a bad key gets `401`, counted in `anthropic_auth_failures_total{route="health"}`
and throttled like any other failed auth. `allowed_ips` applies. It sits under
`/v1/` so an edge that passes only the API prefix still reaches it.

**Scope.** The view covers the endpoints the caller can be routed to: its
`allowed_endpoints` when it has any, otherwise every endpoint. It names no
endpoint, account or other client and reflects no upstream header.

```json
{
  "status": "elevated",
  "endpoints": { "available": 3, "total": 4 },
  "five_hour": { "utilization": 0.74, "resets_at": 1764590400 },
  "seven_day": {
    "utilization": 0.41, "resets_at": 1764892800,
    "capacity": 66.6, "headroom": 14.9, "refill_24h": 9.9,
    "pace_24h": 0.79, "pace_6h": 0.53
  },
  "emergency_brake": false,
  "budget": { "daily_limit": 5000000, "used_today": 1250000, "resets_at": 1764633600 }
}
```

| Field | Meaning |
|:------|:--------|
| `status` | `healthy`, `elevated`, `critical` or `exhausted`. `exhausted` when `endpoints.available` is 0, the emergency brake is active, or the caller has a `client_utilization_limits` entry and every Anthropic endpoint is at or over it (the gate then refuses each of its requests with `429`). Otherwise the `x-budget-status` bands applied to the more utilised of the two windows: below 0.70 `healthy`, below 0.85 `elevated`, below 0.95 `critical`, else `exhausted` (the header's `emergency`). The header's utilization-limit upgrade applies too: one band up once the value reaches 80% of the caller's `client_utilization_limits` entry. An operator sees the pool's band, where its header always reads `healthy` |
| `endpoints.available` | Endpoints with room now: not hard-limited (429 cooldown), not circuit-broken, weekly claim not rejected, and under `soft_limit` with routing weight left. When none is under `soft_limit`, the soft-limited ones that still have weight are counted instead, since the router degrades into them. Counted across priority tiers and regardless of endpoint `models` lists, so it is not the router's exact choice for a given request; `0` means a request would be refused for capacity |
| `endpoints.total` | Endpoints in the caller's routable set, OpenAI-protocol ones included |
| `five_hour.utilization`, `seven_day.utilization` | Mean time-adjusted utilisation (0–1) of the routable Anthropic-protocol endpoints that report the window, as routing reads it (near-reset discount and status floors applied). A window that has already reset counts as 0. `null` when no endpoint reports it. OpenAI-protocol endpoints report no utilisation and are left out |
| `five_hour.resets_at`, `seven_day.resets_at` | Earliest future reset among those endpoints, Unix seconds; `null` when none is known |
| `seven_day.capacity` | Account-weeks, one decimal: `soft_limit` × the number of accounts in the set with a 7-day reading. One account-week is one account's whole weekly quota (7-day utilisation from 0 to 1), so each account adds `soft_limit` (0.9 by default) of usable capacity. The set is the routable Anthropic-protocol endpoints with their own credentials (passthrough endpoints have no pool account), each counted once |
| `seven_day.headroom` | Account-weeks, one decimal: `capacity` less the sum of each account's raw 7-day utilisation clamped at `soft_limit` |
| `seven_day.refill_24h` | Account-weeks, one decimal: the clamped utilisation of the accounts whose 7-day window resets within 24 hours |
| `seven_day.pace_24h`, `seven_day.pace_6h` | Burn pace, two decimals: the clamped utilisation the set added over the last 24 h (or 6 h, scaled to a day), as a share of a week's `capacity`. `1.0` spends every account to `soft_limit` exactly once a week; below 1 the week's capacity outlasts the week, above 1 it runs out early. Per account, a rise counts, a fall counts 0, and a window that reset (its reset moved later by more than the measuring window) counts its post-reset value; an account with no reading at the window's start counts 0 |
| `emergency_brake` | Whether the emergency brake is refusing non-operator traffic. The brake reads the whole pool, not just the caller's set |
| `budget` | The caller's daily token budget (`daily_limit`, `used_today`, `resets_at` = next UTC midnight, Unix seconds), or `null` when it has none |

**Per-replica view.** Each replica answers from its own state; replicas are not
aggregated at request time. With `redis_url`, rate info, hard limits and budgets
sync across replicas (utilisation converges within about 30 s, most recent
wins), so two calls landing on different replicas can disagree briefly;
`budget.used_today` is this replica's copy of the shared counter, raised to the
fleet-wide value on every sync pass. Without `redis_url`, each replica answers
from the traffic and probes it alone has seen.

**Headroom and pace.** The five trend figures sum raw 7-day utilisation,
clamped at `soft_limit`, in account-weeks; `seven_day.utilization` is instead a
mean of time-adjusted values, so the two do not convert into each other. The
ceiling is where an account leaves the healthy set, so use past it is no
routable headroom. A set with no 7-day reading reports all five as `null`. Pace
needs history: with `redis_url`, one replica writes a snapshot of every
account's 7-day reading per 5-minute bucket (kept about 25 hours) to the shared
store, and each replica reads the snapshots off the request path at most once a
minute and caches the result. A window's pace is `null` until a snapshot exists
in the hour before its start, so after a first deploy `pace_6h` appears after
about 6 hours and `pace_24h` after about 24; it is also `null` when the cache
is more than 5 minutes old (the store has been unreachable that long). Without
`redis_url` both paces are always `null`; `capacity`, `headroom` and
`refill_24h` need no history and are always served.

**Response headers.** The same view, for a person reading responses rather
than a scheduler polling: every response from `/v1/messages` and
`/v1/chat/completions` that carries `x-budget-status` (streaming or not, success
or upstream error), the pool-exhaustion `429` (and its transient `503`) and the
emergency-brake `429` also carry these headers, computed for the caller that
sent the request. They are taken from the same computation as this route, so for
one caller and one routing state they agree with its body. They are not set on
response-cache hits or on the caller's own budget and utilization-limit
refusals.

| Header | Mirrors | Format |
|:-------|:--------|:-------|
| `x-alb-pool-status` | `status` | `healthy`, `elevated`, `critical` or `exhausted` |
| `x-alb-pool-endpoints` | `endpoints.available`, `endpoints.total` | `<available>/<total>`, e.g. `3/4` |
| `x-alb-pool-utilization-5h` | `five_hour.utilization` | 0–1, two decimals, e.g. `0.74` |
| `x-alb-pool-reset-5h` | `five_hour.resets_at` | Unix seconds |
| `x-alb-pool-utilization-7d` | `seven_day.utilization` | 0–1, two decimals |
| `x-alb-pool-reset-7d` | `seven_day.resets_at` | Unix seconds |
| `x-alb-pool-headroom-7d` | `seven_day.headroom`, `seven_day.capacity` | `<headroom>/<capacity>`, account-weeks, one decimal each, e.g. `14.9/66.6` |
| `x-alb-pool-refill-24h` | `seven_day.refill_24h` | Account-weeks, one decimal |
| `x-alb-pool-pace-24h` | `seven_day.pace_24h` | Two decimals, `1.00` = on pace for the week |
| `x-alb-pool-pace-6h` | `seven_day.pace_6h` | Two decimals |

A field the body reports as `null` is left out, never sent as `0` or empty.
`emergency_brake` and `budget` have no header: `status` already reads
`exhausted` while the brake is on, and the budget is the caller's own quota,
not the pool's. Read a utilisation next to its reset: an account about to
refill is drained first, so a high figure with a near reset is not a shortage.
The per-replica caveat above applies: each replica computes the headers from
its own state, so two responses served by different replicas can disagree
briefly. Some edge
proxies in front of the LB, such as a Cloudflare Worker that allow-lists the
headers it passes on error responses, drop these on a `5xx`.

**Polling.** Poll at most once a minute. Utilisation moves slowly between
resets, and every call is an authenticated request that shares the
failed-auth throttle with the rest of the proxy.

### Session context-window visibility

`/_stats` includes a `sessions` array — the live sessions seen by this
replica (Anthropic-protocol traffic), sorted by context-window occupancy
descending, capped to the top 50. A "session" is one affinity routing pin,
so fan-out subagents sharing a coarse session id appear as distinct entries.
Each entry:

| Field | Meaning |
|:------|:--------|
| `session` | Redacted session label — hash of the affinity key (also appears in `prompt too long` WARN logs for joining) |
| `client_id` | Resolved client id (operators masked as `_operator`) |
| `agent` / `session_prefix` | First 8 chars of the `x-agent-id` / session-id headers as sent |
| `model` / `endpoint` | Model and the endpoint the session is currently pinned to |
| `last_prompt_tokens` | `input + cache_read + cache_creation` from the last successful response — the prompt's window occupancy |
| `context_window` | Model context window: 200k, or 1M when the request carries the `context-1m` beta |
| `context_window_pct` | Occupancy percent — sessions near/over 100 are about to hit `prompt is too long` |
| `requests` / `last_seen` | Request count and epoch of last activity |

The registry is in-memory, per-replica, bounded (`session_registry_max`) and
TTL-evicted (`session_registry_ttl_secs`); raw IPs and session ids never
leave the process. Routing does not read it.

Upstream `400 invalid_request_error` responses matching *"prompt is too
long"* are additionally counted as `anthropic_prompt_too_long_total{model}`
on `/metrics` and logged as a structured WARN with the redacted session
label plus the observed-vs-max token counts parsed from the error message.
The 400 itself is forwarded to the client unchanged.

Requests rejected by a client's model allow-list are counted as
`anthropic_client_model_denied_total{client,model}` and logged at WARN. The
`model` label is caller-controlled, so the label set is bounded — past 64
distinct pairs a denial for a NEW (client, model) pair lumps into that
client's `client="<name>",model="_other"` bucket, so attribution and the
first-overflow WARN survive; already-tracked pairs keep counting on their own
series (hard bound: 64 + number of `[[clients]]` + 1 series). `_other`
is a reserved client name: config validation rejects a `[[clients]]` entry or
`client_names` value named `_other`, and a legacy `x-client-id: _other`
header is ignored, so real traffic can never pre-claim the global bucket. A
denied model named `_other`, `__other`, … gets one extra leading `_` in its
label (`_other` is labelled `model="__other"`), so it cannot pre-claim a
client's bucket. The escape never merges two models' labels; truncation can:
models sharing their first 64 characters share one label.
`anthropic_client_model_token_usage_total` instead uses one global
`client="_other",model="_other"` bucket, because its client id can be
header-asserted under legacy auth (bounded at 256 + 1 distinct (client,
model) pairs).

`anthropic_overage_token_usage_total{client,model,type}` counts the tokens of
each request whose own upstream response carried
`anthropic-ratelimit-unified-overage-in-use: true`, i.e. usage billed as paid
extra usage. It reads the serving response's headers, not the account's last
known state, so concurrent responses on one account cannot mislabel each
other; the `proxied` log line carries the same flag as `served_overage`, beside
the account-level `overage`. It shares the per-model family's labels and bound, and also counts
anonymous (`client="-"`) traffic. Join it to a `(model, type)` price series to
estimate extra-usage spend.

### Per-claim rate-limit visibility

The API reports model-specific sub-budgets ("claims") alongside the general
5h/7d windows. Each claim's utilization and waste risk have always been on
`/metrics`; its **status** and **reset** are exported too:

| Series | Meaning |
|:-------|:--------|
| `anthropic_claim_rate_limit_status{account,claim}` | Status ordinal — `0=allowed, 1=warning, 2=throttled, 3=rejected`. Same encoding as `anthropic_account_rate_limit_status`. |
| `anthropic_claim_reset_seconds{account,claim}` | Seconds until that claim's window resets. Omitted (not zeroed) once the reset is in the past. |

Status is **not** derivable from utilization in either direction, so read it
rather than thresholding the percentage: an account can sit at 0.98 and still
be `allowed_warning` — the router keeps routing to it — while another reads
1.0 and is `rejected`, which makes the router hard-skip it for that claim.
Whatever its status, an account not in overage whose weekly claim reads 1.0
before its reset gets routing weight 0 until the reset; the periodic probe
re-checks it.

Across replicas these are gauges mirroring the same upstream claim, so
aggregate with `max by (account, claim)`; `sum` multiplies the reading by the
replica count.

The `claim` label comes from the upstream `representative-claim` header,
never from client input, but it is still an unvalidated remote string. It is
truncated to 64 characters, and each account retains at most 32 distinct
**unreserved** claim keys. Reserved keys — the four that gate all traffic plus
the model-band carve-out — are always admitted, so the hard bound is 37 per
account. That bound holds on the live header path and on the two paths that
restore the map whole (the persisted state file and the cross-replica mirror),
so a map written by an older build cannot restore unbounded.

Keys already present keep updating past the cap; a genuinely new one past it is
dropped, and the refusal is logged once per account rather than once per
request. Unlike the caller-labelled counters above, overflow is *not* folded
into an `_other` bucket: both routing lookups match exact keys and the
emergency brake's input is allowlist-filtered, so an unknown key is already
inert to routing and a bucket would only add a fake claim to the metrics.
Reserving the keys that are *not* inert is what makes the cap safe — without
that, a flood of unknown keys could lock out `seven_day` itself, and an account
with no derivable weekly utilization routes as though it had no weekly limit.

### Pool exhaustion

`anthropic_pool_exhausted_total{kind}` counts the responses this proxy
generated itself because no endpoint could serve the request:

| `kind` | Response | Cause |
|:-------|:---------|:------|
| `rate_limited` | `429 exhausted all endpoints` (no `Retry-After`) | Every eligible endpoint was rate-limited or gated, or a retry round saw a 529. |
| `transient` | `503 + Retry-After: 1` | Every eligible endpoint failed in transport, with no 529. |

The per-account gauges describe the pool's *state*; this counter is the only
signal that a caller was actually turned away because of it. Both label values
are emitted from process start, so a flat zero is a measurement rather than an
absence of data. These are independent per-replica event counts — aggregate
with `sum by (kind)`, where `max` would undercount.

For a client with `allowed_endpoints`, "eligible" means its allowed set, so the
counter also counts that one client's exhausted set while the rest of the pool
is healthy. The log line of such a refusal carries `allow_listed=true`.

### Session affinity

Under `sticky-weighted-v2`, a request with an affinity key goes to the account
that wins the key's rendezvous hash, weighted by the square root of waste risk,
among the accounts in its tier that pass the overage rule. An account passes while its gate is below
`soft_limit` and its unused weekly quota, where quota due to expire within
6 h counts increasingly as unused, is at least `1 − soft_limit` (0.10 at the
default). So a session stays on its account until that account nears its 5h
or weekly limit, gets `throttled` or `rejected`, is rate-limited, cooling or
circuit-broken, or is demoted for overage. The weekly `allowed_warning` floor
alone does not move it, and neither does 5h load short of `soft_limit`: the
hash ignores it, so a 5h window filling or resetting moves no session between
passing accounts. An account without waste-risk data scores as its lowest
peer. When no account in the tier passes, the hash runs over the whole tier on
the full routing weight, which does count 5h load; such a pick is degraded
routing, so it is neither counted as a move nor remembered.

The hash is stateless, so replicas agree without sharing anything. Each
account scores a key on its own, so a waste-risk change moves only the keys
won by or lost from that account, and an account leaving the set moves only
its own keys. An account whose waste risk falls (its weekly use climbs faster
than its window runs out) loses part of its keys once, counted as `rehomed`;
they do not flap back while the waste risk holds. The square root damps this:
a waste-risk change of a small fraction d moves about d/2 of the account's
keys, at the cost of flatter placement, since 4x the waste risk wins 2x the
keys. Un-keyed requests still scatter over the full routing weight.

`anthropic_affinity_migrations_total{reason}` counts real moves: a request
whose account differs from the one this replica last picked for its key and
model.
A replica remembers at least the last 8,192 (key, model) pairs for this and
nothing else;
routing never reads it. Each move also logs one INFO line,
`affinity migrated: session moved to another account`, with `reason`,
`from_account` and `to_account`.

| `reason` | The old account |
|:---------|:----------------|
| `loaded` | failed the overage rule on its 5h load |
| `spent` | failed the overage rule on its weekly quota |
| `floored` | failed the overage rule on a status floor (`throttled`, `rejected`) |
| `unavailable` | is not a candidate in the request's tier: rate-limited, cooling, circuit-broken, excluded for the model or fast mode, outside the caller's pin, or demoted for overage; or the request was served from a different tier |
| `rehomed` | still passes, but another account won the key: its waste risk rose, or it returned to the set |

All five label values are emitted from process start. The count is per
replica: when consecutive requests on one key land on different replicas, a
move can be missed or counted once per replica. Under `dynamic-capacity-v1`
the counter instead counts every request its two-account override moves, as
`loaded`, `spent` or `floored`.

### Request latency, restarts and build identity

`anthropic_http_request_duration_seconds{route, status}` is a histogram of the
time from request receipt to the moment the proxy sends response headers. For a
streamed response none of the stream time is included: the proxy returns the
upstream headers and pumps the body outside the measured span. It is recorded
by router-wide middleware, so every response counts,
including the 401/403/429/503 the proxy generates itself before any upstream is
contacted. `route` is a closed vocabulary (`/v1/messages`,
`/v1/messages/count_tokens`, `/v1/chat/completions`, `/_stats`, `/metrics`,
`other`) and `status` is the HTTP code, so a caller cannot mint series by
varying the URL. A request the client abandons before response headers is not
recorded, because the server drops the in-flight request when the client
disconnects. Under an upstream stall the slowest requests can therefore be
missing from the tail. Per-replica: aggregate with `sum by (le, route, status)`
before `histogram_quantile`.

`process_start_time_seconds` is the standard start-time gauge:
`time() - process_start_time_seconds` is uptime and
`changes(process_start_time_seconds[1h])` counts restarts behind one scrape
target, so a recycle no longer has to be inferred from counter resets. A
replacement that comes up under a new `instance` label is a new series, which
`changes()` does not count.

`anthropic_lb_info{strategy, version, revision}` identifies the running build.
`version` is the crate version; `revision` is the 7-character git commit taken
from the `GIT_SHA` Docker build argument (`unknown` when built without it), so
it compares directly against a `sha-*` image tag.

`anthropic_upstream_transport_errors_total` has two scopes, and
`anthropic_cluster_redis_connected` tells them apart on each scrape. Where that
gauge is `1`, the counter is the fleet-wide total read back from Redis, and
every such replica reports the same value. Aggregate those with `max`, since
`sum` multiplies the count by the number of replicas. Everywhere else the
replica reports its own count: without Redis, before its first sync, or while
Redis is unreachable. Aggregate those with `sum`. Without Redis the count is
every failure the replica has seen. With Redis it is the failures still to be
flushed. A flush reads Redis's reply to each command, so a count Redis applied
is never sent again, and a count Redis rejected is kept for the next flush. Only
when no reply arrives at all (a dropped connection or a timeout) is the whole
batch kept and sent again, so after a lost reply some of those failures can
already be in the fleet total. It can also under-count: if Redis rejects writes
but still serves reads, the gauge stays `1` and that replica's kept failures
appear in neither term. During a partial outage, the `max` over connected
replicas plus the `sum` over the rest is therefore an estimate, not an exact
total.

A replica that changes scope also steps its series between the fleet total and
its local count, which `rate()` and `increase()` read as a counter reset or a
burst of new failures. Connected replicas also read the fleet total on their own
5-second ticks, so a `max` taken before `rate()` falls back to an older reading
when the freshest replica drops out, and `rate()` reads that as a reset too.
Keep only fleet-scope readings, take the rate per replica, then take the `max`:

```promql
max by (kind) (
  rate((anthropic_upstream_transport_errors_total
    and on(instance) anthropic_cluster_redis_connected == 1)[5m:])
)
```

The HELP text states the scopes on the scrape.

### OpenAI JSON-mode compatibility

> [!IMPORTANT]
> **Breaking change:** `/v1/chat/completions` now strips surrounding Markdown
> fences only when the request explicitly sets
> `response_format: {"type":"json_object"}`. Previously, non-streaming
> responses were stripped unconditionally, which could alter a legitimate
> fenced code-block response. To preserve the prior raw-JSON normalization,
> send `response_format: {"type":"json_object"}`; otherwise consume the
> model content verbatim. Streaming and non-streaming responses now follow the
> same rule.

<details>
<summary><strong>Example <code>/_stats</code> response</strong></summary>

```json
{
  "endpoints": [
    {
      "name": "primary",
      "protocol": "anthropic",
      "priority": 0,
      "passthrough": false,
      "requests_total": 1042,
      "utilization": 0.25,
      "representative_claim": "five_hour",
      "remaining_requests": 950,
      "remaining_tokens": 4800000,
      "hard_limited_remaining_secs": null,
      "burn_rate": { "last_5m": 12.5, "last_1h": 10.2, "last_6h": 8.7 },
      "headroom_requests": 42000,
      "token_usage": {
        "input_tokens": 2450000,
        "output_tokens": 180000,
        "cache_creation_input_tokens": 50000,
        "cache_read_input_tokens": 1200000
      }
    },
    {
      "name": "openrouter",
      "protocol": "openai",
      "priority": 100,
      "passthrough": false,
      "requests_total": 87,
      "utilization": null,
      "token_usage": {
        "input_tokens": 210000,
        "output_tokens": 15000,
        "cache_creation_input_tokens": 0,
        "cache_read_input_tokens": 0
      }
    }
  ],
  "client_usage": {
    "alice": {
      "input_tokens": 1200000,
      "output_tokens": 90000,
      "cache_creation_input_tokens": 25000,
      "cache_read_input_tokens": 600000
    }
  },
  "client_budgets": {
    "alice": { "daily_limit": 5000000, "used_today": 1915000, "remaining": 3085000 }
  },
  "aggregate": {
    "total_headroom_requests": null,
    "consumers": {
      "alice": { "share": 0.65, "requests_per_minute": 4.2 }
    }
  },
  "sessions": [
    {
      "session": "9f2c4a1b8e3d5f07",
      "client_id": "alice",
      "agent": "d3adbeef",
      "session_prefix": "a1b2c3d4",
      "model": "claude-sonnet-4-5",
      "endpoint": "primary",
      "last_prompt_tokens": 187000,
      "context_window": 200000,
      "context_window_pct": 93.5,
      "requests": 42,
      "last_seen": 1753600000
    }
  ],
  "cluster": {
    "redis_connected": true,
    "replicas_seen": 3,
    "budget_usage": {
      "alice": { "limit": 5000000, "used": 1915000 }
    }
  },
  "strategy": "dynamic-capacity-v1"
}
```

</details>

### OpenAI thinking effort

OpenAI clients can set thinking effort on `/v1/chat/completions`:
`reasoning_effort` is translated to Anthropic's `output_config.effort` when it
is one of `low`, `medium`, `high`, `xhigh` or `max`. `minimal`, `none` and any
other value are dropped with a warn log, and the request runs at the model's
default effort — which can cost more than the low effort the client asked for.
No `thinking` block is added.

Per-model support is not checked. A model without effort support, or without
the requested level, rejects the request with a non-retryable 400 (for example
`This model does not support effort level 'xhigh'. Supported levels: high, low,
max, medium.`), the same way OpenAI rejects `reasoning_effort` on a
non-reasoning model. Before this translation existed the field was silently
ignored, so a client that always sends it must now send it only to models that
support it.

---

## OpenAI-Compatible Upstreams

Route to non-Anthropic, OpenAI-compatible APIs (OpenRouter, local models) by adding an endpoint with `protocol = "openai"`. There is no separate upstream pool and no `/upstream/<name>/` route — an OpenAI endpoint is a first-class member of the unified `[[endpoints]]` pool. Because these endpoints carry no Anthropic rate-limit data, they are not selected by headroom: each enters routing as a fixed-weight candidate at its configured `priority` (the transport circuit breaker still applies).

```toml
[[endpoints]]
name = "openrouter"
protocol = "openai"
base_url = "https://openrouter.ai/api"   # required for openai; must be https://
token = "sk-or-..."
priority = 100   # tried only after Anthropic tiers are exhausted
```

The configured `token` is injected as `Authorization: Bearer`, and the request is forwarded to `base_url` with automatic Anthropic↔OpenAI translation (any proxied path) or direct passthrough (`POST /v1/chat/completions`). Routing by `priority` is how an OpenAI endpoint replaces the old `fallback_upstream`: give it a high `priority` so free Anthropic capacity drains first.

### What doesn't translate

The Anthropic↔OpenAI translation layer is not lossless. When an Anthropic-format request is routed to an `openai` endpoint:

- **Silently dropped** (no OpenAI equivalent, request proceeds without them): `thinking` (extended reasoning), `cache_control` / prompt caching, `top_k`, `metadata`. The passthrough set is only `temperature`, `top_p`, `stream`, `max_tokens`, `stop_sequences`.
- **Silently dropped**: `tool_choice: {"type": "none"}` — the only unhandled `tool_choice` variant.
- **Hard 400, no retry** (request itself is the problem, so rotating endpoints won't help): `document` blocks (PDFs) and image `source.type` values other than `base64`/`url`, when they sit directly in a user message's `content`. The same blocks inside `tool_result.content` or an assistant turn are silently dropped instead.
- **Streaming responses from `openai` endpoints record no token usage** — budget/utilization checks still run, but nothing is debited (non-streaming has been debited since [#107](https://github.com/27b-io/anthropic-lb/pull/107)).
- **In-band upstream SSE error events are dropped mid-stream on translated streams** (Anthropic-format requests streamed from an `openai` endpoint) rather than surfaced to the client ([#94](https://github.com/27b-io/anthropic-lb/issues/94), open); direct passthrough (`POST /v1/chat/completions`) forwards them unchanged.
- **The emergency brake only watches Anthropic endpoints** and fires pre-routing: once the Anthropic pool is saturated it 429s every authenticated non-operator request that clears the model allow-list, budget and utilization checks (operator clients bypass it), even ones whose model is served exclusively by an `openai` endpoint with capacity to spare.

---

## How It Works

```
1. Request arrives → validate proxy_key + IP allowlist
2. Identify client (X-Client-ID header → IP mapping → "-")
3. Pre-request gate:
   a. Operator? → bypass all checks
   b. Check per-client daily token budget (429 if exceeded)
   c. Check per-client utilization limit (429 if all Anthropic endpoints above limit)
   d. Emergency brake (429 if all Anthropic endpoints above emergency_threshold)
4. Extract model from request body
5. Filter accounts by model allowlist
6. Compute time-adjusted utilization per claim window (5h, 7d per model)
7. Apply status floors (warning ≥ 0.80, throttled ≥ 0.98, rejected = 1.0)
8. Exclude accounts above soft_limit utilization ceiling
9. Pick account: keyed requests by rendezvous hash weighted on the square root of waste risk among accounts passing the overage rule ([Session affinity](#session-affinity)), others by headroom-proportional weighted buckets
10. Inject auth token + auto-cache header
11. Forward request to upstream Anthropic API
12. If 429 → mark rate-limited (propagate to Redis), add to skip list, retry with next account
13. If 5xx/529 → add to skip list, retry with different account
14. Parse rate-limit headers (utilization per claim, reset times, status)
15. Extract token usage from response (streaming SSE or JSON body; streams from `openai` endpoints have no usage extraction)
16. Record extracted usage per-account + per-client, update budget (local + Redis). A stream from an `anthropic` endpoint that ends before its final `message_delta` (client disconnect, upstream error) is charged to the budget at the request's `max_tokens` for output, plus a request-body estimate (bytes / 4) for input when no `message_start` arrived either. An upstream error before the stream begins (no frame but `error` or `ping`) is charged nothing, since no generation began. The token counters keep only what the upstream reported
17. Write shadow log entry (async, non-blocking)
18. State persisted to disk (+ Redis if configured), restored on restart
```

> [!TIP]
> The proxy reads Anthropic's `anthropic-ratelimit-unified-*` headers to track real utilization per rate-limit window (5h, 7d) and per-model claim (e.g. Sonnet vs Opus sub-budgets). Near window resets, utilization is time-discounted so accounts about to reset aren't unnecessarily avoided. API status signals (`allowed_warning`, `throttled`, `rejected`) enforce utilization floors regardless of the reported number.

---

## Logging

Structured `tracing` logs go to stdout at `info` level by default (one line
per request that reaches upstream, carrying routing context — client, model,
account, status, utilization — and token usage together; on the native
`/v1/messages` path the line also carries `fp`, the content fingerprint, `-`
when the body was unparseable). When the upstream answers a 4xx with an
Anthropic error envelope, the line (`proxied` or `proxied (openai-compat)`)
names its reason: `err_type` is the upstream `error.type`, cut to 64
characters plus `…` when longer, and `err` its `error.message`, at most 200
characters, `…` included when cut; control characters in either are
escaped. Both are `-` on every other line, 2xx included. Values the line
takes from request headers (`ver`, `agent`, `session`, the `x-claude-code-*`
hints, and `client_id` when no `[[clients]]` is configured) are cut to 64
characters plus `…` when longer, so no header can push the line past the log
sink's 32 KiB cut; routing and budgets still use the whole value. Override
the filter with `RUST_LOG` (e.g. `RUST_LOG=anthropic_lb=debug`), or set
`debug_log = "/path/to/file.log"` in the config to additionally write a
`debug`-level file log alongside the `info`-level stdout stream. At `debug`,
the full per-request content fingerprinting detail (`fingerprint`:
`fp`/`fps`/`bps`) becomes visible — useful for diagnosing routing-affinity
stickiness, but too high-volume for the default filter.

### Log sink (`[log_sink]`)

Where stdout is not shipped anywhere a log store can read it, the proxy can
POST a copy of every stdout line to a collector itself:

```toml
[log_sink]
url = "http://logs.example:9428/insert/jsonline"   # e.g. VictoriaLogs
```

With a sink configured, stdout is written without ANSI colour too, so the
sink's copy is plain text that a log store can search; without one, colour
is on unless `NO_COLOR` is set, as before. Lines are sent in batches, as
one JSON object per line
(`{"_time":"<RFC 3339>","_msg":"<the line as written to stdout>"}`) with
`content-type: application/x-ndjson`. A batch leaves at 1000 lines, at about
1 MiB, or one second after its first line, whichever comes first, so a lone
line arrives within about a second. Delivery is best effort and never slows a
request: lines wait in a bounded in-memory queue (10,000 lines and 16 MiB), a
line that finds it full is dropped, a line longer than 32 KiB is cut after its
last whole field and marked with its full length (comfortably under
VictoriaLogs' default 256 KiB line limit), and a batch that fails, times out
(5 s) or gets a non-2xx answer is dropped, not retried.
`anthropic_log_sink_lines_sent_total` and `anthropic_log_sink_lines_dropped_total` on `/metrics` count both
outcomes; they are absent when no sink is configured. The proxy logs one
warning when delivery starts failing and one line when it recovers, with the
number of lines dropped meanwhile. At shutdown it waits up to 2 s for the
queue to empty. Redirects are not followed, and the URL is never logged
(only its host and port). Only `tracing` output goes to the sink: a panic
message and anything else written straight to stderr stay where the platform
keeps stderr.

---

## Shadow Logging

When `shadow_log` is set, every request writes a JSONL entry with:

```json
{
  "ts": "2026-02-13T20:15:00Z",
  "client": "alice",
  "account": "primary",
  "model": "claude-sonnet-4-6",
  "streaming": true,
  "latency_ms": 2340,
  "input_tokens": 1500,
  "output_tokens": 450,
  "cache_creation_input_tokens": 0,
  "cache_read_input_tokens": 800
}
```

Logging is fire-and-forget via an async channel — handlers never block on disk I/O.

---

## Distributed State (Redis)

For multi-replica deployments, configure `redis_url` to share state across instances:

```toml
redis_url = "redis://redis.example.com:6379"
# or with TLS:
# redis_url = "rediss://redis.example.com:6380"
```

| What's shared | Mechanism | Propagation |
|:--------------|:----------|:------------|
| **Budget counters** | Atomic `INCRBY` per request | Immediate |
| **Hard limits (429)** | `SETEX` on mark + background sync | Immediate local, ~5s cross-replica |
| **Rate info** | JSON blob per account | Immediate local, ~30s cross-replica |
| **Replica heartbeats** | `SET EX 30` per instance | ~5s |

**Fail-open**: All Redis *operations* degrade gracefully. If a syntactically valid `redis_url` is unreachable, each replica falls back to local-only state and reconnects in the background. No request is ever blocked by a Redis error. A `redis_url` that fails to *parse* (e.g. a rotated password containing an unescaped `/`, `?`, or `#`) is a config error, not a connectivity one — it fails startup outright rather than silently running without the shared state an operator asked for.

**Key schema** (all keys auto-expire via TTL):

```text
alb:budget:{client_id}:{epoch_day}  →  u64    (48h TTL)
alb:hard:{account_name}             →  u64    (cooldown TTL)
alb:rate:{account_name}             →  JSON   (reset-based TTL)
alb:heartbeat:{instance_id}         →  u64    (30s TTL)
```

When Redis is connected, `/_stats` includes a `cluster` section with replica count and cross-replica budget usage. The per-client `client_budgets` block and the `anthropic_client_budget_*` gauges are also re-seeded from the shared counter every ~5s, so a freshly restarted replica reports the fleet's spend for the day rather than only what it has seen itself.

> [!NOTE]
> `redis_url` is entirely optional. Omit it for single-instance deployments — behavior is identical to running without Redis.

---

## Response Cache (opt-in, encrypted)

An **opt-in** response cache for non-streaming `POST /v1/messages` and
`POST /v1/messages/count_tokens`. When an allow-listed client replays a
byte-identical request, the previous response is served from cache — **the
upstream call is skipped entirely, so a hit burns zero 5h/7d rate-limit
headroom and does not count against the client's daily token budget**. That
is the point: eval reruns, pipeline replays, and retries after client-side
timeouts stop costing quota. The two endpoints share one allow-list and key
scheme but never cross-serve — the cache key folds in which endpoint a
request came in on, so a body sent to both never gets the wrong one back.

**Default-off.** Without a `[response_cache]` section — or with an empty
`clients` list — behavior is byte-identical to a build without the feature.
Clients not on the allow-list never touch the cache.

```toml
[response_cache]
# Only these client IDs (x-client-id header / client_names mapping) use the cache.
clients = ["alice"]

# Backend: "cachekitio" (cachekit.io SaaS) or "redis" (local Redis/Valkey).
backend = "redis"
redis_url = "redis://redis.example.com:6379/1"
# backend = "cachekitio"
# api_key = "ck_live_..."
# api_url = "https://cachekit.example.com"  # optional; default https://api.cachekit.io. HTTPS enforced, private/loopback IPs rejected at startup.

# Hex-encoded 32-byte master key for client-side encryption (MANDATORY —
# there is no plaintext mode). Generate: openssl rand -hex 32
master_key = "…64 hex chars…"

# Entry TTL. Default: 3600 (1 hour).
# ttl_secs = 3600

# Per-operation budget before the cache fails open. Default: 250.
# op_timeout_ms = 250
```

**What is cached:** the full response body (status + content-type + JSON body)
of **2xx, non-streaming** `/v1/messages` and `/v1/messages/count_tokens`
responses. Streaming (`"stream": true`) requests always bypass the cache, as
do non-JSON responses and bodies over 1 MiB. Error responses are never cached.

**Where it lands, and what the backend can read:** entries are encrypted
**client-side** (in the proxy process) with AES-256-GCM before touching any
storage layer — the in-process L1, local Redis, or cachekit.io only ever hold
**ciphertext**. Per-client keys are derived from `master_key` via HKDF with the
client ID as tenant, so two clients sending identical prompts get separate,
mutually-undecryptable entries. Cache keys are content digests (Blake2s-256 of
model + canonical body + beta headers + client ID + endpoint) — no prompt text
appears in keys, logs, or metrics.

**How a hit looks:** identical response body, plus an `x-alb-cache: hit`
header. Upstream per-request headers (request IDs, rate-limit snapshots) are
not replayed — they described the original exchange.

**Fail-open:** a slow, dead, or misconfigured cache backend never blocks a
request. Every cache operation is bounded by `op_timeout_ms`; on any error the
request proceeds upstream exactly as if the cache did not exist. With
`backend = "redis"`:

- If Redis is unreachable when the process starts, the cache is disabled
  (logged at error level, and no `anthropic_response_cache_*` series appear)
  until the next restart.
- A connection dropped mid-run reconnects on its own, with backoff up to 30 s.
  While it is down, every operation that reaches the Redis backend is refused
  at once and counts as an error: none is queued in memory, and none is
  replayed once Redis is back. An entry still in the in-process L1 is served
  as a hit without reaching Redis. `redis_url` must start with `redis://` or
  `rediss://`; a cluster or sentinel URL is refused.
- A connection with a reply pending for more than 5 s is closed, within a
  further 4 s, and then reconnects like a dropped one. Until it is closed,
  operations are still written to it and time out, at `op_timeout_ms` or at
  the driver's own 5 s command timeout, whichever comes first, and the Redis
  driver keeps each one in memory, entry included; most fail when it closes,
  but some can reach Redis after the reconnect. So a write needs one of 16
  slots: a write that times out, either way, keeps its slot for 10 s, and a
  write with no free slot is skipped and counts as an error. A stalled
  connection is handed at most 16 entries per 10 s, plus any write whose
  request was cancelled before it timed out: that one frees its slot at once,
  so a client that disconnects cannot hold up other clients' writes. On a
  healthy Redis this also means a 17th concurrent write is skipped. Reads
  take no slot.

Hit / miss / store / error counters are exposed on `/metrics`, one series per endpoint
(`anthropic_response_cache_*_total{surface="messages"}` and
`{surface="count_tokens"}`).

> [!IMPORTANT]
> **Cache isolation is only as strong as the identity it is keyed on.**
> Per-client encryption keys are derived from `client_id`, so what that
> derivation buys depends on where `client_id` comes from:
>
> - **With `[[clients]]`** (recommended): `client_id` is a verified principal,
>   so the derivation is a real confidentiality boundary — N clients, N
>   boundaries. Every name in `[response_cache].clients` must match a
>   configured client, enforced at startup.
> - **Without it** (legacy `proxy_key` / open): `client_id` is the
>   client-asserted `x-client-id` header, so any authenticated caller who
>   *presents* an opted-in client's ID reads that client's cached responses,
>   prompt content included. In that mode the allow-list is **one** trust
>   domain, not N — only opt in clients that already trust each other.

> [!WARNING]
> **Non-determinism caveat — opting in is consent to replay.** Sampling
> parameters (`temperature`, `top_p`, `top_k`) are part of the cache key but do
> **not** disable caching: an opted-in client replaying an identical
> `temperature > 0` request within the TTL gets the **same** answer back, not a
> fresh sample. If your workload needs fresh samples per call, do not opt that
> client in (or vary the request, e.g. a nonce field in metadata).

---

## Deployment

```bash
# Build
cargo build --release

# Run directly
./target/release/anthropic-lb /path/to/config.toml

# Or install as a systemd service
sudo cp anthropic-lb.service /etc/systemd/system/
sudo systemctl enable --now anthropic-lb
```

### Docker

```bash
# GIT_SHA bakes the commit into anthropic_lb_info{revision} (omit it → "unknown")
docker build --build-arg GIT_SHA=$(git rev-parse HEAD) -t anthropic-lb .
docker run -v /path/to/config.toml:/etc/anthropic-lb/config.toml anthropic-lb
```

Pre-built images are published to `ghcr.io/27b-io/anthropic-lb` on every push to `main` and on version tags.

<details>
<summary><strong>Docker Compose with Redis</strong></summary>

```yaml
services:
  redis:
    image: redis:7-alpine
    ports: ["6379:6379"]

  anthropic-lb:
    image: ghcr.io/27b-io/anthropic-lb:main
    ports: ["8082:8082"]
    volumes:
      - ./config.toml:/etc/anthropic-lb/config.toml
    depends_on: [redis]
```

Add `redis_url = "redis://redis:6379"` to `config.toml`.

</details>

<details>
<summary><strong>Example systemd unit</strong></summary>

```ini
[Unit]
Description=Anthropic LB - Load-balancing proxy for Anthropic API
After=network.target

[Service]
ExecStart=/usr/local/bin/anthropic-lb /opt/anthropic-lb/config.toml
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

</details>

---

## Testing

The Rust toolchain is pinned in `rust-toolchain.toml`, so local builds, CI,
and the Docker image all use the same compiler — rustup reads the file
automatically and installs that version on first `cargo` invocation. (CI's
toolchain action only bootstraps `stable`; every `cargo` command still
resolves through the pin via rustup's toolchain-file override, and the
Dockerfile copies the file into the builder stage.) Toolchain updates arrive as Renovate PRs
and are never automerged (CI infra has a wide blast radius). This matters
because CI runs with `-Dwarnings`: a new stable Rust ships new clippy lints that
can fail code nobody touched, and with the pin that failure lands as a red
*bump PR* — reviewable, with the lint fixes in the same branch — instead of a
red `main` that blocks every merge and the next release
([#142](https://github.com/27b-io/anthropic-lb/issues/142)). Fix new lints
inside the bump PR; don't weaken `-Dwarnings`. Reproduce a bump locally with
`rustup toolchain install <new-version> --profile minimal --component clippy && RUSTFLAGS="-Dwarnings" cargo +<new-version> clippy --all-targets`.
If the lints can't be fixed right now, close the bump PR — `main` stays on the
old pin and Renovate reopens it on the next run.

```bash
# Run all tests
cargo test

# Lint gates (same as CI)
cargo fmt --check
RUSTFLAGS="-Dwarnings" cargo clippy --all-targets

# Coverage report (requires cargo-llvm-cov)
cargo llvm-cov
```

---

## License

MIT License — see [LICENSE](LICENSE) for details.

---

<div align="center">

**[Crates.io](https://crates.io/crates/anthropic-lb)** · **[GitHub](https://github.com/27b-io/anthropic-lb)**

</div>
