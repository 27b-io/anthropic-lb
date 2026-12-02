use crate::*;

// ── Handler ─────────────────────────────────────────────────────────

/// Outcome of a single forward attempt to an Anthropic-protocol endpoint.
/// The retry loop in `proxy_handler` interprets the outcome:
///   - `Done(resp)`: final response — return it to the caller.
///   - `Retry { saw_529, push_skip, transient }`: try the next candidate. If
///     `push_skip` is true the caller appends the failed endpoint index to
///     its `skip` list; if `saw_529` is true the loop will BEBO-retry once
///     this round exhausts. `transient` marks a transport-level send failure
///     (ETIMEDOUT/reset/closed/DNS) — the loop treats these with round-gated
///     rotation (retry the affinity/cache-warm endpoint in place on round 0,
///     rotate only on later rounds) and a transient-aware exhaustion status.
///   - `RetryRejectedByAccount(resp)`: the ACCOUNT rejected the request, not
///     the request itself — its plan lacks the model (LAB-941) or its org
///     lacks fast mode (LAB-2687). The forward path has already
///     negative-cached the endpoint; the loop rotates like a 429 while
///     stashing the upstream's error response, so a request no OTHER
///     endpoint can serve still surfaces the real error — a nonexistent-model
///     404 must not morph into a synthetic 429 that invites retries.
///   - `RetryEntitlement(resp)`: the account is out of paid extra usage for
///     this request (`is_entitlement_exhausted_400`, LAB-4729). The loop
///     re-sends ONCE, and a second entitlement 400 — or nothing left to try —
///     returns `resp` to the caller.
///   - `RetryWithoutSpeed(resp)`: the model does not accept `speed`
///     (`is_speed_unsupported_error`, LAB-4190). `proxy_handler` strips the
///     field from the request for this and every later attempt and re-sends
///     to the SAME endpoint at once: no skip, no mark, no rotation spent.
///     With nothing left to strip, `resp` goes to the caller.
// Response payloads are boxed so the enum stays small (one word per payload):
// it rides in the Err of `classify_retry_status`'s Result, where an inline
// `Response` is 128+ bytes on the hot success path (clippy::result_large_err —
// same pattern as `authenticate` / `reserve_request_body`).
pub(crate) enum ForwardOutcome {
    Done(Box<Response>),
    RetryRejectedByAccount(Box<Response>),
    RetryEntitlement(Box<Response>),
    RetryWithoutSpeed(Box<Response>),
    Retry {
        saw_529: bool,
        push_skip: bool,
        transient: bool,
    },
}

/// Non-transient rotation: skip this endpoint and try the next candidate.
/// Pre-dates the `ForwardOutcome` return type as a bare `None`.
pub(crate) const ROTATE: ForwardOutcome = ForwardOutcome::Retry {
    saw_529: false,
    push_skip: true,
    transient: false,
};

/// True when an upstream error body says this ACCOUNT cannot serve the
/// requested model — distinct from a malformed request (LAB-941). Matched
/// conservatively against observed wire formats:
///   - Anthropic: 404 `{"type":"error","error":{"type":"not_found_error",
///     "message":"model: <id>"}}` — also what subscription accounts return
///     for models outside their plan. Matched only when `<id>` is `model`,
///     the model the request asked for, so a 404 can mark only the model it
///     names, even where the proxy and upstream read a different one of two
///     duplicate `model` keys.
///   - LiteLLM-style gateways: 400 `{"error":{"message":"/<route>: Invalid
///     model name passed in model=<id>. …"}}`, anchored as
///     `is_gateway_model_rejection` requires (observed live from an
///     OpenAI-protocol LiteLLM gateway, 2026-07-27). Free text, so matched
///     for `Protocol::OpenAI` endpoints only: Anthropic echoes client-chosen
///     field names into its 400s (`<field>: Extra inputs are not permitted`),
///     so on an Anthropic endpoint the phrase is client-controlled and one
///     request could negative-cache the model for every client (LAB-5235). See
///     `is_gateway_model_rejection` for why it is anchored and bound to
///     `model`, the model the request asked for.
///   - OpenAI: `{"error":{"code":"model_not_found", ...}}`.
fn is_model_unsupported_error(
    status: StatusCode,
    body: &serde_json::Value,
    protocol: Protocol,
    model: &str,
) -> bool {
    if status != StatusCode::NOT_FOUND && status != StatusCode::BAD_REQUEST {
        return false;
    }
    let Some(err) = body.get("error") else {
        return false;
    };
    let msg = err.get("message").and_then(|v| v.as_str()).unwrap_or("");
    if err.get("type").and_then(|v| v.as_str()) == Some("not_found_error")
        && msg.strip_prefix("model: ") == Some(model)
    {
        return true;
    }
    if err.get("code").and_then(|v| v.as_str()) == Some("model_not_found") {
        return true;
    }
    protocol == Protocol::OpenAI && is_gateway_model_rejection(msg, model)
}

/// LiteLLM's own model rejection, as observed live:
/// `/chat/completions: Invalid model name passed in model=<id>. Call …`.
/// Anchored at the message start and bound to the requested model, because
/// the same field carries provider errors the gateway relays, and those can
/// echo client-chosen keys mid-message, as in
/// `litellm.BadRequestError: …Exception - {… "<key>: Extra inputs are not
/// permitted" …}`. A substring match would let a key containing the phrase
/// mark the model unsupported for everyone.
fn is_gateway_model_rejection(msg: &str, model: &str) -> bool {
    let Some((route, rest)) = msg.split_once(": ") else {
        return false;
    };
    route.starts_with('/')
        && rest
            .strip_prefix("Invalid model name passed in model=")
            .and_then(|r| r.strip_prefix(model))
            .is_some_and(|r| r.starts_with('.'))
}

/// Exact upstream text of the org-level fast-mode 400 (observed
/// 2026-09-02, LAB-2687), replayed on the warm negative-cache path where no
/// upstream response exists. The matcher requires this exact string, so if
/// upstream rewords it, rotation stops and the 400 reaches the client as it
/// did before LAB-2687.
const FAST_MODE_NOT_ENABLED_MSG: &str = "Fast mode is not enabled for your organization. An organization admin must enable this feature.";

/// True when an upstream 400 says this ACCOUNT's org has fast mode disabled
/// (LAB-2687): 400 `{"type":"error","error":{"type":"invalid_request_error",
/// "message":"Fast mode is not enabled for your organization. ..."}}`.
/// Exact-matched against `FAST_MODE_NOT_ENABLED_MSG`, not a substring: the
/// message is upstream text the client does not control, but a client can
/// still provoke an unrelated 400 whose echoed content happens to contain
/// this clause (an unrecognized top-level field literally named the phrase),
/// so a `.contains` match plus an unguarded caller could walk and mark every
/// reachable account on a single crafted request. The caller additionally
/// requires a fast request, and `classify_rejection` vetoes a passthrough
/// endpoint — otherwise the 400 is not about this account's org, and never
/// grounds to mark it.
fn is_fast_mode_not_enabled_error(status: StatusCode, body: &serde_json::Value) -> bool {
    status == StatusCode::BAD_REQUEST
        && body.pointer("/error/type").and_then(|v| v.as_str()) == Some("invalid_request_error")
        && body
            .pointer("/error/message")
            .and_then(|v| v.as_str())
            .is_some_and(|m| m == FAST_MODE_NOT_ENABLED_MSG)
}

/// Upstream text of the model-capability 400 after the quoted model id
/// (observed 2026-09-29, LAB-4190).
const SPEED_UNSUPPORTED_SUFFIX: &str =
    "' does not support the `speed` parameter. This feature is only available on supported models.";

/// True when an upstream 400 says the MODEL does not accept `speed`, whatever
/// its value (LAB-4190): 400 `{"type":"error","error":{"type":
/// "invalid_request_error","message":"'<id>' does not support the `speed`
/// parameter. This feature is only available on supported models."}}`.
/// Every account gives it, so rotating cannot help; the request is fine
/// without the field. Exact-matched around the id, and the id is not bound to
/// the requested model: upstream names the resolved id (`claude-haiku-4-5` →
/// `claude-haiku-4-5-20251001`). It needs no binding, because the remedy is
/// per request and learns nothing.
fn is_speed_unsupported_error(status: StatusCode, body: &serde_json::Value) -> bool {
    status == StatusCode::BAD_REQUEST
        && body.pointer("/error/type").and_then(|v| v.as_str()) == Some("invalid_request_error")
        && body
            .pointer("/error/message")
            .and_then(|v| v.as_str())
            .and_then(|m| m.strip_prefix('\''))
            .and_then(|m| m.strip_suffix(SPEED_UNSUPPORTED_SUFFIX))
            .is_some_and(|id| !id.is_empty() && !id.contains('\''))
}

/// Anchor for the entitlement 400 (LAB-4729). Only the first sentence: the
/// second names who can add more ("Ask your workspace admin …") and varies by
/// plan, the first is the condition itself.
const ENTITLEMENT_400_ANCHOR: &str = "You're out of extra usage";

/// True when an upstream 400 is Anthropic refusing the request because the
/// ACCOUNT's paid extra usage is exhausted — account state wearing a client-
/// error status (LAB-4729). Observed live 2026-09-22:
///   400 `{"type":"error","error":{"type":"invalid_request_error",
///   "message":"You're out of extra usage. Ask your workspace admin to add
///   more so you can keep going."}}`
/// Every other 400 is the caller's own error and must reach it unchanged, so
/// this is deliberately narrow: exact `error.type` and a message ANCHORED at
/// its start — a substring match (`usage`, `extra usage`) would reroute real
/// client errors that merely mention the word.
fn is_entitlement_exhausted_400(status: StatusCode, body: &serde_json::Value) -> bool {
    status == StatusCode::BAD_REQUEST
        && body.pointer("/error/type").and_then(|v| v.as_str()) == Some("invalid_request_error")
        && body
            .pointer("/error/message")
            .and_then(|v| v.as_str())
            .is_some_and(|m| m.starts_with(ENTITLEMENT_400_ANCHOR))
}

/// Account or model state an upstream 4xx reports: the request itself was
/// fine, and another endpoint may serve it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UpstreamRejection {
    /// `is_model_unsupported_error`.
    ModelUnsupported,
    /// `is_entitlement_exhausted_400`.
    Entitlement,
    /// `is_fast_mode_not_enabled_error`. Reports this account's org only
    /// when the request asked for fast mode; the caller decides.
    FastModeDisabled,
    /// `is_speed_unsupported_error`. Model state, not account state: no
    /// other endpoint serves the request with `speed`, and every endpoint
    /// serves it without.
    SpeedUnsupported,
}

/// Read account or model state out of an upstream error. The classifiers it
/// calls are private to this module, and that is what keeps every forward
/// path behind the request-body and caller-credential vetoes: code outside
/// this module cannot reach them except through here. A classifier added
/// later must stay private too. `model` is the model the request asked for,
/// and `sent_body` the request body exactly as it went to this endpoint.
///
/// `caller_credential` is true when the request went out with the caller's
/// own auth (a passthrough endpoint). The error then describes the caller's
/// plan, not the endpoint, so it is never endpoint state: marking the
/// endpoint would take it away from every other caller, and re-sending would
/// cover the caller's own limits with a pooled account (LAB-6005).
pub(crate) fn classify_rejection(
    status: StatusCode,
    err_body: &serde_json::Value,
    protocol: Protocol,
    model: &str,
    sent_body: &[u8],
    caller_credential: bool,
) -> Option<UpstreamRejection> {
    if caller_credential {
        return None;
    }
    let verdict = if is_model_unsupported_error(status, err_body, protocol, model) {
        UpstreamRejection::ModelUnsupported
    } else if is_entitlement_exhausted_400(status, err_body) {
        UpstreamRejection::Entitlement
    } else if is_fast_mode_not_enabled_error(status, err_body) {
        UpstreamRejection::FastModeDisabled
    } else if is_speed_unsupported_error(status, err_body) {
        UpstreamRejection::SpeedUnsupported
    } else {
        return None;
    };
    // Checked after a match rather than before: it re-parses the request
    // body, and an error no classifier claims is forwarded unchanged anyway.
    (!request_explains_error(err_body, sent_body)).then_some(verdict)
}

/// True when the request body itself can account for the error, so the error
/// cannot report account or model state:
///   - `error.message` starts with `<key>:` for a top-level key of the
///     request. Anthropic's 400 for an unknown field reads `<key>: Extra
///     inputs are not permitted`, with the key echoed verbatim, so that
///     message is text the client chose. `model` is exempt: its name is fixed
///     by the API, and the genuine model rejection reads `model: <id>`.
///   - The body has more than one top-level `model` key. The proxy reads the
///     last one; an upstream that reads the first rejects a model the proxy
///     never asked for, and the `model_not_found` arm, which names no model,
///     would pin that rejection on the requested one.
///
/// A body that does not parse as a JSON object counts, since neither can then
/// be ruled out, and forwarding the error unchanged is the safe side. An empty
/// body has no keys, so it explains nothing and vetoes nothing: bodiless
/// requests do reach upstream, and vetoing them would stop a genuine
/// entitlement 400 from re-sending.
fn request_explains_error(err_body: &serde_json::Value, sent_body: &[u8]) -> bool {
    if sent_body.is_empty() {
        return false;
    }
    // Not a map: a map keeps one of two duplicate keys and hides the second.
    let Ok(TopLevelObject(entries)) =
        serde_json::from_slice::<TopLevelObject<serde::de::IgnoredAny>>(sent_body)
    else {
        return true;
    };
    if entries.iter().filter(|(k, _)| k == "model").count() > 1 {
        return true;
    }
    let Some(msg) = err_body.pointer("/error/message").and_then(|v| v.as_str()) else {
        return false;
    };
    entries.iter().any(|(k, _)| {
        k != "model"
            && msg
                .strip_prefix(k.as_str())
                .is_some_and(|rest| rest.starts_with(':'))
    })
}

/// Surface the real cause of a `reqwest::Error`. The Display form only shows
/// "error sending request for url (...)" — the actionable detail (stale pooled
/// connection closed, connection reset, DNS failure, connect refused, timeout)
/// lives in the error's `source()` chain and its `is_*` classifiers. Returns a
/// compact `kind=... cause=a -> b -> c` string for structured logs so we can
/// tell *why* upstream sends fail without guessing.
pub(crate) fn describe_reqwest_error(e: &reqwest::Error) -> String {
    let mut kinds: Vec<&str> = Vec::new();
    if e.is_connect() {
        kinds.push("connect");
    }
    if e.is_timeout() {
        kinds.push("timeout");
    }
    if e.is_body() {
        kinds.push("body");
    }
    if e.is_decode() {
        kinds.push("decode");
    }
    if e.is_request() {
        kinds.push("request");
    }
    // With `Policy::none()` on the upstream clients a redirect is a normal
    // 3xx *response* (handled in `classify_retry_status`), so this kind can
    // no longer fire there — kept because this describer is generic.
    if e.is_redirect() {
        kinds.push("redirect");
    }
    let kind = if kinds.is_empty() {
        "other".to_string()
    } else {
        kinds.join("+")
    };

    // Walk the source chain (reqwest -> hyper -> io) for the root cause.
    let mut causes: Vec<String> = Vec::new();
    let mut src = std::error::Error::source(e);
    while let Some(s) = src {
        causes.push(s.to_string());
        src = s.source();
    }
    if causes.is_empty() {
        format!("kind={kind}")
    } else {
        format!("kind={kind} cause={}", causes.join(" -> "))
    }
}

/// Classify an upstream Anthropic response status into a retry decision.
///
/// Shared by `forward_anthropic`, `forward_openai_compat_anthropic`, and
/// `try_fallback_upstream`, so retry classification cannot drift between
/// protocols. For 429 / 529 / other 5xx it records hard-limit state,
/// persists, and logs exactly as the prior inline blocks did, returning
/// `Err(ForwardOutcome::Retry { .. })`. For any non-retry status (2xx
/// success or 4xx client error) it returns `Ok(resp)` — handing the
/// response back so the caller can continue.
///
/// Any 429 with `caller_credential` set returns `Ok(resp)`, burst included.
/// The request went out with the caller's own auth (a passthrough endpoint),
/// so the 429 reports the caller's plan, not the endpoint, and is never
/// endpoint state, for the reason `classify_rejection` gives.
///
/// Fast-mode exception: a non-burst 429 on a `speed: "fast"` request returns
/// `Ok(resp)` too, uncooled and unrotated — fast mode has its own rate
/// bucket, so that 429 is not evidence about the account (LAB-2675).
///
/// `openai_error_shape` picks the error-body format for the terminal 3xx
/// arm: callers whose downstream parses OpenAI errors (`/v1/chat/completions`
/// passthrough) get `{"error":{...}}`, Anthropic-surface callers get
/// `{"type":"error",...}` — matching how every other error arm on those
/// paths translates per surface.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn classify_retry_status(
    state: &AppState,
    status: StatusCode,
    rate_info: &RwLock<RateLimitInfo>,
    endpoint_name: &str,
    resp: reqwest::Response,
    openai_error_shape: bool,
    // `fast_mode_body`: the body actually sent upstream, for the fast-mode
    // test — `None` when the protocol cannot express `speed`. Bytes rather
    // than a pre-computed bool so the parse happens only on the 429 branch
    // that needs it, and so no caller can hand this function a `false` that
    // is only true for non-429 statuses.
    fast_mode_body: Option<&bytes::Bytes>,
    caller_credential: bool,
) -> Result<reqwest::Response, ForwardOutcome> {
    // 3xx → deliberate 502. The upstream client follows no redirects
    // (`Policy::none()`), because following one would re-send the account
    // credential to the Location host. A redirect from a configured endpoint
    // is anomalous (misconfig or tampering), so it terminates the request
    // with a distinct log rather than rotating — retrying other accounts
    // against a redirecting upstream would just spray more credentialed
    // requests at it (LAB-1191 / 2026-06-02 audit finding 2).
    if status.is_redirection() {
        let location = resp
            .headers()
            .get("location")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("-");
        warn!(
            account = endpoint_name,
            status = status.as_u16(),
            location,
            "upstream returned a redirect — refusing to follow with credentials attached"
        );
        let message = format!(
            "upstream returned {} redirect; refusing to follow with credentials",
            status.as_u16()
        );
        let body = if openai_error_shape {
            serde_json::json!({
                "error": {
                    "message": message,
                    "type": "api_error",
                    "param": null,
                    "code": null
                }
            })
        } else {
            serde_json::json!({
                "type": "error",
                "error": { "type": "api_error", "message": message }
            })
        }
        .to_string();
        return Err(ForwardOutcome::Done(Box::new(
            Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap_or_else(|_| {
                    (StatusCode::BAD_GATEWAY, "upstream redirect refused").into_response()
                }),
        )));
    }

    // 429 → mark hard-limited and try next account
    if status == StatusCode::TOO_MANY_REQUESTS {
        // …unless it answered the caller's own credential. Every such 429 goes
        // back to the caller, burst included: a burst limit on the caller's
        // credential still says nothing about the endpoint. Marking would cool
        // the endpoint for every caller on every replica, and rotating would
        // cover the caller's own limit with a pooled account. Checked before
        // the fast-mode test so its bookkeeping stays out of it too.
        if caller_credential {
            info!(
                account = endpoint_name,
                "got 429 on the caller's own credential, returning it unchanged"
            );
            return Ok(resp);
        }
        // …unless the request asked for fast mode. Fast mode has its own rate
        // bucket, separate from the account's standard 5h/7d windows, so a
        // fast-mode 429 is not evidence the account is exhausted. Cooling the
        // account here would let one client looping `speed: "fast"` drain each
        // account's (smaller) fast bucket in turn and deny STANDARD traffic for
        // every other client until the cooldowns lapse — up to the emergency
        // brake (LAB-2675, from the LAB-2669 security review).
        //
        // Instead the 429 is returned to the caller unchanged: the forward path
        // reflects upstream's `retry-after` (`reflect_upstream_headers`), leaves
        // `hard_limited_until` / `remaining_*` alone, and does not rotate. That
        // is exactly what a direct Anthropic client sees, and the client — not
        // the proxy — decides whether to back off or retry at standard speed.
        // Rotating fast requests with a per-account fast cooldown was rejected:
        // more state, and one client could still sweep every account's bucket.
        //
        // The exemption defers to `is_burst_429`. A burst 429 (`x-should-retry`,
        // no `retry-after`, no rate headers) is a per-minute RPM/concurrency
        // limit on the ACCOUNT, not on a rate bucket, so it is real evidence
        // about the account whatever speed the request asked for. Exempting it
        // would leave the account pinned: standard traffic routed to it would
        // burst-429 and hard-limit it anyway. The caller still gets
        // `x-should-retry` as its transient hint (LAB-2675).
        //
        // What this does NOT buy: the ticket assumed the utilization ceilings
        // would still cover a fast request on an exhausted account, because
        // `update_rate_info_for` consumes the unified headers before
        // classification. AC-5's live probe disproved that — a fast-mode
        // response's unified headers describe the fast pool, not the account
        // — and ingesting them corrupts the account's standard view. Separate
        // defect in `update_rate_info_for`, tracked as LAB-2693; not fixable
        // from here, which runs after the ingest.
        if !is_burst_429(resp.headers())
            && fast_mode_body.is_some_and(|b| request_wants_fast_mode(b))
        {
            state.note_fast_mode_429(endpoint_name, resp.headers());
            return Ok(resp);
        }
        state
            .mark_hard_limited_for(rate_info, endpoint_name, resp.headers())
            .await;
        log_429_details(endpoint_name, resp).await;
        state.save_state().await;
        info!(account = endpoint_name, "got 429, rotating to next account");
        return Err(ForwardOutcome::Retry {
            saw_529: false,
            push_skip: true,
            transient: false,
        });
    }

    // 529 → overloaded, try next account; flag for BEBO retry if all exhausted
    if status.as_u16() == 529 {
        warn!(account = endpoint_name, "got 529, rotating to next account");
        return Err(ForwardOutcome::Retry {
            saw_529: true,
            push_skip: true,
            transient: false,
        });
    }

    // Other 5xx → transient, try next account (no BEBO retry)
    if status.is_server_error() {
        warn!(
            account = endpoint_name,
            status = status.as_u16(),
            "got server error, rotating to next account"
        );
        return Err(ForwardOutcome::Retry {
            saw_529: false,
            push_skip: true,
            transient: false,
        });
    }

    Ok(resp)
}

/// What the retry loop should do after one forward attempt's `ForwardOutcome`.
pub(crate) enum RetryStep {
    /// `Done` — hand this response back to the caller (return from the handler).
    Return(Response),
    /// Try the next candidate this round (`continue` the attempt loop).
    NextAttempt,
    /// End this round now (`break` the attempt loop) → backoff, then retry the
    /// pool. Used for a round-0 transient so the affinity/cache-warm endpoint is
    /// retried in place rather than rotated away from.
    EndRound,
}

/// Apply one forward attempt's outcome to the round bookkeeping and decide the
/// loop's next move. Shared by `proxy_handler` and `openai_chat_handler` so the
/// round-gated transient policy lives in exactly ONE place — the two retry loops
/// are otherwise byte-identical and have diverged before.
///
/// `retry_round` gates rotation: a transient (transport-level) failure on round
/// 0 keeps the affinity/cache-warm endpoint (`EndRound` → backoff → retry IT);
/// on rounds ≥1 it rotates (push skip). 429/5xx/529 always rotate immediately.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_round_outcome(
    retry_round: u32,
    outcome: ForwardOutcome,
    picked_idx: EndpointIdx,
    skip: &mut Vec<EndpointIdx>,
    saw_529: &mut bool,
    saw_transient: &mut bool,
    rejected_resp: &mut Option<Response>,
    entitlement_resp: &mut Option<(EndpointIdx, Option<Response>)>,
) -> RetryStep {
    // Any later outcome supersedes a stashed entitlement 400 as the caller's
    // answer (LAB-4729): the re-send's 404, or the 429 of a merely rate-limited
    // pool, is the truer terminal cause. The endpoint stays, so the one-shot is
    // still spent and the refuser still skipped.
    if !matches!(outcome, ForwardOutcome::RetryEntitlement(_))
        && let Some((_, stashed)) = entitlement_resp.as_mut()
    {
        *stashed = None;
    }
    match outcome {
        ForwardOutcome::Done(resp) => RetryStep::Return(*resp),
        // `proxy_handler` acts on a speed rejection before the outcome gets
        // here, so arriving means nothing was left to strip (LAB-4190).
        ForwardOutcome::RetryWithoutSpeed(resp) => RetryStep::Return(*resp),
        // Account-level rejection (model outside its plan, LAB-941; org lacks
        // fast mode, LAB-2687): rotate immediately (another account may serve
        // it) but keep the upstream's error in hand for the case where none does.
        ForwardOutcome::RetryRejectedByAccount(resp) => {
            *rejected_resp = Some(*resp);
            skip.push(picked_idx);
            RetryStep::NextAttempt
        }
        // Account out of extra usage (LAB-4729): re-send ONCE per request.
        // The refusal is scoped to a class of request, so every account may
        // give it — rotating on each would sweep the whole pool for a request
        // nothing can serve. A second one goes to the caller as-is. The
        // refusing endpoint rides along so every later round skips it too:
        // it is not cooled, and `skip` resets per round.
        ForwardOutcome::RetryEntitlement(resp) => {
            if entitlement_resp.is_some() {
                return RetryStep::Return(*resp);
            }
            *entitlement_resp = Some((picked_idx, Some(*resp)));
            skip.push(picked_idx);
            RetryStep::NextAttempt
        }
        ForwardOutcome::Retry {
            saw_529: s,
            push_skip,
            transient,
        } => {
            if s {
                *saw_529 = true;
            }
            if transient {
                *saw_transient = true;
                // Round 0: do NOT rotate — keep the affinity/cache-warm endpoint
                // and end the round so the backoff retries IT (a sub-second blip
                // becomes a cache HIT, not a cold-cache write on a cold endpoint).
                if retry_round == 0 {
                    return RetryStep::EndRound;
                }
                // Round ≥1: the warm endpoint failed a backoff-retry too — it is
                // genuinely down, so rotate across the pool.
                skip.push(picked_idx);
            } else if push_skip {
                skip.push(picked_idx); // 429/5xx/529: immediate rotation (unchanged)
            }
            RetryStep::NextAttempt
        }
    }
}

/// After a round completes, decide whether to retry the whole pool (after a
/// backoff). Pure rate-limit exhaustion (no 529, no transient) does not retry —
/// rotating cannot help. A transient-only round gets the smaller
/// `MAX_TRANSIENT_RETRIES` budget; a 529 round keeps the loop's full
/// `MAX_529_RETRIES` budget.
pub(crate) fn round_should_continue(retry_round: u32, saw_529: bool, saw_transient: bool) -> bool {
    if !(saw_529 || saw_transient) {
        return false; // (a) pure rate-limit exhaustion — rotating won't help
    }
    if !saw_529 && saw_transient && retry_round >= MAX_TRANSIENT_RETRIES {
        return false; // (b) transient budget spent → fail clean
    }
    true // (c) 529 keeps its full loop budget
}

/// Backoff before re-trying the whole pool. A 529 (overload) round uses the long
/// base; a purely-transient round uses the short base. Doubles per round.
pub(crate) fn round_backoff_delay(retry_round: u32, last_saw_529: bool) -> Duration {
    let base = if last_saw_529 {
        RETRY_529_BASE_DELAY
    } else {
        TRANSIENT_BASE_DELAY
    };
    base * 2u32.pow(retry_round - 1)
}

/// Final response when all retry rounds are exhausted. A transient-only
/// exhaustion (transport failures, no 529) is a retryable `503 + Retry-After`:
/// the client reads `Retry-After` to time its backoff, and `503` honestly
/// signals a transient upstream rather than account rate-limiting. Both Claude
/// Code and the Anthropic SDKs retry 429 and 503 alike — `Retry-After` is the
/// load-bearing signal here, not the status class. Rate-limit exhaustion (or any
/// round that also saw a 529) stays `429` with NO `Retry-After`: recovery there
/// is on the order of minutes/hours, so a short retry hint would tight-loop the
/// client into a still-exhausted pool.
///
/// When an account eligible for this request (`fast`) reported `model` not
/// found, the 429's message says so. Status, type and headers do not change:
/// the accounts that were only cooling were never asked and may serve the
/// model (`pool_cannot_serve` decides the 404). The bare "exhausted all
/// endpoints" sent callers and operators chasing capacity when the cause was a
/// model id the accounts that answered did not know. Both log lines carry
/// `client_id` and `model`, so an exhaustion is attributable without
/// correlating timestamps against `proxied` lines.
///
/// `allowed` is the caller's `allowed_endpoints`: for such a caller the
/// "pool" is that set, so the reply and its counter describe the set, and
/// both log lines carry `allow_listed=true` to tell one client's exhausted
/// set from an exhausted pool.
pub(crate) fn exhaustion_response(
    state: &AppState,
    last_saw_transient: bool,
    last_saw_529: bool,
    client_id: &str,
    model: &str,
    fast: FastRequest,
    allowed: Option<&[String]>,
) -> Response {
    if last_saw_transient && !last_saw_529 {
        state.pool_exhausted[PoolExhaustion::Transient as usize].fetch_add(1, Ordering::Relaxed);
        warn!(
            // Quoted, not Display: both are client input (a legacy caller
            // asserts its own `x-client-id`), and quoting stops a space in
            // either from forging another field on the line. `model` is body
            // text, so it takes `GoQuoted` (see its rule).
            client_id = ?client_id,
            model = %GoQuoted(&truncate_label(model)),
            allow_listed = allowed.is_some(),
            "all endpoints transient-failed after backoff; returning retryable 503"
        );
        let mut resp = proxy_error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "overloaded_error",
            "upstream temporarily unreachable",
        );
        resp.headers_mut()
            .insert("retry-after", HeaderValue::from_static("1"));
        return resp;
    }
    state.pool_exhausted[PoolExhaustion::RateLimited as usize].fetch_add(1, Ordering::Relaxed);
    warn!(
        client_id = ?client_id,
        model = %GoQuoted(&truncate_label(model)),
        allow_listed = allowed.is_some(),
        "all endpoints exhausted (rate-limited)"
    );
    // The model is the caller's own, and a negative-cache hit bounds it to
    // UNSUPPORTED_MODEL_MAX_BYTES. No account names or counts: those are pool
    // internals.
    let message = if state.model_rejected_somewhere(model, fast, allowed) {
        format!(
            "exhausted all endpoints: accounts that answered report model {model} not found; \
             the rest are rate-limited or unavailable"
        )
    } else {
        "exhausted all endpoints".to_owned()
    };
    proxy_error_response(StatusCode::TOO_MANY_REQUESTS, "rate_limit_error", &message)
}

/// Synthesized model-unsupported 404 for the warm negative-cache path: every
/// eligible endpoint is already cached as rejecting `model`, so the pool
/// empties before any forward attempt runs and there is no upstream response
/// to stash. Mirrors Anthropic's canonical not-found envelope (`"model: <id>"`
/// is the wire format accounts actually return); `openai_shape` emits the
/// OpenAI error shape for the compat handler instead. Cannot echo cached
/// upstream bytes: the cache stores no bodies, and a body cached from one
/// protocol would be wrong for the other handler's clients (LAB-941).
pub(crate) fn model_unsupported_response(model: &str, openai_shape: bool) -> Response {
    let body = if openai_shape {
        // OpenAI's canonical model-not-found envelope: type is
        // invalid_request_error (an OpenAI type — not Anthropic's
        // not_found_error), with the specific cause in `code`.
        serde_json::json!({
            "error": {
                "message": format!("model: {model}"),
                "type": "invalid_request_error",
                "param": null,
                "code": "model_not_found"
            }
        })
    } else {
        serde_json::json!({
            "type": "error",
            "error": { "type": "not_found_error", "message": format!("model: {model}") }
        })
    };
    (
        StatusCode::NOT_FOUND,
        [("content-type", "application/json")],
        body.to_string(),
    )
        .into_response()
}

/// Anthropic-shaped JSON error envelope for every proxy-generated admission
/// denial on the SDK surfaces, `/v1/messages` and `/v1/chat/completions`
/// (LAB-4129, LAB-4153): the IP-allowlist 403, the failed-auth throttle 429
/// (shared with the admin surfaces through `authorize_admin`),
/// `authenticate` 401, `pre_request_gate` 403/429,
/// `deny_admin_reader`'s read-only-principal 403 (LAB-4395),
/// `reserve_request_body` 503, `read_body_bounded` 408 and bad-body 400, the
/// untranslatable-request 400, the fast-mode 400 replayed on
/// the warm negative-cache path (LAB-2687), `proxy_handler`'s 400 for
/// a valid-JSON non-object body (LAB-4314) — the router fallback, so any
/// method on any path — and `exhaustion_response`'s 429/503. This is not the
/// whole error surface — the admin surfaces' own 403s (the `/_stats` and
/// `/metrics` IP allowlist, `authorize_admin`'s operator/reader check) and
/// proxy-internal 5xx still return `text/plain`, and `openai_chat_handler`'s
/// own parse 400s (`invalid JSON`, non-object body) are OpenAI-shaped via
/// `openai_invalid_request_response`, the shape that surface relays upstream
/// errors in (LAB-4323).
///
/// Every 429 shares `rate_limit_error`: that is the type Anthropic binds
/// to 429, and a narrower invented one would break SDK matching. What
/// separates them on the wire is `retry-after` — budget, utilization and the
/// failed-auth throttle carry one, the emergency brake and rate-limited
/// exhaustion deliberately do not. Two types are ours rather than
/// Anthropic's, which binds `overloaded_error` to 529 and has no 408 type at
/// all: `503 overloaded_error` and `408 timeout_error` name a condition found
/// *here* (load shed, or every upstream unreachable), not an upstream error
/// relayed.
///
/// Deliberately NOT surface-shaped, unlike `guard_blocked_response` and
/// `model_unsupported_response`: those carry a machine-readable cause in
/// `error.code` that OpenAI-compat clients match on. For these denials the
/// status code is the signal — OpenAI SDKs map it to the exception class and
/// read `error.message`, which both envelope shapes carry.
pub(crate) fn proxy_error_response(
    status: StatusCode,
    error_type: &str,
    message: &str,
) -> Response {
    (
        status,
        [("content-type", "application/json")],
        serde_json::json!({
            "type": "error",
            "error": { "type": error_type, "message": message }
        })
        .to_string(),
    )
        .into_response()
}

/// Upstream's back-off hints: `retry-after` on a forwarded 4xx, and the
/// transient `x-should-retry`. Every site that forwards an upstream error
/// keeps these.
pub(crate) const RETRY_HINT_HEADERS: [&str; 2] = ["retry-after", "x-should-retry"];

/// Copy the allow-listed upstream response headers onto `builder`. Everything
/// not listed here stays behind the proxy (LAB-1191 / 2026-06-02 audit
/// finding 3: the old copy-everything loop leaked `anthropic-ratelimit-*` —
/// the pooled capacity of every account — plus `set-cookie` and
/// org-identifying headers). `expose_ratelimit` (config
/// `expose_upstream_ratelimit_headers`, trusted networks only) restores the
/// `anthropic-ratelimit-*` passthrough for tooling that reads it. Two other
/// sites reflect upstream headers: `forward_anthropic`'s body-read-failure
/// 502 arm copies `anthropic-ratelimit-*` behind the same flag, and
/// `forward_openai_compat_anthropic`'s error rebuild copies `RETRY_HINT_HEADERS`.
fn reflect_upstream_headers(
    mut builder: axum::http::response::Builder,
    headers: &reqwest::header::HeaderMap,
    expose_ratelimit: bool,
) -> axum::http::response::Builder {
    // What SDKs need to function: body framing (content-type/length),
    // SSE cache hint and the Anthropic request id for error reports, plus
    // `RETRY_HINT_HEADERS`.
    const ALLOWED: &[&str] = &[
        "content-type",
        "content-length",
        "cache-control",
        "request-id",
    ];
    for (k, v) in headers.iter() {
        let name = k.as_str();
        if ALLOWED.contains(&name)
            || RETRY_HINT_HEADERS.contains(&name)
            || (expose_ratelimit && name.starts_with("anthropic-ratelimit-"))
        {
            builder = builder.header(k, v);
        }
    }
    builder
}

/// Total budget for a streamed upstream request, in seconds. reqwest's
/// `timeout` runs until the body is fully read, so on a stream it caps the
/// generation itself: at 900 s it cut every reply over about 95K output
/// tokens on a fast model. Stalls are `STREAMING_STALL_SECS`'s job; this is
/// only a backstop for a stream that trickles forever, about 3x a full
/// 128K-token reply.
pub(crate) const STREAMING_TOTAL_SECS: u64 = 3600;
/// Longest inter-chunk silence a stream may have, in seconds: the stall guard
/// that catches a dead stream. 180 s so extended-thinking pauses, which can
/// exceed 90 s between chunks, don't trip it.
pub(crate) const STREAMING_STALL_SECS: u64 = 180;
/// Total budget for a non-streaming upstream request, in seconds. It has no
/// stall guard: its only bytes arrive when generation completes (LAB-718).
/// Anthropic refuses non-streaming requests it expects to run longer.
pub(crate) const NONSTREAMING_TOTAL_SECS: u64 = 900;

/// An upstream budget in seconds as a `Duration`; tests run 200x faster so
/// the budgets can be exercised in seconds.
pub(crate) const fn upstream_budget(secs: u64) -> Duration {
    if cfg!(test) {
        Duration::from_millis(secs * 5)
    } else {
        Duration::from_secs(secs)
    }
}

/// Upstream client for streamed requests (`AppState::client`).
pub(crate) fn streaming_client() -> Client {
    upstream_client_builder()
        .timeout(upstream_budget(STREAMING_TOTAL_SECS))
        .read_timeout(upstream_budget(STREAMING_STALL_SECS))
        .build()
        .expect("failed to build HTTP client")
}

/// Upstream client for non-streaming requests (`AppState::client_nonstreaming`).
pub(crate) fn nonstreaming_client() -> Client {
    upstream_client_builder()
        .timeout(upstream_budget(NONSTREAMING_TOTAL_SECS))
        .build()
        .expect("failed to build non-streaming HTTP client")
}

/// Knob chain shared by both upstream clients; each sets its own timeouts.
///
/// Liveness knobs are load-bearing against Anthropic's Cloudflare edge: h2
/// PING (while_idle) evicts half-closed pooled streams before they're reused,
/// and pool_idle_timeout keeps connections warm through Claude Code
/// read/think pauses so a burst doesn't pay a fresh TLS handshake.
pub(crate) fn upstream_client_builder() -> reqwest::ClientBuilder {
    Client::builder()
        // Never follow redirects: every upstream request carries an account
        // credential (Authorization / x-api-key), and reqwest re-sends it to
        // the redirect target. A 3xx surfaces as a response and is turned
        // into a deliberate 502 by `classify_retry_status` (LAB-1191 /
        // 2026-06-02 audit finding 2).
        .redirect(reqwest::redirect::Policy::none())
        // 4s (was 10): a blackholed connect fails fast so the transient
        // backoff-retry recovers in seconds. pool_idle_timeout stays 300s —
        // it keeps conns warm across Claude Code think-pauses.
        .connect_timeout(Duration::from_secs(4))
        .tcp_keepalive(Duration::from_secs(30))
        .http2_keep_alive_interval(Duration::from_secs(20))
        .http2_keep_alive_timeout(Duration::from_secs(10))
        .http2_keep_alive_while_idle(true)
        .pool_idle_timeout(Duration::from_secs(300))
}

/// True when the request body asks for SSE (`"stream": true`). Absent flag or
/// an unparseable body counts as non-streaming — Anthropic's default. Parsing
/// the body again here (it was already parsed for fingerprints/cache
/// injection) costs microseconds against a multi-second LLM call and keeps
/// the wide `forward_anthropic` signature unchanged.
fn request_wants_stream(body: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .map(|v| body_wants_stream(&v))
        .unwrap_or(false)
}

/// The streaming predicate on an already-parsed body. Single definition
/// shared by `request_wants_stream` and the response-cache gate so the two
/// can never disagree on what "streaming" means.
fn body_wants_stream(body: &serde_json::Value) -> bool {
    body.get("stream")
        .and_then(|s| s.as_bool())
        .unwrap_or(false)
}

/// True when the request body asks for fast mode (top-level `"speed":
/// "fast"`, the body half of the `fast-mode-*` beta). Absent field or an
/// unparseable body counts as standard speed — Anthropic's default.
///
/// Fast mode bills against a rate bucket that is SEPARATE from the account's
/// standard 5h/7d windows, so a `429` on a fast request says nothing about
/// the account's standard headroom (LAB-2675).
fn request_wants_fast_mode(body: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .map(|v| body_wants_fast_mode(&v))
        .unwrap_or(false)
}

/// The fast-mode predicate on an already-parsed body. Single definition,
/// same split as `request_wants_stream` / `body_wants_stream`, so every
/// fast-mode decision in the proxy agrees on what "fast" means.
fn body_wants_fast_mode(body: &serde_json::Value) -> bool {
    body.get("speed").and_then(|s| s.as_str()) == Some("fast")
}

/// Caller-identity headers that must not leave this proxy. The IP set is what
/// fronting hops (cloudflared, the Cloudflare Worker, nginx-ingress) carry the
/// caller's address in — `resolve_client_ip` reads only `x-forwarded-for`; the
/// rest are stripped so they cannot leak either. The `x-*-id` set is this
/// proxy's own client/agent/session vocabulary. Relayed upstream, any of them
/// ties a pooled-account request to the individual caller behind the proxy
/// (GH #168). Deliberately absent: Claude Code's native
/// `x-claude-code-session-id` (GH #171, operator decision) and edge-added
/// `cf-*`, which the ingress strips (GH #166).
const CLIENT_IDENTITY_HEADERS: &[&str] = &[
    "x-forwarded-for",
    "x-real-ip",
    "forwarded",
    "true-client-ip",
    "x-client-id",
    "x-agent-id",
    "x-session-id",
];

pub(crate) fn strip_client_identity_headers(headers: &mut axum::http::HeaderMap) {
    for name in CLIENT_IDENTITY_HEADERS {
        headers.remove(*name);
    }
}

/// Headers a browser adds to an extension's or page's `fetch`, which the
/// caller cannot remove (`Origin` and `Sec-Fetch-*` are forbidden request
/// headers). Relayed upstream, `Origin` makes Anthropic treat the request as
/// a browser CORS call, and an organisation that disallows those answers 401
/// even with a valid key (LAB-11390). The upstream call is server-to-server,
/// so none of them describe it. Stripped unconditionally: unlike
/// `CLIENT_IDENTITY_HEADERS`, no operator wants them relayed.
pub(crate) fn strip_browser_context_headers(headers: &mut axum::http::HeaderMap) {
    headers.remove("origin");
    headers.remove("referer");
    let sec_fetch: Vec<_> = headers
        .keys()
        .filter(|name| name.as_str().starts_with("sec-fetch-"))
        .cloned()
        .collect();
    for name in sec_fetch {
        headers.remove(name);
    }
}

/// Forward one Anthropic-protocol request to a single `Endpoint`. The caller
/// passes the picked endpoint and its pool index (used for `skip` and usage
/// accounting).
/// `ep` is the endpoint to forward to; `endpoint_idx` is its index in
/// `state.endpoints`. Both are required: the streaming path spawns a
/// detached 'static task that must re-borrow the endpoint from a cloned
/// Arc<AppState> — a borrowed &Endpoint cannot cross the spawn boundary,
/// so the task captures the Copy `endpoint_idx` and re-indexes.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn forward_anthropic(
    state: &Arc<AppState>,
    parts: &axum::http::request::Parts,
    body_bytes: &bytes::Bytes,
    oauth_body_bytes: &bytes::Bytes,
    is_fast_mode: bool,
    ep: &Endpoint,
    endpoint_idx: usize,
    req_id: &str,
    caller: &Caller,
    client_ver: &str,
    client_ip: &std::net::IpAddr,
    agent_id: &str,
    session_id: &str,
    model: &str,
    fp: Option<&str>,
    session_key: Option<&str>,
    request_start: std::time::Instant,
) -> ForwardOutcome {
    let client_id = caller.name();
    let token = ep.token.as_str();
    let passthrough = ep.passthrough;
    let endpoint_name = ep.name.as_str();
    let rate_info = &ep.rate_info;
    let url = format!(
        "{}{}",
        ep.base_url,
        parts
            .uri
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or("/")
    );

    // Non-streaming requests get the client WITHOUT the SSE-tuned read_timeout:
    // their only response bytes arrive when generation completes, so a
    // read_timeout is a de-facto 180s cap on generation time (LAB-718).
    let http_client = if request_wants_stream(body_bytes) {
        &state.client
    } else {
        &state.client_nonstreaming
    };
    let mut upstream_req = http_client.request(parts.method.clone(), &url);

    // Forward headers
    let mut headers = parts.headers.clone();
    headers.remove("host");
    headers.remove("content-length"); // body size may change after cache injection
    headers.remove("accept-encoding"); // need plaintext SSE to extract token usage
    strip_browser_context_headers(&mut headers);
    if !state.forward_caller_identity {
        strip_client_identity_headers(&mut headers);
    }

    // Default anthropic-version if client didn't set it
    if !headers.contains_key("anthropic-version") {
        headers.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
    }

    // Auth: passthrough keeps caller's headers, otherwise inject account token
    let dropped = inject_account_auth(
        &mut headers,
        token,
        passthrough,
        &state.allowed_client_betas,
    );
    state.record_dropped_beta_flags(client_id, &dropped);

    // LAB-1261: header/body coherence. The filter above edits the HEADER;
    // several betas are paired with a top-level body field that only exists
    // when the flag is declared, and forwarding that field without its flag
    // is a hard upstream 400 rather than the graceful degrade the filter was
    // written for. Strip the orphaned half here so the request stays
    // coherent — for any beta family, including ones the LB has never seen.
    //
    // Reachable only on the OAuth branch (the only one that filters), which
    // is also the only branch where `req_body` picks the OAuth variant, so
    // that is the variant rewritten.
    // Scoped to the Messages schema `BASE_BODY_FIELDS` actually describes.
    // `proxy_handler` is the router's catch-all, so `/v1/messages/batches`
    // (`requests`), `/v1/complete` (`prompt`) and anything else arrive here
    // too — running a Messages-only field list over those bodies deletes them
    // outright.
    let messages_schema = is_messages_schema_path(parts.uri.path());
    let coherent_body = if messages_schema {
        strip_orphaned_beta_body_fields(
            oauth_body_bytes,
            headers
                .get("anthropic-beta")
                .and_then(|v| v.to_str().ok())
                .unwrap_or(""),
            &dropped,
        )
    } else {
        None
    };
    if let Some((_, stripped)) = &coherent_body {
        state.record_stripped_body_fields(client_id, stripped, &dropped);
    }
    // Stripping `speed` invalidates the fast-mode classification
    // `proxy_handler` made on the pre-filter body: what goes upstream is a
    // standard request, so it draws the standard rate bucket, not the fast
    // one (LAB-2693). Only reachable under a custom `allowed_client_betas`
    // that omits `fast-mode-*`; the default carries it.
    let is_fast_mode = is_fast_mode
        && !coherent_body
            .as_ref()
            .is_some_and(|(_, stripped)| stripped.iter().any(|f| f == "speed"));

    // Context window for the session registry: 200k, or 1M when the request
    // carries the `context-1m` beta (per-request, so a mixed client is
    // tracked at the window each request actually ran under). Read from the
    // FILTERED outbound headers, not the client's raw ones — if the beta
    // allow-list stripped `context-1m`, the upstream runs this request at
    // 200k and the accounting must agree (PR #116 review).
    let context_window = context_window_for(model, request_has_1m_beta(&headers));

    // Debug: log outbound auth method and key headers
    if tracing::enabled!(tracing::Level::DEBUG) {
        let auth_method = if passthrough {
            "passthrough"
        } else if token.starts_with(OAUTH_TOKEN_PREFIX) {
            "oauth"
        } else {
            "api-key"
        };
        debug!(
            req_id,
            account = endpoint_name,
            auth_method,
            body_bytes = if token.starts_with(OAUTH_TOKEN_PREFIX) {
                oauth_body_bytes.len()
            } else {
                body_bytes.len()
            },
            has_anthropic_beta = headers
                .get("anthropic-beta")
                .map(|v| v.to_str().unwrap_or("-")),
            has_anthropic_version = headers
                .get("anthropic-version")
                .map(|v| v.to_str().unwrap_or("-")),
            "<<< outbound to upstream"
        );
    }

    upstream_req = upstream_req.headers(headers);
    // Use OAuth variant (with CC system prompt) for OAuth tokens, and its
    // beta-coherent rewrite when the filter orphaned a body field (LAB-1261).
    let req_body = if token.starts_with(OAUTH_TOKEN_PREFIX) {
        match &coherent_body {
            Some((rewritten, _)) => rewritten,
            None => oauth_body_bytes,
        }
    } else {
        // Only the OAuth arm of `inject_account_auth` fills `dropped`, so a
        // rewrite here would be discarded after `record_stripped_body_fields`
        // and the fast-mode reclassification had already acted on it.
        debug_assert!(coherent_body.is_none());
        body_bytes
    };
    // LAB-5970: a `models` allow-list on the client or on THIS endpoint would
    // be escaped by a server-side fallback to a model it does not name — see
    // `ANTHROPIC_FALLBACK_FIELDS`. Applied to every auth type: API-key and
    // passthrough endpoints forward client betas unfiltered, so this cannot
    // ride on the beta allow-list. Batches nest the field and Anthropic
    // rejects it there.
    let models_restricted = caller.attempt_restricts_models(ep);
    let fallback_free = (messages_schema && models_restricted)
        .then(|| strip_top_level_fields(req_body, ANTHROPIC_FALLBACK_FIELDS))
        .flatten();
    if fallback_free.is_some() {
        debug!(
            req_id,
            client_id,
            account = endpoint_name,
            "models allow-list: stripped top-level fallbacks"
        );
    }
    let req_body = fallback_free.as_ref().unwrap_or(req_body);
    upstream_req = upstream_req.body(req_body.clone());

    let resp = match upstream_req.send().await {
        Ok(r) => r,
        Err(e) => {
            error!(account = endpoint_name, detail = %describe_reqwest_error(&e), "upstream request failed: {e}");
            // Surface the failure on the dashboard by kind before it becomes a
            // client error. `is_timeout`/`is_connect` are the same classifiers
            // `describe_reqwest_error` uses for the log line above.
            let kind = if e.is_timeout() {
                "timeout"
            } else if e.is_connect() {
                "connect"
            } else {
                "other"
            };
            *state.lock_transport_errors().entry(kind).or_insert(0) += 1;
            // Feed the per-endpoint circuit breaker: enough consecutive
            // failures and this endpoint leaves the routing pool entirely.
            state.record_transport_failure(endpoint_idx).await;
            // Transport-level send failure (ETIMEDOUT/reset/closed/DNS). Mark it
            // `transient`; rotation policy is round-gated and owned by the retry
            // loop (it knows `retry_round`), so `push_skip` stays false here —
            // round 0 retries the SAME affinity/cache-warm endpoint after a
            // backoff rather than rotating to a cold-cache endpoint on every blip.
            return ForwardOutcome::Retry {
                saw_529: false,
                push_skip: false,
                transient: true,
            };
        }
    };

    let status = resp.status();
    ep.requests.fetch_add(1, Ordering::Relaxed);
    // Any HTTP response (even 429/5xx) proves the transport path is alive —
    // clear the circuit-breaker counter.
    state.record_transport_success(endpoint_idx).await;

    // Debug: dump all response headers
    if tracing::enabled!(tracing::Level::DEBUG) {
        debug!(
            req_id,
            status = status.as_u16(),
            account = endpoint_name,
            "<<< upstream response"
        );
        for (k, v) in resp.headers().iter() {
            debug!(req_id, header = %k, value = debug_header_value(k, v), "<<< resp header");
        }
    }

    // Always update rate limit info and persist
    state
        .update_rate_info_for(
            rate_info,
            endpoint_name,
            resp.headers(),
            // The request's speed picks the rate bucket: a fast-mode body's
            // response carries fast-pool headers, not the account's
            // (LAB-2693). Classified in `proxy_handler`, then NARROWED above
            // when the LAB-1261 strip removed `speed` — use that value, not
            // the parameter.
            is_fast_mode,
            passthrough,
        )
        .await;

    // Update burn rate (after rate-limit headers are parsed)
    state.update_burn_rate(&ep.burn_rate, client_id);

    // Classify 429 / 529 / other 5xx into a retry decision (shared helper).
    let mut resp = match classify_retry_status(
        state,
        status,
        rate_info,
        endpoint_name,
        resp,
        /* openai_error_shape */ false,
        // The bytes actually sent upstream (the OAuth variant on OAuth
        // tokens) — that body is what picks the rate bucket.
        Some(req_body),
        passthrough,
    )
    .await
    {
        Ok(resp) => resp,
        Err(outcome) => return outcome,
    };

    // Clear hard limit and burst counter only on a genuine 2xx success.
    // A 4xx (e.g. invalid_request_error, auth failure) is not evidence
    // that the rate-limit window has drained — don't clobber state on
    // client errors.
    let recovered = if status.is_success() {
        let mut info = rate_info.write().await;
        let was = info.hard_limited_until.is_some();
        info.hard_limited_until = None;
        info.consecutive_burst_429s = 0;
        was
    } else {
        false
    };

    // Per-request persistence removed: it re-serialized the whole endpoint pool
    // and did a blocking write on every successful request (a memory + IO
    // amplifier under load). Persist only on the hard-limit RECOVERY transition
    // here; 429 hard-limit entry still persists immediately, and utilization /
    // request counts persist at probe cadence + shutdown.
    if recovered {
        state.save_state().await;
        state.signal_hard_limit_recovery(endpoint_name).await;
    }

    // Capture the routing/utilization snapshot + inject budget status header.
    // The `proxied` line itself is deferred to `finalize_stream`/
    // `finalize_non_stream`, which merge it with token usage once known
    // (LAB-3214: one INFO line per request, not two).
    let (budget_status, ctx) = {
        let info = rate_info.read().await;
        let (eff_util, constraint, _adj_5h, _adj_7d) =
            effective_utilization(&info, AppState::now_epoch(), model);
        let ctx = ProxiedCtx::Anthropic {
            client_ver: client_ver.to_owned(),
            utilization: format!("{eff_util:.2}"),
            util_5h: info
                .utilization_5h
                .map(|v| format!("{v:.2}"))
                .unwrap_or_else(|| "-".to_string()),
            util_7d: info
                .utilization_7d
                .map(|v| format!("{v:.2}"))
                .unwrap_or_else(|| "-".to_string()),
            constraint,
            overage: info.overage_in_use,
            served_on_overage: overage_in_use(resp.headers()),
            pin: state.pin_status(caller, endpoint_idx),
            total: ep.requests.load(Ordering::Relaxed),
            fp: fp.unwrap_or("-").to_string(),
            hints: ClientHints::from_headers(&parts.headers),
        };
        (compute_pressure_status(eff_util, caller), ctx)
    };

    let latency_ms = request_start.elapsed().as_millis() as u64;

    // Stream response through, extracting token usage
    let resp_status = StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let resp_headers = resp.headers().clone();

    let builder = reflect_upstream_headers(
        Response::builder().status(resp_status),
        &resp_headers,
        state.expose_upstream_ratelimit_headers,
    );

    // Inject budget status header, and the caller's pool view beside it
    let pool = state.pool_headers(caller).await;
    let builder = with_pool_headers(
        builder.header("x-budget-status", budget_status),
        pool.clone(),
    );

    // Detect streaming from content-type
    let is_streaming = resp_headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.contains("text/event-stream"))
        .unwrap_or(false);

    if is_streaming {
        // Streaming: tee the byte stream to accumulate SSE text for usage extraction
        let (tx, body) = relay_channel();
        let state_clone = state.clone();
        // The detached task can't carry the `ep` borrow across the spawn
        // boundary; capture the Copy index and re-borrow from the owned `Arc`.
        let caller_clone = caller.clone();
        let acct_name = endpoint_name.to_owned();
        let model_clone = model.to_owned();
        let client_ip_str = client_ip.to_string();
        let agent_clone = agent_id.to_owned();
        let session_clone = session_id.to_owned();
        let req_id_clone = req_id.to_owned();
        let session_key_clone = session_key.map(str::to_owned);
        let status_code = status.as_u16();
        let fallback_charge = StreamFallbackCharge::from_request_body(req_body);

        tokio::spawn(async move {
            let mut scanner = SseUsageScanner::default();
            let mut client_disconnected = false;
            loop {
                match resp.chunk().await {
                    Ok(Some(chunk)) => {
                        scanner.push(&chunk);
                        if !relay_send(&tx, chunk, &req_id_clone).await {
                            client_disconnected = true;
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        warn!(req_id = req_id_clone, error = %e, "upstream SSE read failed");
                        // The upstream's own terminator (`message_stop`, or
                        // an in-band `event: error`) already went downstream
                        // verbatim: the client saw a complete stream, and an
                        // error frame after it would make the SDK raise on a
                        // request that succeeded. Typical trigger: peer drops
                        // without the chunked terminator right after
                        // `message_stop` (hyper `IncompleteMessage`).
                        if scanner.terminal.reached() {
                            debug!(
                                req_id = req_id_clone,
                                "transport error after terminator — error frame suppressed"
                            );
                            break;
                        }
                        scanner.terminal.errored = true;
                        let frame =
                            anthropic_error_frame(&format!("upstream stream interrupted: {e}"));
                        if !relay_send(&tx, frame, &req_id_clone).await {
                            client_disconnected = true;
                        }
                        break;
                    }
                }
            }
            // Release the upstream before recording usage.
            drop(resp);
            // Record scanned usage. The detached task only holds a cloned
            // Arc<AppState>; re-index it to recover &Endpoint.
            let ep = &state_clone.endpoints[endpoint_idx];
            let upstream_error = scanner.terminal.errored;
            finalize_stream(
                &state_clone,
                ep,
                &req_id_clone,
                &caller_clone,
                &model_clone,
                &acct_name,
                &client_ip_str,
                &agent_clone,
                &session_clone,
                status_code,
                ctx,
                scanner,
                fallback_charge,
                request_start,
                client_disconnected,
                upstream_error,
                false,
                session_key_clone.as_deref(),
                context_window,
            )
            .await;
        });

        let response = builder.body(body).unwrap_or_else(|_| {
            (StatusCode::INTERNAL_SERVER_ERROR, "response build error").into_response()
        });
        ForwardOutcome::Done(Box::new(response))
    } else {
        // Non-streaming: buffer, extract usage, forward.
        //
        // A socket error while reading the body must NOT be swallowed. The
        // previous `unwrap_or_default()` turned a mid-body connection reset into
        // an empty body forwarded under the upstream's 2xx status — the caller
        // (Claude Code) then saw a truncated "success" and reported it as a
        // socket error, while our logs showed no trace of it. Log loudly and
        // return a real 502 so the failure is visible and the SDK gets a
        // well-formed error frame instead of a silent corruption. Mirrors the
        // error-detection structure of the sibling body-read sites
        // (`forward_openai_compat_anthropic`, `try_fallback_upstream`); the
        // exact error-frame format differs per path because each has a different
        // downstream contract.
        let resp_body_bytes = match resp.bytes().await {
            Ok(b) => b,
            Err(e) => {
                error!(
                    req_id,
                    account = endpoint_name,
                    status = status.as_u16(),
                    error = %e,
                    "upstream response body read failed mid-stream"
                );
                // This branch returns before `finalize_non_stream` — log the
                // merged line here too (no usage: the body never arrived), so
                // the routing/utilization snapshot still lands at INFO (AC4).
                log_proxied(
                    req_id,
                    client_id,
                    model,
                    endpoint_name,
                    &client_ip.to_string(),
                    agent_id,
                    session_id,
                    status.as_u16(),
                    &ctx,
                    &TokenUsage::default(),
                    None,
                );
                let body = serde_json::json!({
                    "type": "error",
                    "error": {
                        "type": "api_error",
                        "message": format!("upstream response body read failed: {e}"),
                    }
                })
                .to_string();
                // Forward the upstream's rate-limit headers (behind the same
                // trusted-network flag as the success arms) + budget status so
                // the client's limit tracking stays consistent.
                // Deliberately NOT content-length: the upstream's value describes
                // the truncated body it promised, not our short JSON frame.
                let mut err_builder = with_pool_headers(
                    Response::builder()
                        .status(StatusCode::BAD_GATEWAY)
                        .header("content-type", "application/json")
                        .header("x-budget-status", budget_status),
                    pool,
                );
                if state.expose_upstream_ratelimit_headers {
                    for (k, v) in resp_headers.iter() {
                        if k.as_str().starts_with("anthropic-ratelimit-") {
                            err_builder = err_builder.header(k, v);
                        }
                    }
                }
                return ForwardOutcome::Done(Box::new(
                    err_builder.body(Body::from(body)).unwrap_or_else(|_| {
                        (StatusCode::BAD_GATEWAY, "upstream body read failed").into_response()
                    }),
                ));
            }
        };
        let mut usage = TokenUsage::default();
        let mut response_model: Option<String> = None;
        let mut upstream_err = None;
        if let Ok(parsed) = serde_json::from_slice::<serde_json::Value>(&resp_body_bytes) {
            usage = TokenUsage::from_response_body(&parsed);
            upstream_err = UpstreamError::from_body(status.as_u16(), &parsed);
            response_model = parsed
                .get("model")
                .and_then(|v| v.as_str())
                .map(str::to_owned);
            // Count + trace upstream context-window overflows (LAB-916). The
            // 400 itself is forwarded below byte-for-byte, as before.
            if status.as_u16() == 400
                && let Some(msg) = prompt_too_long_message(&parsed)
            {
                state.note_prompt_too_long(req_id, model, session_key, msg);
            }
            // THIS account rejected the request — model outside its plan
            // (LAB-941) or fast mode not enabled on its org (LAB-2687):
            // negative-cache it and rotate — another account may serve it.
            // Forwarding the 4xx as-is wedges affinity-pinned clients into a
            // permanent retry loop against this account.
            // Out of extra usage: re-send once to another account (LAB-4729).
            // All are account state wearing a 4xx, except on a passthrough
            // endpoint, where they are the caller's own: `classify_rejection`
            // returns None and they are forwarded as-is (LAB-6005). A
            // streaming request lands here too: upstream sends the 400 as a
            // JSON body, not an event stream, so it re-sends before any byte
            // reaches the client.
            let rotate: Option<fn(Box<Response>) -> ForwardOutcome> = match classify_rejection(
                status,
                &parsed,
                ep.protocol,
                model,
                req_body,
                passthrough,
            ) {
                Some(UpstreamRejection::ModelUnsupported) => {
                    state.note_model_unsupported(endpoint_name, endpoint_idx, model);
                    Some(ForwardOutcome::RetryRejectedByAccount)
                }
                Some(UpstreamRejection::FastModeDisabled) if is_fast_mode => {
                    state.note_fast_mode_disabled(endpoint_name, endpoint_idx);
                    Some(ForwardOutcome::RetryRejectedByAccount)
                }
                // A standard request never asked for fast mode, so the 400 is
                // not about this account's org: forward it as-is.
                Some(UpstreamRejection::FastModeDisabled) => None,
                Some(UpstreamRejection::Entitlement) => {
                    state.note_entitlement_400(endpoint_name);
                    Some(ForwardOutcome::RetryEntitlement)
                }
                // The model does not accept `speed` (LAB-4190): every account
                // rejects it, and none needs to. `proxy_handler` re-sends to
                // this endpoint without the field. Nothing is learned or
                // shared, so a forged message can only strip the forger's
                // own field. Only where `speed` is a top-level Messages field
                // and the body sent here carries it; otherwise there is
                // nothing to strip, and the 400 is the caller's.
                Some(UpstreamRejection::SpeedUnsupported)
                    if messages_schema && has_top_level_field(req_body, "speed") =>
                {
                    Some(ForwardOutcome::RetryWithoutSpeed)
                }
                Some(UpstreamRejection::SpeedUnsupported) => None,
                None => None,
            };
            if let Some(retry) = rotate {
                // This branch returns before `finalize_non_stream` — log the
                // merged line here too, so a rotated rejection still gets the
                // routing/utilization snapshot at INFO, same as the old
                // unconditional `proxied` line did (LAB-3214 AC4).
                log_proxied(
                    req_id,
                    client_id,
                    model,
                    endpoint_name,
                    &client_ip.to_string(),
                    agent_id,
                    session_id,
                    status.as_u16(),
                    &ctx,
                    &usage,
                    upstream_err.as_ref(),
                );
                let response = builder
                    .body(Body::from(resp_body_bytes))
                    .unwrap_or_else(|_| {
                        (StatusCode::INTERNAL_SERVER_ERROR, "response build error").into_response()
                    });
                return retry(Box::new(response));
            }
        }
        finalize_non_stream(
            state,
            ep,
            req_id,
            caller,
            model,
            response_model.as_deref(),
            endpoint_name,
            &client_ip.to_string(),
            agent_id,
            session_id,
            status.as_u16(),
            &usage,
            latency_ms,
            false,
            session_key,
            context_window,
            Some(ctx),
            upstream_err.as_ref(),
        )
        .await;
        let response = builder
            .body(Body::from(resp_body_bytes))
            .unwrap_or_else(|_| {
                (StatusCode::INTERNAL_SERVER_ERROR, "response build error").into_response()
            });
        ForwardOutcome::Done(Box::new(response))
    }
}

/// LAB-933 write path. Pass-through unless a cache key was derived for this
/// request (opted-in client, non-streaming /v1/messages — AC1/AC2/AC8) AND
/// the response is 2xx (AC3: 4xx/5xx are never written). The body is already
/// fully buffered for non-streaming requests, so `collect()` is a cheap
/// re-assembly, not a wait. A cache-write failure fails open (AC10): the
/// client response is returned unchanged either way.
pub(crate) async fn maybe_cache_store(
    state: &AppState,
    cache_key: Option<(&str, CacheSurface)>,
    client_id: &str,
    req_id: &str,
    resp: Response,
) -> Response {
    let (Some(rc), Some((key, surface))) = (&state.response_cache, cache_key) else {
        return resp;
    };
    if !resp.status().is_success() {
        return resp;
    }
    // Only JSON bodies are cacheable. The request was non-streaming, so the
    // forward path buffered the body — but that is an invariant of TODAY's
    // upstreams, not a law: an upstream answering a `stream:false` request
    // with `text/event-stream` must pass through untouched (never collected,
    // never cached as a bogus non-streaming entry).
    let content_type = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    if !content_type.starts_with("application/json") {
        debug!(
            req_id,
            content_type, "response cache: non-JSON content-type — not cached"
        );
        return resp;
    }
    let (parts, body) = resp.into_parts();
    let bytes = match http_body_util::BodyExt::collect(body).await {
        Ok(collected) => collected.to_bytes(),
        Err(e) => {
            // The buffered body failed to re-assemble — nothing valid to
            // return OR cache. Surface it; never fabricate a success.
            error!(req_id, error = %e, "response body collect failed during cache store");
            return (
                StatusCode::BAD_GATEWAY,
                "response body collect failed during cache store",
            )
                .into_response();
        }
    };
    if bytes.len() > ResponseCache::MAX_BODY_BYTES {
        // Deliberate policy skip, not a failure: bounds backend value growth
        // and worst-case L1 memory (L1_CAPACITY × MAX_BODY_BYTES per client).
        debug!(
            req_id,
            body_bytes = bytes.len(),
            "response cache: body exceeds size cap — not cached"
        );
        return Response::from_parts(parts, Body::from(bytes));
    }
    rc.store(
        client_id,
        key,
        &CachedResponse {
            status: parts.status.as_u16(),
            content_type,
            body: bytes.to_vec(),
        },
        surface,
    )
    .await;
    Response::from_parts(parts, Body::from(bytes))
}

/// LAB-3877: build the HTTP 400 for a `block` verdict. The body carries finding
/// offsets and labels only — never the matched text — so an error surfaced to a
/// client (or captured in its logs) cannot itself leak the secret it flagged.
/// `openai_shape` selects the OpenAI error envelope for `/v1/chat/completions`
/// clients (same convention as `model_unsupported_response`); the cause is
/// machine-readable as `error.code` there and `error.type` on the Anthropic side.
#[cfg(feature = "guard")]
pub(crate) fn guard_blocked_response(
    findings: &[guard::Finding],
    reason: &str,
    openai_shape: bool,
) -> Response {
    guard_error_response(
        StatusCode::BAD_REQUEST,
        "invalid_request_error",
        "guard_blocked",
        reason,
        findings,
        openai_shape,
    )
}

/// LAB-3878: the detector gave no verdict and the client's detector is
/// `fail_open = false`. 503, not 400: nothing is wrong with the request, and a
/// client that retries after the detector recovers should succeed.
#[cfg(feature = "guard")]
pub(crate) fn guard_unavailable_response(openai_shape: bool) -> Response {
    guard_error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        "api_error",
        guard::detector::GUARD_UNAVAILABLE,
        guard::detector::REASON_GUARD_UNAVAILABLE,
        &[],
        openai_shape,
    )
}

#[cfg(feature = "guard")]
fn guard_error_response(
    status: StatusCode,
    openai_type: &str,
    code: &str,
    reason: &str,
    findings: &[guard::Finding],
    openai_shape: bool,
) -> Response {
    let body = if openai_shape {
        serde_json::json!({
            "error": {
                "message": reason,
                "type": openai_type,
                "param": null,
                "code": code,
                "findings": findings,
            }
        })
    } else {
        serde_json::json!({
            "type": "error",
            "error": {
                "type": code,
                "message": reason,
                "findings": findings,
            }
        })
    };
    (
        status,
        [(hyper::header::CONTENT_TYPE, "application/json")],
        body.to_string(),
    )
        .into_response()
}

/// LAB-3877: stamp an `Annotate` verdict's finding count onto the response as
/// `X-Guard-Findings`. A decimal count is always a valid header value.
#[cfg(feature = "guard")]
pub(crate) fn stamp_guard_findings(mut response: Response, count: Option<usize>) -> Response {
    if let Some(count) = count {
        response
            .headers_mut()
            .insert("x-guard-findings", HeaderValue::from(count as u64));
    }
    response
}

/// The coding a request body would reach the upstream under without the proxy
/// having decoded it, as `(header, coding)`: any `Content-Encoding` but
/// `identity`, or any `Transfer-Encoding` but a single `chunked`, the one layer
/// of framing hyper removes. The proxy reads such a body as raw bytes, while the
/// upstream may read what they decode to. A `chunked` repeated anywhere across
/// the `Transfer-Encoding` values leaves a layer of framing in the body. A value
/// that is not visible ASCII cannot be checked, so it counts as a coding.
pub(crate) fn undecoded_body_coding(headers: &hyper::HeaderMap) -> Option<(&'static str, String)> {
    for (name, allowed) in [
        ("content-encoding", "identity"),
        ("transfer-encoding", "chunked"),
    ] {
        let mut chunked = 0;
        for value in headers.get_all(name) {
            let Ok(value) = value.to_str() else {
                return Some((name, "(not visible ASCII)".to_string()));
            };
            for coding in value.split(',').map(str::trim) {
                if !coding.eq_ignore_ascii_case(allowed) {
                    return Some((name, truncate_label(coding)));
                }
                if name == "transfer-encoding" {
                    chunked += 1;
                    if chunked > 1 {
                        return Some((name, "chunked, chunked".to_string()));
                    }
                }
            }
        }
    }
    None
}

pub(crate) async fn proxy_handler(
    State(state): State<Arc<AppState>>,
    axum::extract::ConnectInfo(client_addr): axum::extract::ConnectInfo<SocketAddr>,
    req: Request<Body>,
) -> Response {
    // AC-8: the ONLY client_addr.ip() read in this handler — everything
    // downstream consumes the resolved client IP.
    let client_ip = state.resolve_client_ip(client_addr.ip(), req.headers());
    let request_start = Instant::now();

    // IP allowlist check
    if !state.is_ip_allowed(&client_ip) {
        warn!(client = %client_ip, "rejected: IP not in allowlist");
        return proxy_error_response(StatusCode::FORBIDDEN, "permission_error", "forbidden");
    }

    // Proxy auth: x-api-key against the [[clients]] table, else legacy proxy_key.
    let auth = match state.authenticate_throttled(
        &client_ip,
        client_addr,
        req.headers(),
        false,
        "proxy",
    ) {
        Ok(auth) => auth,
        Err(resp) => return *resp,
    };

    let (parts, body) = req.into_parts();

    let req_id = format!(
        "{:04x}:{}",
        state.instance_id,
        state.next_req_id.fetch_add(1, Ordering::Relaxed)
    );

    // Extract client identification headers. From here on every per-client
    // decision reads `caller`'s policy snapshot, the one authentication read.
    let rctx = RequestContext::from_request(&state, &client_ip, &parts.headers, auth);
    let RequestContext {
        caller,
        client_ver,
        agent_id,
        session_id,
    } = rctx;
    let client_id = caller.name().to_owned();
    // affinity_key is built AFTER the body is parsed, so the content fingerprint
    // (fp) can be folded in as the finest routing discriminator.

    // LAB-4395 / GH #199: a read-only principal is refused here, on identity
    // alone, before it can reserve any of the shared body budget or have a
    // byte of its body read. `pre_request_gate` repeats the check.
    if let Some(resp) = deny_admin_reader(&req_id, &caller) {
        return *resp;
    }

    // Debug: dump all inbound request headers
    if tracing::enabled!(tracing::Level::DEBUG) {
        debug!(req_id, client_id = ?client_id, ver = ?client_ver, ">>> inbound request");
        for (k, v) in parts.headers.iter() {
            debug!(req_id, header = %k, value = debug_header_value(k, v), ">>> req header");
        }
    }

    // Admission control (P1-01): reserve the request-body memory budget BEFORE
    // buffering, so a burst of concurrent large requests load-sheds (503) instead
    // of OOM-killing the pod. Held until the handler returns, by which point the
    // body has been forwarded upstream and freed.
    let _body_reservation = match reserve_request_body(&state, &parts, &req_id, client_ip) {
        Ok(g) => g,
        Err(resp) => return *resp,
    };

    let body_bytes = match read_body_bounded(&state, body, &req_id).await {
        Ok(b) => b,
        Err(resp) => return *resp,
    };

    // LAB-3877: the guard's scan input is extracted from the parsed body here,
    // pre-injection, so it sees exactly what the client sent (auto-cache
    // injection adds cache_control only, but extracting before it keeps the
    // guard trivially body-neutral). The scan itself runs later, after
    // `pre_request_gate`.
    //
    // LAB-4358: this holds the scanner's own three-way verdict on the body.
    // `NothingToScan` is the right default for the bodiless request
    // (`GET /v1/models`) — nothing was sent, so nothing failed to scan — and is
    // replaced below by whichever of the three the body turns out to be. No
    // `messages`-shape predicate is re-derived here: `ScanInput::from_body` owns
    // that discrimination for both surfaces, so the two cannot drift.
    #[cfg(feature = "guard")]
    let mut guard_outcome = guard::ScanOutcome::NothingToScan;

    // Refused before the parse: a coded body can pass the `--` test below, or
    // even parse as JSON, as raw bytes.
    if !body_bytes.is_empty()
        && let Some((header, coding)) = undecoded_body_coding(&parts.headers)
    {
        warn!(
            req_id,
            client = %client_ip,
            client_id = ?client_id,
            path = %GoQuoted(parts.uri.path()),
            header,
            coding = ?coding,
            "rejected: request body has a coding the proxy does not decode"
        );
        return proxy_error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            &format!("request body {header} '{coding}' is not supported"),
        );
    }

    // Parse body once for model extraction, optional cache injection, and
    // the fast-mode flag that picks the rate bucket and routing pool downstream.
    let parse = serde_json::from_slice::<serde_json::Value>(&body_bytes);

    // A body this parse refuses would route on no model, yet other JSON
    // decoders read a model out of some such bodies (`unparseable_json_bodies`
    // in the tests holds them), so the upstream could act on a model the proxy
    // never routed or gated on. Refuse it before routing (LAB-6781). A
    // multipart upload (`/v1/files`) passes: it opens with its `--` boundary
    // line, and no JSON text starts with `--`. With codings refused above,
    // these bytes are the ones the upstream reads. Keyed on the bytes alone:
    // the client controls the path and the `Content-Type`.
    if let Err(e) = &parse
        && !body_bytes.is_empty()
        && !body_bytes.starts_with(b"--")
    {
        warn!(
            req_id,
            client = %client_ip,
            client_id = ?client_id,
            path = %GoQuoted(parts.uri.path()),
            error = %e,
            "rejected: request body could not be parsed as JSON"
        );
        return proxy_error_response(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "request body could not be parsed as JSON",
        );
    }

    // `mut`: a speed rejection strips `speed` from both bodies for every
    // later attempt, and the request is standard from then on (LAB-4190).
    let (mut body_bytes, mut oauth_body_bytes, model, fp, cache_key, mut is_fast_mode) =
        if let Ok(mut parsed) = parse {
            // Valid JSON but not an object (`[1]`, `"x"`, `7`, `true`,
            // `null`) can only 400 upstream. Reject it here so it costs no
            // account headroom, no budget sample and no credentialed
            // round-trip; the envelope matches what upstream would say
            // (LAB-4314). Logged like the sibling rejections above so the
            // client is attributable by req_id.
            if !parsed.is_object() {
                warn!(
                    req_id,
                    client = %client_ip,
                    client_id = ?client_id,
                    "rejected: request body is not a JSON object"
                );
                return proxy_error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "request body must be a JSON object",
                );
            }
            // `parsed` keeps the last of two duplicate keys and matches keys
            // exactly, but the bytes usually go upstream as sent. Checked
            // before any field is read, so no policy or routing decision
            // rests on a top-level field the upstream might read differently.
            if !top_level_keys_unambiguous(&body_bytes) {
                warn!(
                    req_id,
                    client = %client_ip,
                    client_id = ?client_id,
                    "rejected: request body has an ambiguous top-level key"
                );
                return proxy_error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "request body has an ambiguous top-level key",
                );
            }
            let model = parsed
                .get("model")
                .and_then(|m| m.as_str())
                .unwrap_or("")
                .to_string();
            let mut mutated = false;

            // Privacy-safe fingerprint instrumentation (digests only, no body
            // content), logged for EVERY request and joined to `usage`/`proxied`
            // by req_id. fp/fps = the flat affinity discriminator; bps = the
            // per-breakpoint cacheable-prefix hierarchy used to size the
            // avoidable-cache_write prize. fp/fps hash text only
            // (cache_control-invariant), so they are computed pre-injection and
            // double as the affinity discriminator; bps is computed POST-injection
            // (below) to reflect the breakpoints actually forwarded upstream.
            let (fp, fps) = content_fingerprints(&parsed);

            // LAB-3877: extract the newest user text + tool_result blocks for
            // the guard (never `system`). Read-only borrow of `parsed`.
            #[cfg(feature = "guard")]
            {
                guard_outcome = guard::ScanInput::from_body(&parsed);
            }

            // LAB-933/LAB-929: derive the response-cache key on the
            // PRE-injection body — the request exactly as the client sent
            // it — so the deterministic auto-cache/OAuth mutations below
            // never affect cache identity. Gated here on opt-in (AC2), the
            // /v1/messages or /v1/messages/count_tokens path, and
            // non-streaming (AC8; same predicate as `request_wants_stream`,
            // evaluated on the parsed body). `surface` travels with the key
            // so both endpoints share one allow-list and one key scheme
            // (LAB-929 AC2/AC3) while staying unable to cross-serve.
            let cache_key = match &state.response_cache {
                // The per-client map doubles as the opt-in allow-list (AC2).
                Some(rc)
                    if rc.clients.contains_key(&client_id)
                        && parts.method == hyper::Method::POST
                        && !body_wants_stream(&parsed) =>
                {
                    let surface = match parts.uri.path() {
                        "/v1/messages" => Some(CacheSurface::Messages),
                        "/v1/messages/count_tokens" => Some(CacheSurface::CountTokens),
                        _ => None,
                    };
                    surface.map(|surface| {
                        (
                            response_cache_key(
                                &model,
                                &parsed,
                                &parts.headers,
                                parts.uri.query(),
                                &client_id,
                                &fp,
                                &fps,
                                surface.label(),
                            ),
                            surface,
                        )
                    })
                }
                _ => None,
            };

            // Debug: dump cache_control structures found in request body
            if tracing::enabled!(tracing::Level::DEBUG) {
                debug_dump_cache_control(&parsed, &req_id);
            }

            if state.auto_cache {
                let inj = inject_cache_breakpoints(&mut parsed);
                if inj.skipped {
                    debug!("auto-cache: skipped, existing cache_control found");
                } else if inj.tools || inj.system || inj.messages {
                    mutated = true;
                    debug!(
                        tools = inj.tools,
                        system = inj.system,
                        messages = inj.messages,
                        "auto-cache: injected breakpoints"
                    );
                }
            }

            // Cache-prefix breakpoints (pos:digest at each cache_control), in
            // cache order, for prize-sizing. Computed AFTER auto-injection so it
            // reflects the breakpoints actually forwarded upstream (covers the
            // headerless fleet that relies on the proxy's injected breakpoints).
            // model is included because caches are per-model. Join to `proxied`
            // (account + token usage) by req_id offline.
            //
            // DEBUG only (LAB-3214): per-request detail, not the default INFO
            // line. `bps` is unbounded length, so skip building it entirely
            // when debug isn't enabled — it's otherwise unused (fp/fps still
            // feed routing above regardless of log level).
            if tracing::enabled!(tracing::Level::DEBUG) {
                let bps = prefix_breakpoint_hashes(&parsed)
                    .into_iter()
                    .map(|(pos, h)| format!("{pos}:{h}"))
                    .collect::<Vec<_>>()
                    .join("|");
                debug!(
                    req_id,
                    client_id = ?client_id,
                    session = ?session_id,
                    agent = ?agent_id,
                    model = %GoQuoted(&model),
                    fp = %fp,
                    fps = %fps,
                    bps = %bps,
                    "fingerprint"
                );
            }

            // Re-serialize. The `preserve_order` feature on serde_json is critical:
            // without it, serde uses BTreeMap which reorders JSON keys alphabetically,
            // producing different bytes from what the client sent. Anthropic's prompt
            // caching matches on raw byte prefixes, so reordering silently breaks
            // cache hits (0 reads, full writes every turn).
            let bytes = if mutated {
                serde_json::to_vec(&parsed).unwrap_or_else(|_| body_bytes.to_vec())
            } else {
                body_bytes.to_vec()
            };

            // Pre-compute OAuth variant with Claude Code system prompt inserted.
            // OAuth tokens (sk-ant-oat*) require this to access sonnet/opus models.
            // Skip injection when the client already includes the prompt — the
            // normal `bytes` payload (which preserves auto-cache mutations) is
            // already correct for OAuth accounts too.
            let oauth_bytes = if has_oauth_system_prompt(&parsed) {
                bytes.clone()
            } else {
                let mut oauth_parsed = parsed.clone();
                inject_oauth_system_prompt(&mut oauth_parsed);
                serde_json::to_vec(&oauth_parsed).unwrap_or_else(|_| bytes.clone())
            };

            // Classified once here rather than re-parsed from the outbound
            // bytes per upstream response: neither injector above touches
            // `speed`, so one flag is true of both byte variants (LAB-2693).
            // The same flag keeps fast requests off accounts whose org lacks
            // the entitlement (LAB-2687).
            //
            // NOT the last word on it. `forward_anthropic` may strip `speed`
            // after the beta filter (LAB-1261) and re-derives the flag there;
            // any new consumer downstream of that filter must read the
            // narrowed value, or it bills a standard request to the fast pool.
            // Routing and the exhaustion gate read `fast`, below.
            let is_fast_mode = body_wants_fast_mode(&parsed);

            (
                bytes::Bytes::from(bytes),
                bytes::Bytes::from(oauth_bytes),
                model,
                Some(fp),
                cache_key,
                is_fast_mode,
            )
        } else {
            // Bodiless, or a body that starts with `--`, such as a multipart
            // upload; the rejection above refused every other unparsed body.
            // The scanner cannot read it, and a parse differential against the
            // upstream could smuggle content past the scan. A bodiless request
            // keeps the `NothingToScan` default.
            #[cfg(feature = "guard")]
            if !body_bytes.is_empty() {
                guard_outcome = guard::ScanOutcome::Unscannable(guard::REASON_BODY_UNPARSEABLE);
            }
            let clone = body_bytes.clone();
            (body_bytes, clone, String::new(), None, None, false)
        };

    // What routing and the exhaustion gate read, per endpoint. When the
    // allow-list drops the request's `fast-mode-*` beta, an OAuth endpoint
    // strips `speed` and serves the request at standard speed, so its
    // fast-mode mark must not keep the request off it. An API-key or
    // passthrough endpoint still sends `speed`, so its mark still counts.
    // `forward_anthropic` itself still gets `is_fast_mode` and narrows it on
    // the strip it actually performs.
    let mut fast = FastRequest {
        requested: is_fast_mode,
        stripped_on_oauth: is_fast_mode
            && beta_filter_strips_speed(
                parts.uri.path(),
                &parts.headers,
                &state.allowed_client_betas,
            ),
    };

    // Build the affinity key now that fp is known. fp is the finest routing
    // discriminator: it splits fan-out agents that share one coarse session-id
    // (an 80-agent workflow tagged with the parent session) so they distribute,
    // while a stable-prefix conversation keeps a stable fp and stays sticky.
    let affinity_key = affinity_routing_key(
        &client_ip,
        &client_id,
        &agent_id,
        &session_id,
        fp.as_deref(),
    );
    let affinity = affinity_key.as_deref();

    // Pre-request gate: operator bypass, budget, utilization limit, emergency brake.
    // Note: budget + emergency don't need `model` and could run before body parsing,
    // but those rejections are rare and the JSON parse cost is negligible — not worth
    // splitting the gate for a few microseconds on an almost-never code path.
    if let Err(resp) = state.pre_request_gate(&req_id, &caller, &model).await {
        return *resp;
    }

    // LAB-3877: Tier 0 content guard — runs after the gate, before endpoint
    // selection (see `AppState::guard_hook`), on the outcome computed above.
    //
    // Deliberately path-agnostic: the path is forwarded verbatim, so scoping by
    // route would let `/v1/messages/` or a percent-encoded spelling skip the
    // fail-closed rule. That stays safe on every path because `from_body`
    // returns `NothingToScan` for a body with no `messages` key at all, which is
    // what `/v1/complete` and `/v1/models` send through this fallback.
    #[cfg(feature = "guard")]
    let guard_annotate: Option<usize> = match state
        .guard_hook(&req_id, &caller, &guard_outcome, false)
        .await
    {
        Ok(annotate) => annotate,
        Err(resp) => return *resp,
    };

    // The remaining dispatch is wrapped so an `Annotate` verdict can stamp the
    // `X-Guard-Findings` header onto whatever response it yields (cache hit,
    // proxied success, or exhaustion) from one place. The wrapper is an
    // immediately-awaited async block, so it is behaviourally transparent (and
    // a no-op when the guard feature is off) — but note every `return` inside
    // now yields the block's `Response`, not the handler's: a new early-return
    // added below still exits the handler (via `response`) and simply carries
    // the annotate header too, which is the intended behaviour.
    let response: Response = async {
    // LAB-933: serve an opted-in replay from the encrypted response cache.
    // Placed AFTER the gate so budget/emergency policy still applies to
    // opted-in clients; a hit then never touches an upstream — no rate-limit
    // headroom burned, no budget decrement, no usage recorded (AC9). Only
    // the hit counter and a digest-only log line observe it (AC5).
    if let Some((key, surface)) = cache_key.as_ref().map(|(k, s)| (k.as_str(), *s))
        && let Some(rc) = &state.response_cache
            && let Some(entry) = rc.lookup(&client_id, key, surface).await {
                info!(
                    req_id,
                    client_id = ?client_id,
                    key_digest = key_digest_prefix(key),
                    "response cache hit"
                );
                return cached_hit_response(entry);
            }

    let n = state.endpoints.len();
    let mut last_saw_529 = false;
    let mut last_saw_transient = false;
    // Upstream error from the most recent account-level rejection —
    // returned verbatim if the pool exhausts on nothing but rejections.
    let mut rejected_resp: Option<Response> = None;
    // First entitlement 400 (LAB-4729): its presence spends the one re-send;
    // returned if nothing else can serve the request.
    let mut entitlement_resp: Option<(EndpointIdx, Option<Response>)> = None;
    // OpenAI-shape body, built lazily on the first OpenAI-endpoint attempt
    // and reused across rotations/retries (LAB-716). Lazy so requests served
    // entirely by Anthropic endpoints — the common case — never pay for the
    // translation.
    let mut openai_fallback_body: Option<FallbackBody> = None;
    for retry_round in 0..=MAX_529_RETRIES {
        if retry_round > 0 {
            let delay = round_backoff_delay(retry_round, last_saw_529);
            warn!(
                retry_round = retry_round,
                delay_ms = delay.as_millis() as u64,
                saw_529 = last_saw_529,
                "backoff: retrying all endpoints after transient/overload round"
            );
            tokio::time::sleep(delay).await;
        }
        // Seeded with an entitlement-refusing endpoint (LAB-4729): after a
        // 529/transient round it must not be re-picked and spend the re-send.
        let mut skip: Vec<EndpointIdx> = entitlement_resp.iter().map(|(i, _)| *i).collect();
        let mut saw_529 = false;
        let mut saw_transient = false;
        for attempt in 0..n {
            // Pick the next endpoint and dispatch by protocol:
            // `forward_anthropic` (Anthropic) or `try_fallback_upstream`
            // (OpenAI). Both return a `ForwardOutcome` so the shared
            // round-gated policy in `apply_round_outcome` covers both.
            let (outcome, picked_idx): (ForwardOutcome, EndpointIdx) = match state
                .pick_endpoint_for_client(
                    affinity,
                    &model,
                    &skip,
                    &caller,
                    fast,
                    retry_round == 0 && attempt == 0,
                )
                .await
            {
                Some(i) => {
                    let ep = &state.endpoints[i];
                    match ep.protocol {
                        Protocol::Anthropic => loop {
                            let out = forward_anthropic(
                                &state,
                                &parts,
                                &body_bytes,
                                &oauth_body_bytes,
                                is_fast_mode,
                                ep,
                                i,
                                &req_id,
                                &caller,
                                &client_ver,
                                &client_ip,
                                &agent_id,
                                &session_id,
                                &model,
                                fp.as_deref(),
                                affinity,
                                request_start,
                            )
                            .await;
                            let ForwardOutcome::RetryWithoutSpeed(resp) = out else {
                                break (out, i);
                            };
                            // The model does not accept `speed` (LAB-4190):
                            // drop it and re-send to this endpoint now. Both
                            // bodies carry `speed` or neither does, and once
                            // it is gone neither can be stripped again, so
                            // this runs at most once per request. Every later
                            // attempt, after a 429 or 5xx on the re-send, goes
                            // out stripped too, and the request is standard
                            // from here on: for the rate bucket, the fast-mode
                            // 429 exemption and fast-mode routing exclusion.
                            let (Some(body), Some(oauth_body)) = (
                                strip_top_level_fields(&body_bytes, &["speed"]),
                                strip_top_level_fields(&oauth_body_bytes, &["speed"]),
                            ) else {
                                break (ForwardOutcome::Done(resp), i);
                            };
                            state.note_speed_unsupported(&req_id, &model);
                            body_bytes = body;
                            oauth_body_bytes = oauth_body;
                            is_fast_mode = false;
                            fast = FastRequest::STANDARD;
                        },
                        Protocol::OpenAI => {
                            let out = match openai_fallback_body
                                .get_or_insert_with(|| build_openai_fallback_body(&body_bytes))
                            {
                                FallbackBody::Ready { body, is_streaming } => {
                                    try_fallback_upstream(
                                        &state,
                                        body,
                                        &req_id,
                                        &caller,
                                        &client_ip,
                                        &agent_id,
                                        &session_id,
                                        &model,
                                        i,
                                        request_start,
                                        true,
                                        *is_streaming,
                                    )
                                    .await
                                }
                                FallbackBody::Unparseable => {
                                    warn!(
                                            req_id,
                                            upstream = ep.name,
                                            "fallback: request JSON unparseable, skipping OpenAI endpoint"
                                        );
                                    ROTATE
                                }
                                FallbackBody::Untranslatable(msg) => {
                                    warn!(
                                        req_id,
                                        upstream = ep.name,
                                        error = %GoQuoted(msg),
                                        "fallback: request not representable in OpenAI format"
                                    );
                                    // Terminal, not a retry: the request itself
                                    // is the problem, so rotating would fail the
                                    // same way on every endpoint.
                                    ForwardOutcome::Done(Box::new(proxy_error_response(
                                        StatusCode::BAD_REQUEST,
                                        "invalid_request_error",
                                        msg,
                                    )))
                                }
                            };
                            (out, i)
                        }
                    }
                }
                // Candidates exhausted mid-round (all skipped / hard-limited /
                // model-filtered). Break to the round-end logic rather than
                // returning here, so a transient-only round still reaches the
                // transient-aware exhaustion status instead of short-circuiting
                // to a premature 429.
                None => break,
            };

            match apply_round_outcome(
                retry_round,
                outcome,
                picked_idx,
                &mut skip,
                &mut saw_529,
                &mut saw_transient,
                &mut rejected_resp,
                &mut entitlement_resp,
            ) {
                // LAB-933: the single success seam — every proxied response
                // (Anthropic or translated OpenAI) exits proxy_handler here,
                // so the cache write lives in exactly one place.
                RetryStep::Return(resp) => {
                    return maybe_cache_store(
                        &state,
                        cache_key.as_ref().map(|(k, s)| (k.as_str(), *s)),
                        &client_id,
                        &req_id,
                        resp,
                    )
                    .await
                }
                RetryStep::NextAttempt => continue,
                RetryStep::EndRound => break,
            }
        }
        last_saw_529 = saw_529;
        last_saw_transient = saw_transient;
        if !round_should_continue(retry_round, saw_529, saw_transient) {
            break;
        }
    }

    // An entitlement 400 whose one re-send found nothing else to try goes to
    // the caller as-is: the caller sees why, not a synthetic 429.
    // Present only if no later attempt answered — see `apply_round_outcome`.
    // Deliberately OUTSIDE the `pool_cannot_serve` gate below, because its
    // rule is about attempts, not negative caches: the refusal is returned
    // whenever no other account was attempted after it, so a pool whose other
    // accounts are hard-limited or cooling still gets it.
    let (extra_usage_refuser, entitlement_resp) = entitlement_resp.unzip();
    if !last_saw_529 && !last_saw_transient
        && let Some(resp) = entitlement_resp.flatten() {
            return resp;
        }
    // A pool exhausted by account-level rejections alone (no 529/transient
    // in the final round, and the negative caches agree EVERY eligible
    // account rejects) returns the upstream's own error — truthful when no
    // account can serve the request, where a 429 would invite retries of a
    // permanently-failing request (LAB-941, LAB-2687). Anything short of that
    // — one rejection plus rate limits on the rest — is a rate-limited pool
    // and keeps the retryable status.
    //
    // Deliberate LAB-941 behaviour change (LAB-2687): before it,
    // a stashed model-unsupported rejection returned unconditionally here
    // whenever the final round saw no 529/transient, regardless of whether
    // the rest of the pool was ever attempted. That is no longer true — a
    // single rejection alongside accounts that are merely rate-limited
    // (never negative-cached because never tried) now stays retryable
    // (429) instead of surfacing the stashed 4xx, exactly as it already did
    // for fast-mode-disabled (`fast_mode_rejection_plus_rate_limited_pool_stays_retryable`).
    // On a large headroom-routed pool "some account is cooling" is the
    // common state, so this generalisation is intentional, not a
    // regression: it's covered for the model-unsupported case by
    // `model_unsupported_rejection_plus_rate_limited_pool_stays_retryable`.
    if !last_saw_529
        && !last_saw_transient
        && state.pool_cannot_serve(&model, fast, extra_usage_refuser, caller.allowed_endpoints())
    {
        if let Some(resp) = rejected_resp {
            return resp;
        }
        // Warm-cache path: the pool emptied BEFORE any forward ran, so
        // nothing was stashed — synthesize the error the first request got.
        // Never once an account refused this request for extra usage: that
        // refusal names neither the model nor fast mode, so a synthesized
        // model or fast-mode error would claim a cause no account gave this
        // request. The pool only looks unservable because a concurrent
        // request marked the rest after a later attempt cleared the stash,
        // and the retryable exhaustion reply below is the truth.
        if extra_usage_refuser.is_none() {
            // Name the cause whose removal would unblock the request: if the
            // pool serves the model at standard speed, only fast-mode marks
            // stand in the way; otherwise the model itself is unservable.
            let allowed = caller.allowed_endpoints();
            if fast.requested
                && !state.pool_cannot_serve(&model, FastRequest::STANDARD, None, allowed)
            {
                warn!(
                    model = %GoQuoted(&model),
                    allow_listed = allowed.is_some(),
                    "fast mode not enabled on any eligible endpoint"
                );
                return proxy_error_response(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    FAST_MODE_NOT_ENABLED_MSG,
                );
            }
            warn!(
                model = %GoQuoted(&model),
                allow_listed = allowed.is_some(),
                "model unsupported on all eligible endpoints"
            );
            return model_unsupported_response(&model, false);
        }
    }
    let mut resp = exhaustion_response(
        &state,
        last_saw_transient,
        last_saw_529,
        &client_id,
        &model,
        fast,
        caller.allowed_endpoints(),
    );
    resp.headers_mut().extend(state.pool_headers(&caller).await);
    resp
    }
    .await;

    #[cfg(feature = "guard")]
    let response = stamp_guard_findings(response, guard_annotate);

    response
}

#[cfg(test)]
mod tests;
