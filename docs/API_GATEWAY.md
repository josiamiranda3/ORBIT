# ORBIT — API Gateway

## Responsibilities

The gateway is the single entry point for external traffic. It owns routing,
identity, rate limiting and upstream protection. It does **not** own business
state, and it never makes authorization decisions that a service should make
about its own resources — it enforces *coarse* access (can this caller reach this
route) and forwards a signed identity so the service can enforce the rest.

## Control plane vs data plane

* **Control plane** (`/api/v1/gateway/*`, `/api/v1/auth/*`, `/api/v1/clients/*`):
  route registration, login, token refresh, API key issuance.
* **Data plane** (`/api/v1/<route prefix>`): proxying to registered services.

The data plane is mounted last, so a control-plane path always wins over a
route with an overlapping prefix.

## Routing

A route is a row:

```jsonc
{
  "name": "payments",
  "pathPrefix": "/api/v1/payments",
  "targetService": "payment-service",
  "methods": ["GET", "POST"],
  "stripPrefix": true,
  "rewritePath": "/payments",
  "apiVersion": "v1",
  "loadBalancer": "WEIGHTED_ROUND_ROBIN",
  "timeoutMs": 5000,
  "retryPolicy": { "maxAttempts": 2, "initialDelayMs": 50, "maxDelayMs": 500, "backoffMultiplier": 2, "jitter": true },
  "rateLimit": { "ratePerSecond": 50, "burst": 100 },
  "authRequired": true,
  "requiredPermission": "workflows:execute"
}
```

**Path resolution.** With `pathPrefix=/api/v1/payments`, `stripPrefix=true`,
`rewritePath=/payments`:

| Incoming | Upstream |
| --- | --- |
| `/api/v1/payments` | `/payments` |
| `/api/v1/payments/abc?x=1` | `/payments/abc?x=1` |

With `stripPrefix=false` and no `rewritePath`, the path is forwarded unchanged.
Query strings are always preserved verbatim.

**Matching.** The most specific active prefix wins. A route with
`pathPrefix=/api` does not match `/apiX`. The match is performed on the **full
request path** (`req.baseUrl + req.path`), not the router-relative path — this is
the one detail that silently breaks gateway routing, and there is a regression
test for it (`packages/api-gateway/test/routing.test.ts`).

**Route caching.** The data plane reads routes through a 2-second cache,
invalidated on every write. A change therefore takes effect immediately, not
after the TTL.

## Load balancing

Configured per route:

| Strategy | Behaviour | When to use |
| --- | --- | --- |
| `ROUND_ROBIN` | Even rotation over routable instances | Homogeneous instances |
| `WEIGHTED_ROUND_ROBIN` | Smooth weighted rotation (nginx algorithm) | Mixed capacity; a weight-3 instance is interleaved, not clustered |
| `LEAST_CONNECTIONS` | Fewest in-flight requests observed by this gateway | Long-lived or highly variable requests |

Instances that are not `ACTIVE`, are expired, or are `UNHEALTHY`/`UNKNOWN` are
excluded before the balancing decision. `LEAST_CONNECTIONS` uses per-process
counters, which is accurate for the traffic that process handles and is
documented as such — it is not a cluster-wide metric.

## Authentication

Three credential types, resolved in this order:

1. **`X-Service-Auth`** — HMAC-signed internal request. Canonical string:
   `METHOD\nPATH\nTIMESTAMP\nNONCE\nsha256(raw body)`. Verified against the raw
   received bytes (re-serialising the parsed body would break the signature when
   key order or whitespace differs). Replay-protected by timestamp skew and a
   nonce cache.
2. **`Authorization: Bearer <jwt>`** — user access token (HS256, 15 min). The
   user row is re-read on every request so deactivation and `token_version`
   bumps take effect immediately.
3. **`X-API-Key`** — `orbit_<prefix>_<secret>`. Only `sha256(secret)` is stored;
   lookup is by prefix then constant-time comparison.

**Never trusted:** any identity header supplied by the caller. `X-User-Id`,
`X-Client-Id` and similar are not read.

**Forwarding.** The caller's credentials (`authorization`, `x-api-key`,
`x-service-auth`, `cookie`) are stripped before forwarding. Downstream services
receive `x-request-id`, `x-correlation-id`, `traceparent`, `x-gateway-route`,
`x-gateway-service` and `x-forwarded-for`. When a service must act *as* the
caller, the gateway mints a 60-second token scoped to
`orbit-service:<target>` instead of forwarding the user's credential.

## Authorization (RBAC)

| Role | Can |
| --- | --- |
| `ADMIN` | Everything, including key rotation and recovery triggers |
| `OPERATOR` | Manage routes, register services, execute/cancel workflows, retry compensation, read audit |
| `SERVICE` | Register itself, read discovery, read executions |
| `VIEWER` | Read-only across routes, registry, workflows, sagas, monitoring |

Permissions are explicit strings (`gateway:routes:write`,
`workflows:execute`, …). A new endpoint must name its permission, which makes a
privilege-escalation regression visible in review. `admin:all` is granted only to
`ADMIN`.

## Rate limiting

Token bucket, three layers, all Redis-backed with an atomic Lua script:

| Layer | Key | Purpose |
| --- | --- | --- |
| Global | constant | Protect the platform |
| Per-client | API key id, user id, or IP | Fairness |
| Per-route | route name + client | Cap an expensive route |

Every subject also has an in-process bucket in front of Redis: it absorbs hot
keys and provides the degraded path. When Redis is unavailable the gateway sets
`x-ratelimit-mode: local-fallback` and keeps enforcing per-instance limits
instead of failing open entirely. Response headers:
`x-ratelimit-limit`, `x-ratelimit-remaining`, `x-ratelimit-reset`.

## Idempotency

Mutating requests carrying `Idempotency-Key` get at-most-once effects:

1. The key is claimed in PostgreSQL with a 30-second lock.
2. A replay with the same key and same body receives the stored response
   (`idempotent-replay: true`).
3. A replay with the same key and a **different** body is rejected with
   `409 IDEMPOTENCY_KEY_REUSED`.
4. A concurrent duplicate is rejected with `409 IDEMPOTENCY_IN_PROGRESS` and
   `Retry-After`.
5. If the original request died mid-flight, the expired lock is taken over.

## Retries and circuit breaking

Retries happen **only** at the gateway for proxied calls, and only for:

* idempotent methods (`GET`, `HEAD`, `OPTIONS`, `PUT`, `DELETE`), or
* any method when the caller supplied an `Idempotency-Key`.

Retrying a non-idempotent request without a key is how duplicate payments are
created, so it is disabled. Backoff is exponential with full jitter.

The breaker is per **target service** and shared with the orchestrator, so both
data paths see the same failure state. When open, the gateway answers
`503 CIRCUIT_OPEN` with `Retry-After` without opening a socket.

## Request lifecycle headers

| Header | Direction | Meaning |
| --- | --- | --- |
| `x-request-id` | in/out | Per-request id (generated if absent; unsafe values replaced) |
| `x-correlation-id` | in/out | Business correlation id (defaults to the request id) |
| `traceparent` | in/out | W3C trace context |
| `x-orbit-route` | out | Matched route name |
| `x-orbit-api-version` | out | Matched API version |
| `x-orbit-upstream` | out | `service/instanceId` that answered |
| `x-orbit-attempts` | out | Attempts used |
| `x-orbit-duration-ms` | out | Gateway-measured duration |

## Errors

| Status | Code | Cause |
| --- | --- | --- |
| 400 | `VALIDATION_ERROR` | Body/query failed validation |
| 401 | `AUTH_REQUIRED`, `TOKEN_EXPIRED`, `TOKEN_REVOKED`, `API_KEY_INVALID`, `SERVICE_AUTH_*` | Credential problem |
| 403 | `FORBIDDEN` | Role lacks the route permission |
| 404 | `ROUTE_NOT_FOUND`, `ROUTE_ID_NOT_FOUND` | No matching route |
| 409 | `ROUTE_ALREADY_EXISTS`, `IDEMPOTENCY_*` | Conflict |
| 422 | `IDEMPOTENCY_KEY_REUSED` | Same key, different body |
| 429 | `RATE_LIMITED` | Bucket exhausted |
| 502 | `UPSTREAM_UNAVAILABLE` | No instance, or upstream failed after retries |
| 503 | `CIRCUIT_OPEN` | Breaker open |
| 504 | `UPSTREAM_TIMEOUT` | Route timeout exceeded |

## Operation

* **Stateless.** Any number of gateway instances can run behind a load balancer;
  all mutable state is in PostgreSQL or Redis.
* **Graceful shutdown.** Stops accepting connections, drains in-flight requests,
  then closes Redis and PostgreSQL, bounded by `SHUTDOWN_GRACE_MS`.
* **Metrics.** `/metrics` exposes `gateway_requests_total`,
  `gateway_request_duration_seconds`, `circuit_breaker_state`,
  `orbit_http_requests_total`, connection pool gauges and Node process metrics.
  No request id, route id or client id is ever a label.

## Testing

* `test/routing.test.ts` — path rewriting, matching specificity, validation.
* `test/proxy.test.ts` — forwarding, header stripping, context propagation,
  retry rules, timeouts, circuit breaker interaction, in-flight accounting.
* `test/gateway.test.ts` — all three credential types, RBAC, idempotency,
  control-plane endpoints.
* `test/data-plane.test.ts` — mounted-path matching, pass-through, error mapping.
