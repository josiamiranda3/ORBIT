# ORBIT — Security

## Threat model

In scope:

| Threat | Control |
| --- | --- |
| Credential theft / replay | Short-lived JWTs, refresh rotation with reuse detection, HMAC service auth with nonce + skew |
| Privilege escalation | Explicit permission strings, RBAC per endpoint, no client-supplied roles |
| Credential leakage in logs | Field redaction + pattern redaction |
| API abuse | Tiered token-bucket rate limiting |
| Injection | Parameterised SQL everywhere, Zod/Pydantic validation at the boundary |
| Forged identity headers | Identity is *derived* from a verified credential; `X-User-Id` is never read |
| Cross-service data access | One database per service, no shared credentials per service |
| Replay of a request body | Idempotency keys; service-auth covers the raw body in the signature |
| Secret exposure in the repo | `.env` git-ignored, `.env.example` placeholders only |

Out of scope (documented, not silently ignored): mTLS, per-tenant row-level
security, hardware-backed key storage, WAF, DDoS mitigation at the edge.

## Authentication

### User access tokens (JWT, HS256)

| Property | Value |
| --- | --- |
| Algorithm | HS256 (symmetric, single issuer) |
| TTL | 15 min (`ACCESS_TOKEN_TTL_SECONDS`) |
| Claims | `sub`, `role`, `typ`, `scopes`, `jti`, `ver`, `iss`, `aud`, `exp` |
| Validation | Signature, issuer, audience, expiry, role validity |

`ver` is the user's `token_version`. It is compared against the database on every
request, so bumping the version invalidates every token the user holds — the
mechanism for "log out everywhere" and for reacting to a compromise.

RS256 would remove the shared-secret problem for multi-issuer deployments; it is
documented as a limitation rather than implemented, because a single issuer with
a single secret is the actual deployment shape here.

### Refresh tokens

Opaque, 48 random bytes, stored only as `sha256`. Rotation is mandatory:

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    C->>G: POST /auth/refresh (token A)
    G->>G: verify A, mark used
    G->>G: issue B, record replaced_by=A
    G-->>C: access token + B
    Note over C,G: replaying A now
    C->>G: POST /auth/refresh (token A again)
    G->>G: A is revoked -> compromise signal
    G->>G: revoke the whole family
    G-->>C: 401 REFRESH_TOKEN_REUSED
```

Detecting a reused token revokes **all** of that user's sessions. That is
deliberate: either the token was stolen or the client is broken, and both warrant
forcing a fresh login.

### API keys

Format `orbit_<8-char prefix>_<43-char secret>`.

* Only `sha256(secret)` is stored; the plaintext is returned exactly once
  (`warning: "Store this key now; it will not be shown again."`).
* Lookup is by prefix index, then constant-time comparison of the hash.
* Keys have an optional expiry, a role, scopes and their own rate limits.
* Revocation sets `revoked_at`; a revoked key is rejected even if the hash
  matches.

A fast hash (SHA-256) is correct here because the secret is high-entropy random
data, unlike a password.

### Service-to-service authentication

```
canonical = METHOD \n PATH \n TIMESTAMP \n NONCE \n sha256(raw body)
signature = base64url(HMAC-SHA256(SERVICE_AUTH_SECRET, canonical))
header    = X-Service-Auth: <serviceId>:<timestamp>:<nonce>:<signature>
```

* The body is hashed over the **bytes received**, not a re-serialisation. Using
  the parsed body would break whenever key order or whitespace differs — a bug
  that surfaced during development and is now pinned by a test.
* Timestamp skew is bounded (`SERVICE_AUTH_MAX_SKEW_SECONDS`, default 60).
* Nonces are remembered for the skew window; a replay is rejected.
* A request that *presents* the header must verify. An invalid signature is a
  `401`, never a silent downgrade to anonymous.

**Limitation:** the nonce cache is per process. A horizontally scaled service
needs a shared nonce store (Redis) for full replay protection across instances.
This is stated in `docs/IMPLEMENTATION_STATUS.md` rather than implied to work.

### Password storage

`scrypt` with N=2¹⁵, r=8, p=1, 16-byte salt, 64-byte output, encoded as
`scrypt$N$r$p$salt$hash`. Verification is constant-time. `maxmem` is raised
explicitly because Node's 32 MiB default is smaller than the working set —
without it, hashing throws `ERR_CRYPTO_INVALID_SCRYPT_PARAMS`.

## Authorization

| Role | Scope |
| --- | --- |
| `ADMIN` | Everything |
| `OPERATOR` | Routes, registry writes, workflow execution/cancellation, compensation retry, audit read |
| `SERVICE` | Self-registration, discovery, read-only execution/saga views |
| `VIEWER` | Read-only |

Permissions are explicit strings; `hasPermission` also honours per-key `scopes`,
so an API key can be narrowed below its role. Every route declares the permission
it needs, which makes an omission a visible defect rather than an implicit grant.

**Escalation defenses:** the role comes from the credential, never from the
request. A token cannot grant a role its `ver` does not authorize; a scoped API
key cannot exceed its scopes; and no endpoint accepts a caller-supplied role.

## Input validation

* **HTTP:** Zod (Node) / Pydantic v2 (Python) at the boundary. Unknown fields are
  rejected where the contract is strict; string lengths, patterns, enums and
  numeric ranges are all bounded.
* **Workflow definitions:** structural validation, then referential validation,
  then graph validation, then permission check. No code is ever executed — see
  `docs/ORCHESTRATION_ENGINE.md`.
* **SQL:** every query uses parameters. `escapeLike` handles the one place a
  `LIKE` pattern is built from user input.
* **Bodies:** size-limited (`REQUEST_BODY_LIMIT`, default 1 MB).

## Rate limiting

Token bucket with an atomic Lua script, keyed per client, plus a global bucket and
optional per-route buckets. Decisions are shared across gateway instances through
Redis; a local bucket in front absorbs hot keys and provides the degraded mode.
`429` responses carry `Retry-After`.

Client keys: API key id, user id, or IP. IP-based limits are a blunt instrument
behind NAT; the authenticated limit is the meaningful one.

## Logging and redaction

Structured JSON logs carry `request_id`, `correlation_id`, `trace_id`, service,
instance, operation, duration and status — and never credentials.

Redaction is two-layered:

1. **Key-based** — `password`, `token`, `accessToken`, `refreshToken`, `apiKey`,
   `secret`, `authorization`, `x-api-key`, `x-service-auth` and their nested
   forms are replaced with `[REDACTED]`.
2. **Pattern-based** — a free-text value matching
   `authorization: Bearer <x>` is rewritten, including the scheme. A test asserts
   the token body is gone, not merely the key prefix; an earlier version left the
   credential visible after the scheme.

Pino redacts the same paths on the Node side (`req.headers.authorization`,
`res.headers["set-cookie"]`, …).

## Transport and headers

`helmet` sets HSTS, `X-Content-Type-Options`, frame options, a content security
policy and a referrer policy. CORS is allow-list based in production
(`CORS_ORIGINS`), permissive only in development. `x-powered-by` is disabled.
Trusted proxy is enabled so `req.ip` reflects the real client behind a load
balancer.

## Audit trail

Security-relevant actions are appended to `audit_logs`: actor, role, action,
resource, outcome, request/correlation/trace ids, source IP, metadata. Route
creation, workflow execution, cancellation and compensation retries all write
audit entries. The table is append-only by convention (no update path exists in
the code).

## Secrets management

| Secret | Purpose | Rotation |
| --- | --- | --- |
| `JWT_SECRET` | Sign/verify access tokens | Rotate with a short overlap: old tokens expire naturally within 15 min |
| `SERVICE_AUTH_SECRET` | Internal request signing | Rotate during a maintenance window; a single active secret is supported |
| `POSTGRES_PASSWORD` | Database | Managed by the platform; services read it from the environment |
| Bootstrap admin password | Initial login | Must be changed after first login |

Nothing is committed. `.env` is ignored. `docker-compose.yml` reads from the
environment with development defaults that are clearly labelled as such.

## Known gaps

1. Service-auth nonce cache is per process (horizontal scale-out needs Redis).
2. No mTLS between services; internal traffic is trusted by network topology plus
   the HMAC identity.
3. JWT is symmetric; a compromise of `JWT_SECRET` forges any identity.
4. No account lockout / progressive delay on login (rate limiting is the only
   brute-force control).
5. The bootstrap admin exists for demos; production must create users out of band.

These are recorded so a reviewer can weigh them, not so they can be discovered
later.
