"""JWT validation and HMAC service-to-service authentication (Python side).

The canonical string and header layout mirror `packages/core/src/auth/service-auth.ts`
so that Node and Python services can authenticate each other symmetrically:

    canonical = f"{method}\\n{path}\\n{timestamp}\\n{nonce}\\n{sha256(body)}"
    header    = f"{service_id}:{timestamp}:{nonce}:{signature}"
"""

from __future__ import annotations

import hashlib
import hmac
import time
import uuid
from dataclasses import dataclass
from typing import Any

import jwt
from jwt import ExpiredSignatureError, InvalidTokenError

from orbit_shared.errors import AuthenticationError

SERVICE_AUTH_HEADER = "x-service-auth"


@dataclass(frozen=True)
class TokenClaims:
    subject: str
    role: str
    token_type: str
    scopes: tuple[str, ...]
    token_version: int
    client_id: str | None = None


class TokenValidator:
    """Validates RS256/HS256 access tokens issued by the API gateway."""

    def __init__(self, secret: str, issuer: str, audience: str, algorithm: str = "HS256") -> None:
        if len(secret) < 16:
            raise ValueError("JWT secret must be at least 16 characters")
        self._secret = secret
        self._issuer = issuer
        self._audience = audience
        self._algorithm = algorithm

    def validate(self, token: str) -> TokenClaims:
        try:
            payload: dict[str, Any] = jwt.decode(
                token,
                self._secret,
                algorithms=[self._algorithm],
                issuer=self._issuer,
                audience=self._audience,
                options={"require": ["exp", "iat", "sub", "iss", "aud"]},
            )
        except ExpiredSignatureError as exc:
            raise AuthenticationError("Access token expired", code="TOKEN_EXPIRED") from exc
        except InvalidTokenError as exc:
            raise AuthenticationError("Invalid access token", code="TOKEN_INVALID") from exc

        role = payload.get("role")
        if not isinstance(role, str):
            raise AuthenticationError("Malformed token claims", code="TOKEN_INVALID")

        return TokenClaims(
            subject=str(payload["sub"]),
            role=role,
            token_type=str(payload.get("typ", "user")),
            scopes=tuple(payload.get("scopes") or ()),
            token_version=int(payload.get("ver", 0)),
            client_id=payload.get("clientId"),
        )


class ServiceAuthenticator:
    """Signs and verifies internal service-to-service requests.

    Replay protection: the timestamp must be within the allowed skew and the
    nonce is remembered for that window. The cache is bounded; see
    docs/SECURITY.md for the multi-instance limitation.
    """

    def __init__(self, secret: str, *, max_skew_seconds: int = 60, cache_size: int = 10_000) -> None:
        if len(secret) < 16:
            raise ValueError("Service auth secret must be at least 16 characters")
        self._secret = secret.encode("utf-8")
        self._max_skew_seconds = max_skew_seconds
        self._cache_size = cache_size
        self._nonces: dict[str, float] = {}

    @staticmethod
    def _body_digest(body: bytes | str | None) -> str:
        if body is None:
            body = b""
        if isinstance(body, str):
            body = body.encode("utf-8")
        return hashlib.sha256(body).hexdigest()

    def _sign(self, canonical: str) -> str:
        import base64

        digest = hmac.new(self._secret, canonical.encode("utf-8"), hashlib.sha256).digest()
        return base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")

    def sign_request(
        self,
        service_id: str,
        *,
        method: str,
        path: str,
        body: bytes | str | None = None,
    ) -> str:
        timestamp = str(int(time.time() * 1000))
        nonce = uuid.uuid4().hex
        canonical = f"{method.upper()}\n{path}\n{timestamp}\n{nonce}\n{self._body_digest(body)}"
        return f"{service_id}:{timestamp}:{nonce}:{self._sign(canonical)}"

    def verify_request(
        self,
        header_value: str | None,
        *,
        method: str,
        path: str,
        body: bytes | str | None = None,
        now_ms: int | None = None,
    ) -> str:
        if not header_value:
            raise AuthenticationError("Missing service authentication header", code="SERVICE_AUTH_MISSING")
        parts = header_value.split(":")
        if len(parts) != 4:
            raise AuthenticationError("Malformed service authentication header", code="SERVICE_AUTH_INVALID")
        service_id, timestamp, nonce, signature = parts
        if not all((service_id, timestamp, nonce, signature)):
            raise AuthenticationError("Malformed service authentication header", code="SERVICE_AUTH_INVALID")

        try:
            issued_at_ms = int(timestamp)
        except ValueError as exc:
            raise AuthenticationError("Invalid service auth timestamp", code="SERVICE_AUTH_INVALID") from exc

        current = now_ms if now_ms is not None else int(time.time() * 1000)
        if abs(current - issued_at_ms) > self._max_skew_seconds * 1000:
            raise AuthenticationError(
                "Service authentication timestamp outside allowed skew",
                code="SERVICE_AUTH_EXPIRED",
            )

        canonical = f"{method.upper()}\n{path}\n{timestamp}\n{nonce}\n{self._body_digest(body)}"
        expected = self._sign(canonical)
        if not hmac.compare_digest(expected, signature):
            raise AuthenticationError("Invalid service authentication signature", code="SERVICE_AUTH_INVALID")

        key = f"{service_id}:{nonce}"
        if key in self._nonces:
            raise AuthenticationError("Replayed service request detected", code="SERVICE_AUTH_REPLAY")

        self._remember(key, current / 1000 + self._max_skew_seconds)
        return service_id

    def _remember(self, key: str, expires_at: float) -> None:
        self._nonces[key] = expires_at
        if len(self._nonces) > self._cache_size:
            now = time.time()
            for candidate, expiry in list(self._nonces.items()):
                if expiry <= now:
                    del self._nonces[candidate]
            while len(self._nonces) > self._cache_size:
                self._nonces.pop(next(iter(self._nonces)))
