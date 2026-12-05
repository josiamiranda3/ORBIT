"""Error taxonomy shared by the Python microservices.

Mirrors `packages/core/src/errors.ts` so that a failure crossing the language
boundary keeps the same machine-readable `code` and `failureClass`.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


class AppError(Exception):
    """Base class for all expected application failures."""

    status_code: int = 500
    code: str = "INTERNAL_ERROR"
    failure_class: str = "INTERNAL"
    retryable: bool = False

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        details: Any = None,
        failure_class: str | None = None,
        retryable: bool | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        if code is not None:
            self.code = code
        if details is not None:
            self.details = details
        if failure_class is not None:
            self.failure_class = failure_class
        if retryable is not None:
            self.retryable = retryable
        self.headers = dict(headers or {})

    @property
    def details(self) -> Any:
        return getattr(self, "_details", None)

    @details.setter
    def details(self, value: Any) -> None:
        self._details = value

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.details is not None:
            payload["details"] = self.details
        return payload


class ValidationError(AppError):
    status_code = 400
    code = "VALIDATION_ERROR"
    failure_class = "VALIDATION"


class AuthenticationError(AppError):
    status_code = 401
    code = "UNAUTHENTICATED"
    failure_class = "AUTHENTICATION"

    def __init__(self, message: str = "Authentication required", *, code: str | None = None) -> None:
        super().__init__(message, code=code, headers={"WWW-Authenticate": "Bearer"})


class AuthorizationError(AppError):
    status_code = 403
    code = "FORBIDDEN"
    failure_class = "AUTHORIZATION"

    def __init__(self, message: str = "Insufficient permissions") -> None:
        super().__init__(message)


class NotFoundError(AppError):
    status_code = 404
    code = "NOT_FOUND"
    failure_class = "NOT_FOUND"

    def __init__(self, resource: str = "Resource", code: str | None = None) -> None:
        super().__init__(f"{resource} not found", code=code)


class ConflictError(AppError):
    status_code = 409
    code = "CONFLICT"
    failure_class = "CONFLICT"

    def __init__(self, message: str, code: str | None = None, details: Any = None) -> None:
        super().__init__(message, code=code, details=details)


class RateLimitError(AppError):
    status_code = 429
    code = "RATE_LIMITED"
    failure_class = "RATE_LIMITED"
    retryable = True


class DependencyUnavailableError(AppError):
    status_code = 503
    code = "DEPENDENCY_UNAVAILABLE"
    failure_class = "INFRASTRUCTURE"
    retryable = True

    def __init__(self, dependency: str, message: str | None = None) -> None:
        super().__init__(
            message or f"Dependency unavailable: {dependency}",
            details={"dependency": dependency},
        )


class UpstreamError(AppError):
    status_code = 502
    code = "UPSTREAM_UNAVAILABLE"
    failure_class = "INFRASTRUCTURE"
    retryable = True
