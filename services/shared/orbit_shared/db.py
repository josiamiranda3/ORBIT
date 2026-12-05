"""Async SQLAlchemy 2.0 database layer.

Each microservice uses its own `Database` instance pointed at its own database.
There is no shared session, no shared metadata and no cross-service foreign key:
data ownership is enforced by PostgreSQL grants/databases, not by convention.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from orbit_shared.errors import DependencyUnavailableError


@dataclass(frozen=True)
class DatabaseHealth:
    ok: bool
    latency_ms: int
    detail: str | None = None


class Database:
    """Owns the engine and the session factory for one service."""

    def __init__(
        self,
        url: str,
        *,
        pool_size: int = 10,
        max_overflow: int = 5,
        statement_timeout_ms: int = 10_000,
        echo: bool = False,
        use_null_pool: bool = False,
    ) -> None:
        connect_args: dict[str, Any] = {
            "server_settings": {
                "application_name": "orbit",
                "statement_timeout": str(statement_timeout_ms),
                "jit": "off",
            }
        }
        engine_kwargs: dict[str, Any] = {
            "echo": echo,
            "pool_pre_ping": True,
            "connect_args": connect_args,
        }
        if use_null_pool:
            engine_kwargs["poolclass"] = NullPool
        else:
            engine_kwargs["pool_size"] = pool_size
            engine_kwargs["max_overflow"] = max_overflow
            engine_kwargs["pool_recycle"] = 1800

        self.engine: AsyncEngine = create_async_engine(url, **engine_kwargs)
        self.session_factory = async_sessionmaker(self.engine, expire_on_commit=False, autoflush=False)

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        """Yields a session and commits on success, rolls back on failure."""
        session = self.session_factory()
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()

    @contextlib.asynccontextmanager
    async def transaction(self, *, isolation: str | None = None) -> AsyncIterator[AsyncSession]:
        """Yields a session inside an explicit transaction block."""
        async with self.session_factory() as session:
            if isolation is not None:
                await session.execute(text(f"SET TRANSACTION ISOLATION LEVEL {isolation}"))
            async with session.begin():
                yield session

    async def execute(self, statement: str, params: dict[str, Any] | None = None) -> Any:
        async with self.session() as session:
            return await session.execute(text(statement), params or {})

    async def fetch_all(self, statement: str, params: dict[str, Any] | None = None) -> Sequence[Any]:
        async with self.session() as session:
            result = await session.execute(text(statement), params or {})
            return result.mappings().all()

    async def fetch_one(self, statement: str, params: dict[str, Any] | None = None) -> Any | None:
        async with self.session() as session:
            result = await session.execute(text(statement), params or {})
            return result.mappings().first()

    async def health(self) -> DatabaseHealth:
        import time

        started = time.perf_counter()
        try:
            async with self.engine.connect() as connection:
                await connection.execute(text("SELECT 1"))
            return DatabaseHealth(ok=True, latency_ms=int((time.perf_counter() - started) * 1000))
        except Exception as exc:
            return DatabaseHealth(
                ok=False,
                latency_ms=int((time.perf_counter() - started) * 1000),
                detail=str(exc),
            )

    async def require_healthy(self) -> None:
        health = await self.health()
        if not health.ok:
            raise DependencyUnavailableError("postgresql", health.detail)

    async def apply_migrations(self, directory: Path | str) -> list[str]:
        """Applies every `.sql` file in `directory` in lexical order.

        A `schema_migrations` table records which files were applied and their
        checksum, so a changed file is a hard error instead of silently producing
        a divergent schema between two running instances.
        """
        import hashlib
        from pathlib import Path

        folder = Path(directory)
        applied: list[str] = []
        async with self.engine.begin() as connection:
            await connection.execute(
                text(
                    """
                    CREATE TABLE IF NOT EXISTS schema_migrations (
                        id          TEXT PRIMARY KEY,
                        checksum    TEXT NOT NULL,
                        applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
                    )
                    """
                )
            )
            existing_rows = (
                (await connection.execute(text("SELECT id, checksum FROM schema_migrations"))).mappings().all()
            )
            existing = {row["id"]: row["checksum"] for row in existing_rows}

            for path in sorted(folder.glob("*.sql")):
                sql = path.read_text(encoding="utf-8")
                checksum = hashlib.sha256(sql.encode("utf-8")).hexdigest()[:32]
                previous = existing.get(path.name)
                if previous is not None:
                    if previous != checksum:
                        raise RuntimeError(
                            f"Migration '{path.name}' changed after being applied; "
                            "add a new migration file instead of editing an applied one"
                        )
                    continue

                for statement in split_sql_statements(sql):
                    await connection.execute(text(statement))
                await connection.execute(
                    text("INSERT INTO schema_migrations (id, checksum) VALUES (:id, :checksum)"),
                    {"id": path.name, "checksum": checksum},
                )
                applied.append(path.name)
        return applied

    async def close(self) -> None:
        await self.engine.dispose()


def split_sql_statements(sql: str) -> list[str]:
    """Splits a migration file into executable statements.

    Handles `--` comments, `$$ ... $$` dollar-quoted blocks and semicolons inside
    single-quoted literals, which a naive `split(';')` would break.
    """
    statements: list[str] = []
    buffer: list[str] = []
    index = 0
    length = len(sql)
    in_dollar = False
    in_single = False

    while index < length:
        char = sql[index]
        nxt = sql[index + 1] if index + 1 < length else ""

        if not in_dollar and not in_single and char == "-" and nxt == "-":
            while index < length and sql[index] != "\n":
                index += 1
            continue

        if char == "$" and nxt == "$" and not in_single:
            in_dollar = not in_dollar
            buffer.append("$$")
            index += 2
            continue

        if char == "'" and not in_dollar:
            # A doubled quote inside a literal is an escaped quote, not a boundary.
            if in_single and nxt == "'":
                buffer.append("''")
                index += 2
                continue
            in_single = not in_single
            buffer.append(char)
            index += 1
            continue

        if char == ";" and not in_dollar and not in_single:
            statement = "".join(buffer).strip()
            if statement:
                statements.append(statement)
            buffer = []
            index += 1
            continue

        buffer.append(char)
        index += 1

    tail = "".join(buffer).strip()
    if tail:
        statements.append(tail)
    return statements
