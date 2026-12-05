"""Registry client: self-registration and periodic heartbeats.

Every microservice owns its own lifecycle in the registry:
  * on startup it registers itself (idempotent upsert on service_name+instance_id),
  * it then sends a heartbeat every `registry_heartbeat_seconds`,
  * the registry expires instances that stop heartbeating.

The registry's health prober is the only component allowed to *downgrade* health;
a heartbeat keeps the registration alive but never claims the service is healthy.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx

from orbit_shared.logging import get_logger
from orbit_shared.security import ServiceAuthenticator

logger = get_logger(__name__)


class RegistryClient:
    def __init__(
        self,
        *,
        registry_url: str,
        service_name: str,
        instance_id: str,
        public_url: str,
        version: str,
        authenticator: ServiceAuthenticator,
        heartbeat_seconds: int = 10,
        ttl_seconds: int = 45,
        weight: int = 1,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        self._registry_url = registry_url.rstrip("/")
        self._service_name = service_name
        self._instance_id = instance_id
        self._public_url = public_url.rstrip("/")
        self._version = version
        self._authenticator = authenticator
        self._heartbeat_seconds = heartbeat_seconds
        self._ttl_seconds = ttl_seconds
        self._weight = weight
        self._metadata = metadata or {}
        self._task: asyncio.Task[None] | None = None
        self._stopping = False
        self._registered = False

    # -- helpers ------------------------------------------------------------
    def _split_public_url(self) -> tuple[str, str, int]:
        from urllib.parse import urlparse

        parsed = urlparse(self._public_url)
        protocol = parsed.scheme or "http"
        host = parsed.hostname or "localhost"
        port = parsed.port or (443 if protocol == "https" else 80)
        return protocol, host, port

    def _signed_headers(self, method: str, path: str, body: dict[str, Any] | None) -> dict[str, str]:
        payload = json.dumps(body) if body is not None else ""
        header = self._authenticator.sign_request(
            self._service_name,
            method=method,
            path=path,
            body=payload,
        )
        return {"x-service-auth": header, "content-type": "application/json", "accept": "application/json"}

    # -- lifecycle ----------------------------------------------------------
    async def register(self) -> bool:
        protocol, host, port = self._split_public_url()
        body = {
            "serviceName": self._service_name,
            "instanceId": self._instance_id,
            "host": host,
            "port": port,
            "protocol": protocol,
            "version": self._version,
            "weight": self._weight,
            "healthCheckPath": "/health",
            "ttlSeconds": self._ttl_seconds,
            "metadata": self._metadata,
            "description": f"{self._service_name} instance {self._instance_id}",
        }
        request_path = "/api/v1/registry/services"
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                response = await client.post(
                    f"{self._registry_url}{request_path}",
                    content=json.dumps(body),
                    headers=self._signed_headers("POST", request_path, body),
                )
            if response.status_code in (200, 201):
                self._registered = True
                logger.info(
                    "registered with service registry",
                    extra={"extra_fields": {"instance_id": self._instance_id, "registry": self._registry_url}},
                )
                return True
            logger.warning(
                "registry registration rejected",
                extra={"extra_fields": {"status": response.status_code, "body": response.text[:300]}},
            )
        except Exception as exc:
            logger.warning("registry registration failed", extra={"extra_fields": {"error": str(exc)[:200]}})
        return False

    async def heartbeat(self) -> bool:
        request_path = f"/api/v1/registry/services/{self._service_name}/heartbeat"
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                response = await client.post(
                    f"{self._registry_url}{request_path}",
                    params={"instanceId": self._instance_id},
                    content=json.dumps({}),
                    headers=self._signed_headers("POST", request_path, {}),
                )
            if response.status_code == 200:
                self._registered = True
                return True
            if response.status_code == 404:
                # The registry lost the registration (TTL expiry, restart):
                # re-register rather than silently disappearing from discovery.
                logger.info("registry forgot this instance; re-registering")
                await self.register()
            return False
        except Exception as exc:
            logger.warning("registry heartbeat failed", extra={"extra_fields": {"error": str(exc)[:200]}})
            return False

    async def deregister(self) -> None:
        request_path = f"/api/v1/registry/services/{self._service_name}"
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                await client.delete(
                    f"{self._registry_url}{request_path}",
                    params={"instanceId": self._instance_id},
                    headers=self._signed_headers("DELETE", request_path, None),
                )
            logger.info("deregistered from service registry")
        except Exception:
            pass

    def start(self) -> None:
        if self._task is not None:
            return
        self._stopping = False

        async def _loop() -> None:
            if not self._registered:
                await self.register()
            while not self._stopping:
                await asyncio.sleep(self._heartbeat_seconds)
                if self._stopping:
                    break
                await self.heartbeat()

        self._task = asyncio.create_task(_loop(), name="registry-heartbeat")

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except BaseException:
                pass
            self._task = None
        await self.deregister()
