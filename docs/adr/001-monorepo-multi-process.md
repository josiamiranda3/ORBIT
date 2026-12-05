# ADR 001 — Monorepo with independent processes

## Context

The system needs a gateway, a registry, an orchestrator and three demonstrative
microservices. They could be one deployable with internal modules, or several
processes with a shared repository.

## Decision

One repository, **seven independent processes**. The three Node services share a
library (@orbit/core); the three Python services share a library
(orbit_shared). No process shares state with another except through HTTP,
events and their own database.

The shared libraries contain infrastructure concerns only: configuration,
logging, HTTP envelopes, authentication primitives, resilience primitives, the
AMQP client, the outbox implementation. No domain model is shared.

## Consequences

**Positive**

* Service boundaries are enforced by the process boundary, not by convention.
  Crossing one requires a network call, which makes coupling visible and slow —
  exactly what we want.
* Each service can be scaled, restarted, upgraded and tested independently.
* The failure of one service is observable as a network failure, which exercises
  the resilience machinery rather than hiding it behind an in-process call.
* The shared libraries prevent three divergent implementations of the circuit
  breaker or the event envelope.

**Negative**

* Six processes to build, start and monitor instead of one.
* Two runtimes (Node and Python) means two toolchains and two dependency trees.
* Integration tests need real infrastructure.

## Alternatives considered

* **Single deployable with modules.** Would make the "microservices" claim a
  fiction and remove the distributed failure modes the project exists to
  demonstrate. Rejected.
* **Shared library per domain.** Would recreate a monolith through imports.
  Rejected; the libraries are infrastructure-only by design.
