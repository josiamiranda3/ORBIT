# ADR 007 - One database per microservice

## Context

Microservices in one shared database share a schema and, in practice, a fate. The
alternative - a database per service - costs operational overhead but enforces the
boundary.

## Decision

Each demonstrative microservice has its **own PostgreSQL database**. No service is
granted access to another's. No cross-database foreign keys. The platform's
control plane (gateway, registry, orchestrator) shares one database because it is
one bounded context.

## Consequences

**Positive**

* A service cannot join against another's tables, so an accidental coupling is a
  compile-time/runtime impossibility, not a code-review problem.
* Each database can be backed up, restored, migrated and scaled independently.
* The distributed transaction problem becomes real, which is the point - it is
  what the saga pattern solves.

**Negative**

* Cross-service queries require API calls or events.
* Three more database containers to run locally.
* Reporting across domains needs a data warehouse or an aggregation service.

## Alternatives considered

* **Shared database with schema per service.** Weaker boundary: a grant mistake
  makes cross-schema access possible, and backups are entangled.
