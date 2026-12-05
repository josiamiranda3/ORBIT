# ADR 006 - Circuit breaker scope

## Context

The breaker could be per instance, per route, or per service.

## Decision

One breaker **per target service**, shared by the gateway and the orchestrator
within a process.

## Consequences

**Positive**

* Two data paths see the same failure state; the gateway and the orchestrator do
  not disagree about whether a service is down.
* Opening the breaker actually protects the service: all traffic stops, not just
  the traffic from one instance.
* Fewer breakers to configure and monitor.

**Negative**

* A single bad instance among healthy ones still trips the service-wide breaker if
  the load balancer keeps routing to it. Mitigated by evicting the failed instance
  from the discovery cache on connection errors, and by the registry's health
  probes removing it.
* Not per-route: an expensive route cannot have a stricter breaker than a cheap
  one on the same service.

## Alternatives considered

* **Per instance.** Would require the breaker to know instance identity and would
  multiply the objects by the fleet size.
* **Per route.** More granular, but the failure mode is almost always the
  service, not the route.
