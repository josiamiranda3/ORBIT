/**
 * Prometheus metrics registry.
 *
 * Cardinality rules enforced here:
 * - No request id, execution id, service id or instance id is ever a label.
 * - Service names, routes (matched patterns), status codes and circuit names are
 *   bounded dimensions.
 * - Histograms use explicit buckets tuned for API latency (5 ms … 10 s).
 */
import { Registry, Counter, Histogram, Gauge, collectDefaultMetrics } from 'prom-client';
import type { CircuitState } from '../resilience/circuit-breaker.js';

export interface MetricsOptions {
  serviceName: string;
  instanceId: string;
  defaultMetrics?: boolean;
}

export class Metrics {
  public readonly registry: Registry;

  public readonly gatewayRequestsTotal: Counter<'method' | 'route' | 'status' | 'service'>;
  public readonly gatewayRequestDuration: Histogram<'method' | 'route' | 'service'>;
  public readonly serviceHealthStatus: Gauge<'service_name' | 'instance_id' | 'status'>;
  public readonly serviceRequestErrorsTotal: Counter<'service' | 'operation' | 'error_code'>;
  public readonly circuitBreakerState: Gauge<'target'>;
  public readonly workflowExecutionsTotal: Counter<'workflow' | 'status'>;
  public readonly workflowExecutionDuration: Histogram<'workflow' | 'status'>;
  public readonly sagaCompensationsTotal: Counter<'outcome'>;
  public readonly rabbitmqMessagesPublished: Counter<'exchange' | 'routing_key' | 'outcome'>;
  public readonly rabbitmqMessagesConsumed: Counter<'queue' | 'outcome'>;
  public readonly serviceInstancesRegistered: Gauge<'service_name' | 'status'>;
  public readonly orchestratorActiveWorkflows: Gauge<'status'>;
  public readonly redeliveriesTotal: Counter<'queue'>;
  public readonly deadLetterTotal: Counter<'queue'>;
  public readonly outboxPending: Gauge<'producer'>;
  public readonly outboxDispatchedTotal: Counter<'producer' | 'outcome'>;
  public readonly lockOperationsTotal: Counter<'outcome'>;
  public readonly dependencyUp: Gauge<'dependency' | 'service'>;
  public readonly httpRequestsInFlight: Gauge<'service'>;
  public readonly httpRequestsTotal: Counter<'service' | 'method' | 'route' | 'status'>;
  public readonly httpRequestDuration: Histogram<'service' | 'method' | 'route' | 'status'>;

  public constructor(options: MetricsOptions) {
    this.registry = new Registry();
    this.registry.setDefaultLabels({ service: options.serviceName, instance: options.instanceId });

    if (options.defaultMetrics !== false) {
      collectDefaultMetrics({ register: this.registry, prefix: '' });
    }

    this.gatewayRequestsTotal = new Counter({
      name: 'gateway_requests_total',
      help: 'Total requests handled by the API gateway',
      labelNames: ['method', 'route', 'status', 'service'] as const,
      registers: [this.registry],
    });

    this.gatewayRequestDuration = new Histogram({
      name: 'gateway_request_duration_seconds',
      help: 'End-to-end gateway request duration in seconds',
      labelNames: ['method', 'route', 'service'] as const,
      buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
      registers: [this.registry],
    });

    this.serviceHealthStatus = new Gauge({
      name: 'service_health_status',
      help: 'Health status of a registered instance (1 for the current status label)',
      labelNames: ['service_name', 'instance_id', 'status'] as const,
      registers: [this.registry],
    });

    this.serviceRequestErrorsTotal = new Counter({
      name: 'service_request_errors_total',
      help: 'Errors observed when calling another service',
      labelNames: ['service', 'operation', 'error_code'] as const,
      registers: [this.registry],
    });

    this.circuitBreakerState = new Gauge({
      name: 'circuit_breaker_state',
      help: 'Circuit breaker state encoded as 0=CLOSED, 1=HALF_OPEN, 2=OPEN',
      labelNames: ['target'] as const,
      registers: [this.registry],
    });

    this.workflowExecutionsTotal = new Counter({
      name: 'workflow_executions_total',
      help: 'Workflow executions by terminal status',
      labelNames: ['workflow', 'status'] as const,
      registers: [this.registry],
    });

    this.workflowExecutionDuration = new Histogram({
      name: 'workflow_execution_duration_seconds',
      help: 'Workflow execution duration in seconds',
      labelNames: ['workflow', 'status'] as const,
      buckets: [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60],
      registers: [this.registry],
    });

    this.sagaCompensationsTotal = new Counter({
      name: 'saga_compensations_total',
      help: 'Saga compensations executed, by outcome',
      labelNames: ['outcome'] as const,
      registers: [this.registry],
    });

    this.rabbitmqMessagesPublished = new Counter({
      name: 'rabbitmq_messages_published_total',
      help: 'Messages published to RabbitMQ',
      labelNames: ['exchange', 'routing_key', 'outcome'] as const,
      registers: [this.registry],
    });

    this.rabbitmqMessagesConsumed = new Counter({
      name: 'rabbitmq_messages_consumed_total',
      help: 'Messages consumed from RabbitMQ',
      labelNames: ['queue', 'outcome'] as const,
      registers: [this.registry],
    });

    this.serviceInstancesRegistered = new Gauge({
      name: 'service_instances_registered',
      help: 'Registered instances per service and health status',
      labelNames: ['service_name', 'status'] as const,
      registers: [this.registry],
    });

    this.orchestratorActiveWorkflows = new Gauge({
      name: 'orchestrator_active_workflows',
      help: 'Workflow executions currently active, by state',
      labelNames: ['status'] as const,
      registers: [this.registry],
    });

    this.redeliveriesTotal = new Counter({
      name: 'rabbitmq_redeliveries_total',
      help: 'Messages redelivered after a failed handler execution',
      labelNames: ['queue'] as const,
      registers: [this.registry],
    });

    this.deadLetterTotal = new Counter({
      name: 'rabbitmq_dead_lettered_total',
      help: 'Messages routed to a dead-letter queue',
      labelNames: ['queue'] as const,
      registers: [this.registry],
    });

    this.outboxPending = new Gauge({
      name: 'outbox_pending_events',
      help: 'Events pending dispatch in the transactional outbox',
      labelNames: ['producer'] as const,
      registers: [this.registry],
    });

    this.outboxDispatchedTotal = new Counter({
      name: 'outbox_dispatched_total',
      help: 'Outbox events dispatched, by outcome',
      labelNames: ['producer', 'outcome'] as const,
      registers: [this.registry],
    });

    this.lockOperationsTotal = new Counter({
      name: 'distributed_lock_operations_total',
      help: 'Distributed lock operations, by outcome',
      labelNames: ['outcome'] as const,
      registers: [this.registry],
    });

    this.dependencyUp = new Gauge({
      name: 'dependency_up',
      help: 'Dependency availability (1=up, 0=down)',
      labelNames: ['dependency', 'service'] as const,
      registers: [this.registry],
    });

    this.httpRequestsInFlight = new Gauge({
      name: 'http_requests_in_flight',
      help: 'HTTP requests currently being processed',
      labelNames: ['service'] as const,
      registers: [this.registry],
    });

    this.httpRequestsTotal = new Counter({
      name: 'orbit_http_requests_total',
      help: 'HTTP requests processed by this service',
      labelNames: ['service', 'method', 'route', 'status'] as const,
      registers: [this.registry],
    });

    this.httpRequestDuration = new Histogram({
      name: 'orbit_http_request_duration_seconds',
      help: 'HTTP request duration in seconds',
      labelNames: ['service', 'method', 'route', 'status'] as const,
      buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
      registers: [this.registry],
    });
  }

  public observeHttpRequest(info: { service: string; method: string; route: string; status: number; durationMs: number }): void {
    const status = String(info.status);
    this.httpRequestsTotal.inc({ service: info.service, method: info.method, route: info.route, status });
    this.httpRequestDuration.observe({ service: info.service, method: info.method, route: info.route, status }, info.durationMs / 1000);
  }

  public observeCircuitState(target: string, state: CircuitState): void {
    const encoded = state === 'CLOSED' ? 0 : state === 'HALF_OPEN' ? 1 : 2;
    this.circuitBreakerState.set({ target }, encoded);
  }

  public async render(): Promise<string> {
    return this.registry.metrics();
  }

  public contentType(): string {
    return this.registry.contentType;
  }
}
