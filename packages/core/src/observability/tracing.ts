/**
 * OpenTelemetry bootstrap.
 *
 * Must be imported before any HTTP/AMQP library is loaded so that the
 * auto-instrumentations can patch them. `initTracing` is therefore called from
 * the very top of each service entrypoint (via `instrumentation.ts`).
 *
 * W3C Trace Context (`traceparent`) is the propagation format; OTLP/HTTP is the
 * exporter so no sidecar is required.
 */
import { NodeSDK } from '@opentelemetry/sdk-node';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { getNodeAutoInstrumentations } from '@opentelemetry/auto-instrumentations-node';
import { resourceFromAttributes } from '@opentelemetry/resources';
import { ATTR_SERVICE_NAME, ATTR_SERVICE_VERSION, ATTR_SERVICE_NAMESPACE, ATTR_SERVICE_INSTANCE_ID } from '@opentelemetry/semantic-conventions';

export interface TracingOptions {
  enabled: boolean;
  serviceName: string;
  instanceId: string;
  endpoint: string;
  namespace?: string;
  version?: string;
}

let sdk: NodeSDK | undefined;

export function initTracing(options: TracingOptions): void {
  if (!options.enabled || sdk) return;

  const exporter = new OTLPTraceExporter({ url: `${options.endpoint.replace(/\/$/, '')}/v1/traces` });

  sdk = new NodeSDK({
    resource: resourceFromAttributes({
      [ATTR_SERVICE_NAME]: options.serviceName,
      [ATTR_SERVICE_VERSION]: options.version ?? '1.0.0',
      [ATTR_SERVICE_NAMESPACE]: options.namespace ?? 'orbit',
      [ATTR_SERVICE_INSTANCE_ID]: options.instanceId,
    }),
    // W3C Trace Context is the default propagator of the SDK; it is stated
    // explicitly in docs/OBSERVABILITY.md rather than configured here.
    traceExporter: exporter,
    instrumentations: [
      getNodeAutoInstrumentations({
        '@opentelemetry/instrumentation-fs': { enabled: false },
        '@opentelemetry/instrumentation-dns': { enabled: false },
        '@opentelemetry/instrumentation-net': { enabled: false },
      }),
    ],
  });

  sdk.start();
}

export async function shutdownTracing(): Promise<void> {
  if (!sdk) return;
  try {
    await sdk.shutdown();
  } catch {
    /* exporter may be unreachable during shutdown */
  } finally {
    sdk = undefined;
  }
}
