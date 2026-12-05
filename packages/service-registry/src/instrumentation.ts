/**
 * OpenTelemetry bootstrap for the Node services.
 *
 * This module MUST be imported before any HTTP/AMQP library so the
 * auto-instrumentations can patch them. It is therefore a separate entry file
 * rather than an import inside `server.ts`, where `express` has already been
 * loaded at module evaluation time.
 *
 * `startServer()` is imported dynamically, after tracing has been initialised.
 */
import { randomUUID } from 'node:crypto';

async function bootstrap(): Promise<void> {
  const serviceName = process.env['SERVICE_NAME'] ?? 'orbit-service';
  const instanceId = process.env['INSTANCE_ID'] ?? randomUUID();
  const enabled = (process.env['OTEL_ENABLED'] ?? 'false').toLowerCase() === 'true';

  if (enabled) {
    // Imported statically inside the `if` so the OTel SDK is only loaded when
    // tracing is actually enabled; the production default is off.
    const { initTracing } = await import('@orbit/core');
    initTracing({
      enabled: true,
      serviceName,
      instanceId,
      endpoint: process.env['OTEL_EXPORTER_OTLP_ENDPOINT'] ?? 'http://localhost:4318',
      namespace: process.env['OTEL_SERVICE_NAMESPACE'] ?? 'orbit',
      version: '1.0.0',
    });
  }

  await import('./server.js');
}

bootstrap().catch((error: unknown) => {
  console.error('tracing bootstrap failed', error);
  process.exit(1);
});
