#!/usr/bin/env node
/**
 * Prints the ORBIT service containers that are not yet ready.
 *
 * Reads `docker compose ps --format json` on stdin (one JSON object per line, as
 * emitted by Compose v2) and writes a comma-separated list of the services that
 * are missing, not running, or have a healthcheck that is not `healthy`.
 *
 * An empty line means everything is ready. Kept as a script rather than an
 * inline `node -e` so the quoting survives both bash and the CI YAML block.
 */

const REQUIRED = ['postgres', 'redis', 'rabbitmq'];

let raw = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk) => {
  raw += chunk;
});
process.stdin.on('end', () => {
  const lines = raw
    .trim()
    .split('\n')
    .filter((line) => line.trim().startsWith('{'));

  const containers = [];
  for (const line of lines) {
    try {
      containers.push(JSON.parse(line));
    } catch {
      // A line that is not JSON is not a container record; ignore it.
    }
  }

  const notReady = REQUIRED.filter((service) => {
    const container = containers.find((item) => item.Service === service);
    if (!container) return true;
    if (container.State !== 'running') return true;
    // An empty Health means the image defines no healthcheck; running is enough.
    return container.Health !== '' && container.Health !== 'healthy';
  });

  process.stdout.write(notReady.join(','));
});
