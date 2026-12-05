/**
 * Service bootstrap helpers shared by the three Node processes.
 *
 * Responsibilities:
 * - Fail fast on invalid configuration (zod).
 * - Install process-level guards so an unhandled rejection is loud but does not
 *   silently kill an instance without logging.
 * - Graceful shutdown with a bounded drain: stop accepting connections, let
 *   in-flight requests finish, then close dependencies in reverse order.
 */
import type { Server } from 'node:http';
import type { Logger } from 'pino';
import { errorToLog } from './logger.js';

export interface ShutdownTask {
  name: string;
  run: () => Promise<void>;
}

export class Lifecycle {
  private readonly tasks: ShutdownTask[] = [];
  private readonly logger: Logger;
  private readonly graceMs: number;
  private shuttingDown = false;
  private readonly servers: Server[] = [];

  public constructor(logger: Logger, graceMs = 15_000) {
    this.logger = logger;
    this.graceMs = graceMs;
  }

  public register(task: ShutdownTask): void {
    this.tasks.push(task);
  }

  public trackServer(server: Server): void {
    this.servers.push(server);
  }

  public installSignalHandlers(): void {
    const handle = (signal: string): void => {
      this.logger.info({ event: 'process.signal', signal }, 'shutdown signal received');
      void this.shutdown(signal);
    };
    process.on('SIGTERM', () => handle('SIGTERM'));
    process.on('SIGINT', () => handle('SIGINT'));

    process.on('unhandledRejection', (reason) => {
      this.logger.error({ event: 'process.unhandled_rejection', ...errorToLog(reason) }, 'unhandled promise rejection');
    });

    process.on('uncaughtException', (error) => {
      this.logger.fatal({ event: 'process.uncaught_exception', ...errorToLog(error) }, 'uncaught exception; shutting down');
      void this.shutdown('uncaughtException', 1);
    });
  }

  public async shutdown(reason: string, exitCode = 0): Promise<void> {
    if (this.shuttingDown) return;
    this.shuttingDown = true;
    this.logger.info({ event: 'shutdown.started', reason }, 'graceful shutdown started');

    const watchdog = setTimeout(() => {
      this.logger.error({ event: 'shutdown.timeout', grace_ms: this.graceMs }, 'graceful shutdown exceeded grace period; forcing exit');
      process.exit(exitCode === 0 ? 1 : exitCode);
    }, this.graceMs);
    watchdog.unref();

    await Promise.all(
      this.servers.map(
        (server) =>
          new Promise<void>((resolve) => {
            server.close(() => resolve());
            // Node 18+: drop idle keep-alive sockets immediately.
            server.closeIdleConnections?.();
          }),
      ),
    );

    for (const task of [...this.tasks].reverse()) {
      try {
        await task.run();
        this.logger.info({ event: 'shutdown.task.completed', task: task.name }, 'shutdown task completed');
      } catch (error) {
        this.logger.error({ event: 'shutdown.task.failed', task: task.name, ...errorToLog(error) }, 'shutdown task failed');
      }
    }

    clearTimeout(watchdog);
    this.logger.info({ event: 'shutdown.completed', reason }, 'graceful shutdown completed');
    process.exit(exitCode);
  }
}

/** Adds a small amount of random delay so restarts do not stampede dependencies. */
export function jitteredDelay(maxMs: number): Promise<void> {
  const delay = Math.floor(Math.random() * maxMs);
  return new Promise((resolve) => setTimeout(resolve, delay));
}
