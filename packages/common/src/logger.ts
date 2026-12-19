import { pino, type Logger } from 'pino';

/** Structured JSON logger. Set LOG_LEVEL to tune verbosity. */
export function createLogger(name: string): Logger {
  return pino({
    name,
    level: process.env.LOG_LEVEL ?? 'info',
    base: { service: name },
    timestamp: pino.stdTimeFunctions.isoTime,
  });
}

export type { Logger };
