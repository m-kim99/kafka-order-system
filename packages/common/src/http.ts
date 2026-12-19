import Fastify, { type FastifyInstance } from 'fastify';
import cors from '@fastify/cors';

/** Fastify instance with CORS and a /health endpoint. */
export function buildServer(name: string): FastifyInstance {
  const app = Fastify({
    logger: { level: process.env.LOG_LEVEL ?? 'info', base: { service: name } },
    disableRequestLogging: process.env.LOG_LEVEL !== 'debug',
  });
  app.register(cors, { origin: true });
  app.get('/health', async () => ({ status: 'ok', service: name }));
  return app;
}
