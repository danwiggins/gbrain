import type { RequestHandler } from 'express';

/** Raw ingress has no durable original writer identity. Stop before parsing or queue submission. */
export const rejectUncoordinatedHttpIngress: RequestHandler = (_req, res) => {
  res.status(403).json({ error: 'permission_denied',
    message: 'This ingress is disabled pending a reviewed durable mutation contract. Use approved MCP content operations.' });
};
