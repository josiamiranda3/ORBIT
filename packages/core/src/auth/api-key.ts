/**
 * API key format and verification helpers.
 *
 * Format: `orbit_<8-char-prefix>_<43-char-secret>`
 * - The prefix is stored in clear for indexed lookup.
 * - The secret is stored only as SHA-256(secret) — API keys are high-entropy
 *   random values, so a fast hash is appropriate (unlike passwords).
 * - Comparison is constant-time.
 */
import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';

const PREFIX_LENGTH = 8;
const KEY_RE = /^orbit_([A-Za-z0-9]{8})_([A-Za-z0-9_-]{20,64})$/;

export interface GeneratedApiKey {
  prefix: string;
  hash: string;
  plaintext: string;
}

export function generateApiKey(): GeneratedApiKey {
  const prefix = randomBytes(6).toString('base64url').replace(/[^A-Za-z0-9]/g, '').slice(0, PREFIX_LENGTH).padEnd(PREFIX_LENGTH, '0');
  const secret = randomBytes(32).toString('base64url');
  const plaintext = `orbit_${prefix}_${secret}`;
  return { prefix, hash: hashApiKey(secret), plaintext };
}

export function parseApiKey(plaintext: string): { prefix: string; secret: string } | null {
  const match = KEY_RE.exec(plaintext.trim());
  if (!match) return null;
  const prefix = match[1];
  const secret = match[2];
  if (!prefix || !secret) return null;
  return { prefix, secret };
}

export function hashApiKey(secret: string): string {
  return createHash('sha256').update(secret).digest('hex');
}

export function verifyApiKey(plaintext: string, storedHash: string): boolean {
  const parsed = parseApiKey(plaintext);
  if (!parsed) return false;
  const computed = hashApiKey(parsed.secret);
  const a = Buffer.from(computed, 'utf8');
  const b = Buffer.from(storedHash, 'utf8');
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
}
