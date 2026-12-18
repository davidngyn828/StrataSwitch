import { createHmac, createPublicKey, timingSafeEqual, verify, type KeyObject } from 'node:crypto';

export function hmacSha256Hex(secret: string, message: string): string {
  return createHmac('sha256', secret).update(message).digest('hex');
}

/** Constant-time string comparison (length mismatch → false without leaking via timing of content). */
export function safeEqual(a: string, b: string): boolean {
  const ba = Buffer.from(a);
  const bb = Buffer.from(b);
  return ba.length === bb.length && timingSafeEqual(ba, bb);
}

export function verifyHmacSha256Hex(secret: string, message: string, signatureHex: string | undefined): boolean {
  if (!signatureHex) return false;
  return safeEqual(hmacSha256Hex(secret, message), signatureHex.trim().toLowerCase());
}

export function verifyEd25519(publicKey: KeyObject | string, message: string, signatureB64: string | undefined): boolean {
  if (!signatureB64) return false;
  try {
    const key = typeof publicKey === 'string' ? createPublicKey(publicKey) : publicKey;
    return verify(null, Buffer.from(message), key, Buffer.from(signatureB64, 'base64'));
  } catch {
    return false;
  }
}
