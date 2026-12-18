import { generateKeyPairSync, sign } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { hmacSha256Hex, verifyEd25519, verifyHmacSha256Hex } from '../../src/adapters/signing.js';

describe('signing', () => {
  it('verifies HMAC and rejects tampering, missing and wrong-length signatures', () => {
    const sig = hmacSha256Hex('secret', 'body');
    expect(verifyHmacSha256Hex('secret', 'body', sig)).toBe(true);
    expect(verifyHmacSha256Hex('secret', 'body!', sig)).toBe(false);
    expect(verifyHmacSha256Hex('other', 'body', sig)).toBe(false);
    expect(verifyHmacSha256Hex('secret', 'body', undefined)).toBe(false);
    expect(verifyHmacSha256Hex('secret', 'body', 'abc')).toBe(false);
  });

  it('verifies Ed25519 and never throws on garbage', () => {
    const { privateKey, publicKey } = generateKeyPairSync('ed25519');
    const sig = sign(null, Buffer.from('msg'), privateKey).toString('base64');
    expect(verifyEd25519(publicKey, 'msg', sig)).toBe(true);
    expect(verifyEd25519(publicKey, 'msg2', sig)).toBe(false);
    expect(verifyEd25519(publicKey, 'msg', '!!notbase64!!')).toBe(false);
    expect(verifyEd25519('not a key', 'msg', sig)).toBe(false);
  });
});
