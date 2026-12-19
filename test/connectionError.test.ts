import { describe, expect, it } from 'bun:test';
import { isConnectionClosedError } from '../lib/microservice/RedisMicroserviceTransport';

function codedError(code: string, message = 'some error'): Error & { code: string } {
  const error = new Error(message) as Error & { code: string };

  error.code = code;

  return error;
}

describe('isConnectionClosedError', () => {
  it('classifies Bun 1.5 connection-level error codes as connection closed', () => {
    expect(isConnectionClosedError(codedError('ERR_REDIS_CONNECTION_CLOSED', 'Connection closed'))).toBe(true);
    expect(isConnectionClosedError(codedError('ERR_REDIS_CONNECTION_TIMEOUT', 'Connection timeout reached'))).toBe(
      true,
    );
    expect(isConnectionClosedError(codedError('ERR_REDIS_IDLE_TIMEOUT', 'Idle timeout reached'))).toBe(true);
  });

  it('does not classify auth, TLS, or server errors as connection closed', () => {
    expect(isConnectionClosedError(codedError('ERR_REDIS_AUTHENTICATION_FAILED', 'WRONGPASS invalid password'))).toBe(
      false,
    );
    expect(isConnectionClosedError(codedError('ERR_REDIS_SERVER_ERROR', 'ERR unknown command'))).toBe(false);
    expect(isConnectionClosedError(codedError('ERR_REDIS_INVALID_RESPONSE', 'Malformed reply'))).toBe(false);
    expect(isConnectionClosedError(codedError('EPROTO', 'SSL routines:WRONG_VERSION_NUMBER'))).toBe(false);
    expect(isConnectionClosedError(codedError('ERR_TLS_CERT_ALTNAME_INVALID', 'Connection closed'))).toBe(false);
  });

  it('falls back to message matching for errors without a recognized code', () => {
    expect(isConnectionClosedError(new Error('ERR_REDIS_CONNECTION_CLOSED'))).toBe(true);
    expect(isConnectionClosedError(new Error('Connection closed'))).toBe(true);
    expect(isConnectionClosedError(new Error('WRONGTYPE Operation against a key'))).toBe(false);
  });

  it('returns false for non-Error values', () => {
    expect(isConnectionClosedError(null)).toBe(false);
    expect(isConnectionClosedError('Connection closed')).toBe(false);
  });
});
