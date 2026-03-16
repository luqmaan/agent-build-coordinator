import { describe, it, expect } from 'vitest';
import { MSG, encode, createParser } from '../protocol.ts';

describe('protocol', () => {
  describe('MSG constants', () => {
    it('has all client message types', () => {
      expect(MSG.REGISTER).toBe('register');
      expect(MSG.BUILD_REQUEST).toBe('build-request');
      expect(MSG.BUILD_CANCEL).toBe('build-cancel');
      expect(MSG.STATUS).toBe('status');
      expect(MSG.SESSIONS).toBe('sessions');
      expect(MSG.PUSH_INTENT).toBe('push-intent');
      expect(MSG.FILE_EDIT).toBe('file-edit');
      expect(MSG.HEARTBEAT).toBe('heartbeat');
    });

    it('has all server message types', () => {
      expect(MSG.REGISTERED).toBe('registered');
      expect(MSG.BUILD_STARTED).toBe('build-started');
      expect(MSG.BUILD_STEP).toBe('build-step');
      expect(MSG.BUILD_SUCCEEDED).toBe('build-succeeded');
      expect(MSG.BUILD_FAILED).toBe('build-failed');
      expect(MSG.BUILD_CANCELLED).toBe('build-cancelled');
      expect(MSG.SESSION_JOINED).toBe('session-joined');
      expect(MSG.SESSION_LEFT).toBe('session-left');
      expect(MSG.CONFLICT_WARNING).toBe('conflict-warning');
    });
  });

  describe('encode', () => {
    it('serializes to newline-terminated JSON', () => {
      const result = encode({ type: MSG.REGISTER, session: 'test' });
      expect(result).toBe('{"type":"register","session":"test"}\n');
    });

    it('handles complex objects', () => {
      const msg = { type: MSG.BUILD_STEP, name: 'build', status: 'running', step: 1, total: 5 };
      const result = encode(msg);
      expect(result.endsWith('\n')).toBe(true);
      expect(JSON.parse(result.trim())).toEqual(msg);
    });

    it('handles empty objects', () => {
      const result = encode({});
      expect(result).toBe('{}\n');
    });

    it('handles nested objects', () => {
      const msg = { type: 'test', data: { nested: { deep: true } } };
      const result = encode(msg);
      expect(JSON.parse(result.trim())).toEqual(msg);
    });
  });

  describe('createParser', () => {
    it('parses a complete message', () => {
      const messages = [];
      const parser = createParser((msg) => messages.push(msg));

      parser.feed('{"type":"register"}\n');
      expect(messages).toHaveLength(1);
      expect(messages[0].type).toBe('register');
    });

    it('handles partial messages across chunks', () => {
      const messages = [];
      const parser = createParser((msg) => messages.push(msg));

      parser.feed('{"type":');
      expect(messages).toHaveLength(0);

      parser.feed('"register"}\n');
      expect(messages).toHaveLength(1);
      expect(messages[0].type).toBe('register');
    });

    it('handles multiple messages in one chunk', () => {
      const messages = [];
      const parser = createParser((msg) => messages.push(msg));

      parser.feed('{"type":"a"}\n{"type":"b"}\n{"type":"c"}\n');
      expect(messages).toHaveLength(3);
      expect(messages.map(m => m.type)).toEqual(['a', 'b', 'c']);
    });

    it('handles Buffer input', () => {
      const messages = [];
      const parser = createParser((msg) => messages.push(msg));

      parser.feed(Buffer.from('{"type":"test"}\n'));
      expect(messages).toHaveLength(1);
      expect(messages[0].type).toBe('test');
    });

    it('ignores malformed JSON', () => {
      const messages = [];
      const parser = createParser((msg) => messages.push(msg));

      parser.feed('not json\n{"type":"valid"}\n');
      expect(messages).toHaveLength(1);
      expect(messages[0].type).toBe('valid');
    });

    it('ignores empty lines', () => {
      const messages = [];
      const parser = createParser((msg) => messages.push(msg));

      parser.feed('\n\n{"type":"test"}\n\n');
      expect(messages).toHaveLength(1);
    });

    it('tracks pending buffer state', () => {
      const parser = createParser(() => {});

      expect(parser.pending).toBe(false);
      parser.feed('partial');
      expect(parser.pending).toBe(true);
      parser.feed('\n');
      expect(parser.pending).toBe(false);
    });

    it('handles rapid successive feeds', () => {
      const messages = [];
      const parser = createParser((msg) => messages.push(msg));

      for (let i = 0; i < 100; i++) {
        parser.feed(`{"i":${i}}\n`);
      }
      expect(messages).toHaveLength(100);
      expect(messages[99].i).toBe(99);
    });

    it('handles messages split at arbitrary byte boundaries', () => {
      const messages = [];
      const parser = createParser((msg) => messages.push(msg));
      const full = '{"type":"split-test","data":"hello"}\n';

      // Feed one byte at a time
      for (const char of full) {
        parser.feed(char);
      }
      expect(messages).toHaveLength(1);
      expect(messages[0].type).toBe('split-test');
    });
  });
});
