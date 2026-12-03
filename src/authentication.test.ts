import { describe, expect, test } from 'bun:test';
import { agent, methods, RequestError, type AnyMessage } from '@agentclientprotocol/sdk';
import { AcpAgent } from './agent.js';

describe('read-only native authentication status', () => {
  for (const outcome of ['available', 'authentication_required', 'unsupported'] as const) {
    test(outcome + ' never starts a session, model prompt or login', async () => {
      const a = new TransformStream<AnyMessage, AnyMessage>();
      const b = new TransformStream<AnyMessage, AnyMessage>();
      const server = agent({ name: 'fixture-agent' });
      let listing = 0;
      let sessionStarts = 0;
      let prompts = 0;
      let login = 0;
      server.onRequest(methods.agent.initialize, () => ({
        protocolVersion: 1,
        agentCapabilities: { sessionCapabilities: outcome === 'unsupported' ? {} : { list: {} } },
      }));
      server.onRequest(methods.agent.session.list, () => {
        listing++;
        if (outcome === 'authentication_required') throw RequestError.authRequired();
        return { sessions: [] };
      });
      server.onRequest(methods.agent.session.new, () => { sessionStarts++; return { sessionId: 'unwanted' }; });
      server.onRequest(methods.agent.session.prompt, () => { prompts++; return { stopReason: 'end_turn' }; });
      server.onRequest(methods.agent.authenticate, () => { login++; return {}; });
      const connection = server.connect({ readable: b.readable, writable: a.writable });
      const native = new AcpAgent({ readable: a.readable, writable: b.writable }, {
        permission: async () => ({ outcome: { outcome: 'cancelled' } }),
        elicitation: async () => ({ action: 'decline' }),
        update: async () => undefined,
        responseSent: async () => undefined,
      });
      try {
        const status = await native.authentication();
        expect(status.state).toBe(outcome === 'unsupported' ? 'unavailable' : outcome);
        if (status.state === 'authentication_required') expect(status.remedy).toContain('agy acp --login');
        expect(listing).toBe(outcome === 'unsupported' ? 0 : 1);
        expect(sessionStarts).toBe(0);
        expect(prompts).toBe(0);
        expect(login).toBe(0);
        expect(native.sessionId).toBe('');
      } finally {
        await native.close();
        connection.close();
      }
    });
  }
});
