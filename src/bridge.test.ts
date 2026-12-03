import { describe, expect, test } from 'bun:test';
import type { AnyMessage, Stream } from '@agentclientprotocol/sdk';
import type { ReadableStreamDefaultReader, WritableStreamDefaultWriter } from 'node:stream/web';
import { CoreBridge, type Deadline } from './bridge.js';
import { ProviderSession } from './session.js';
import { FeedbackMailbox } from './feedback.js';
import type { EventAck } from './protocol.js';
import { announcePresence, presenceObservation } from './presence.js';

function pair(): {
  client: Stream;
  incoming: WritableStreamDefaultWriter<AnyMessage>;
  outgoing: ReadableStreamDefaultReader<AnyMessage>;
} {
  const a = new TransformStream<AnyMessage, AnyMessage>();
  const b = new TransformStream<AnyMessage, AnyMessage>();
  return {
    client: { readable: a.readable, writable: b.writable },
    incoming: a.writable.getWriter(),
    outgoing: b.readable.getReader(),
  };
}
describe('core bridge lifecycle', () => {
  test('full bridge admission keeps RPC receipts live and retries only a redelivered event', async () => {
    const transport = pair();
    const bridge = new CoreBridge(transport.client);
    const seen: string[] = [];
    let release: () => void = () => undefined;
    const blocked = new Promise<void>((resolve) => { release = resolve; });
    bridge.onEvent = async (event) => { seen.push(event.params.event_id); await blocked; };
    const event = (id: string) => ({ jsonrpc: '2.0' as const, method: 'session.prompt', params: {
      event_id: id, session_key: 'session', generation: 'generation', request_id: id, text: 'Task',
    } });
    try {
      for (let index = 0; index < 256; index++) await transport.incoming.write(event('held-' + index));
      await transport.incoming.write(event('overflow'));
      const pending = bridge.connect({ session_key: 'session', offer_id: 'offer' });
      const request = await transport.outgoing.read();
      if (request.done || !('id' in request.value)) throw new Error('Missing RPC during pressure');
      await transport.incoming.write({ jsonrpc: '2.0', id: request.value.id, result: {} });
      await pending;
      expect(seen).toHaveLength(256);
      expect(seen).not.toContain('overflow');
      release();
      await Bun.sleep(0);
      expect(seen).not.toContain('overflow');
      await transport.incoming.write(event('overflow'));
      await Bun.sleep(0);
      expect(seen.filter((id) => id === 'overflow')).toHaveLength(1);
    } finally {
      release();
      await bridge.close();
      transport.incoming.releaseLock(); transport.outgoing.releaseLock();
    }
  });
  test('ordinary bridge backlog preserves real answer and cancellation admission', async () => {
    const transport = pair();
    const bridge = new CoreBridge(transport.client);
    const mailbox = await FeedbackMailbox.create('generation', 'session');
    await mailbox.bind('native');
    const provider = new ProviderSession(bridge, 'session', 'generation', async (_name, work) => work(), mailbox, 'https://example.test/reports', false, () => undefined);
    let finish: (value: { stopReason: 'cancelled' }) => void = () => undefined;
    const completion = new Promise<{ stopReason: 'cancelled' }>((resolve) => { finish = resolve; });
    let start: () => void = () => undefined;
    const started = new Promise<void>((resolve) => { start = resolve; });
    let questionReady: (id: string) => void = () => undefined;
    const question = new Promise<string>((resolve) => { questionReady = resolve; });
    let cancelled: () => void = () => undefined;
    const cancelledReceipt = new Promise<void>((resolve) => { cancelled = resolve; });
    let feedbackHeld: () => void = () => undefined;
    const feedbackBlocked = new Promise<void>((resolve) => { feedbackHeld = resolve; });
    const held: (string | number)[] = [], acks: EventAck[] = [];
    let holdFeedback = true, cancelCalls = 0;
    provider.attach({ sessionId: 'native', closed: Promise.resolve(),
      prompt: () => { start(); return completion; },
      cancel: async () => { cancelCalls++; finish({ stopReason: 'cancelled' }); }, close: async () => undefined });
    bridge.onEvent = (event) => provider.handle(event);
    const respond = async (value: AnyMessage) => {
      if (!('method' in value) || !('id' in value) || value.id === null) return;
      if (value.method === 'question.open') {
        const input = value.params as { intent_id: string; request_id: string };
        await transport.incoming.write({ jsonrpc: '2.0', id: value.id, result: { intent_id: input.intent_id, state: 'delivered', retry_retained: false, policy_version: 'outbound/v1', skill_url: 'https://example.test/reports' } });
        questionReady(input.request_id);
        return;
      }
      const ack = value.params as EventAck;
      if (value.method === 'event.ack') acks.push(ack);
      if (value.method === 'event.ack' && holdFeedback && ack.event_id.startsWith('feedback-')) { held.push(value.id); feedbackHeld(); return; }
      await transport.incoming.write({ jsonrpc: '2.0', id: value.id, result: {} });
      if (value.method === 'event.ack' && ack.event_id === 'cancel') cancelled();
    };
    const peer = (async () => {
      try {
        for (;;) {
          const { done, value } = await transport.outgoing.read();
          if (done) return;
          await respond(value);
        }
      } catch { /* Fixture transport closes after provider cleanup. */ }
    })();
    try {
      await transport.incoming.write({ jsonrpc: '2.0', method: 'session.prompt', params: { event_id: 'turn', session_key: 'session', generation: 'generation', request_id: 'turn', text: 'Task' } });
      await started;
      const permission = provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'tool' }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, 1, new AbortController().signal);
      const requestId = await question;
      for (let index = 0; index < 300; index++) {
        await transport.incoming.write({ jsonrpc: '2.0', method: 'policy.feedback', params: {
        event_id: 'feedback-' + index, session_key: 'session', generation: 'generation', window_seconds: 60,
        counts: { report: 1, milestone: 0, problem: 0, progress: 40, question: 1, rejected: 4, coalesced: 30 },
        pressure: 'limited', policy_version: 'outbound/v1', skill_url: 'https://example.test/reports',
        suggested_policy: { progress_interval_seconds: 120, allowed_kinds: ['report', 'problem'] }, requires_user_confirmation: true,
        } });
        if (index === 1) await feedbackBlocked;
      }
      await transport.incoming.write({ jsonrpc: '2.0', method: 'question.answer', params: { event_id: 'answer', session_key: 'session', generation: 'generation', request_id: requestId, option_id: 'p0' } });
      expect(await permission).toEqual({ outcome: { outcome: 'selected', optionId: 'yes' } });
      await provider.responseSent(1);
      expect(held.length).toBeGreaterThan(0);
      expect(acks.some((ack) => ack.event_id === 'answer' && ack.state === 'submitted')).toBe(true);
      await transport.incoming.write({ jsonrpc: '2.0', method: 'session.cancel', params: { event_id: 'cancel', session_key: 'session', generation: 'generation', request_id: 'turn' } });
      await cancelledReceipt;
      expect(cancelCalls).toBe(1);
      expect(acks.find((ack) => ack.event_id === 'cancel')?.state).toBe('accepted');
      expect(acks.some((ack) => ack.event_id === 'feedback-299')).toBe(false);
    } finally {
      holdFeedback = false;
      for (const id of held) await transport.incoming.write({ jsonrpc: '2.0', id, result: {} }).catch(() => undefined);
      finish({ stopReason: 'cancelled' });
      await provider.stop(); await bridge.close(); await peer; await mailbox.close();
      transport.incoming.releaseLock(); transport.outgoing.releaseLock();
    }
  });
  test('a lost native-completion ACK replays through the bridge without closing or rerunning Agy', async () => {
    const transport = pair();
    const bridge = new CoreBridge(transport.client);
    const mailbox = await FeedbackMailbox.create('generation', 'session');
    await mailbox.bind('native');
    const provider = new ProviderSession(bridge, 'session', 'generation', async (_name, work) => work(), mailbox, 'https://example.test/reports', false, () => undefined);
    let prompts = 0, attempts = 0;
    let firstAck: () => void = () => undefined, secondAck: () => void = () => undefined;
    const first = new Promise<void>((resolve) => { firstAck = resolve; });
    const second = new Promise<void>((resolve) => { secondAck = resolve; });
    const acknowledgements: EventAck[] = [];
    provider.attach({ sessionId: 'native', closed: Promise.resolve(),
      prompt: async () => { prompts++; return { stopReason: 'end_turn' }; },
      cancel: async () => undefined, close: async () => undefined });
    bridge.onEvent = (event) => provider.handle(event);
    const respond = async (value: AnyMessage) => {
      if (!('method' in value) || !('id' in value)) return;
      if (value.method === 'initialize') {
        await transport.incoming.write({ jsonrpc: '2.0', id: value.id, result: {
          protocol: 'tg-extension/v1', provider_id: 'agy', capabilities: ['prompts'],
          policy_version: 'outbound/v1', skill_url: 'https://example.test/reports',
        } });
      } else if (value.method === 'event.ack') {
        attempts++; acknowledgements.push(value.params as EventAck);
        await transport.incoming.write(attempts === 1
          ? { jsonrpc: '2.0', id: value.id, error: { code: -32002, message: 'Fixture ACK response lost' } }
          : { jsonrpc: '2.0', id: value.id, result: {} });
        if (attempts === 1) firstAck(); else secondAck();
      }
    };
    const peer = (async () => {
      try {
        for (;;) {
          const { done, value } = await transport.outgoing.read();
          if (done) return;
          await respond(value);
        }
      } catch { /* Closing the owned stream ends the fixture peer. */ }
    })();
    const event = { jsonrpc: '2.0' as const, method: 'session.prompt', params: {
      event_id: 'prompt', session_key: 'session', generation: 'generation', request_id: 'turn', text: 'Task',
    } };
    try {
      await bridge.initialize({ protocol: 'tg-extension/v1', provider_id: 'agy', instance_id: 'instance', capabilities: ['prompts'] });
      await transport.incoming.write(event);
      await first;
      expect(await Promise.race([bridge.closed.then(() => false), Bun.sleep(10).then(() => true)])).toBe(true);
      await transport.incoming.write(event);
      await second;
      expect(prompts).toBe(1);
      expect(acknowledgements).toHaveLength(2);
      expect(acknowledgements[0]).toEqual(acknowledgements[1]);
      expect(acknowledgements[1]?.state).toBe('accepted');
    } finally {
      await provider.stop();
      await bridge.close();
      await peer;
      await mailbox.close();
      transport.incoming.releaseLock(); transport.outgoing.releaseLock();
    }
  });
  test('rejects unavailable RPCs at their explicit deadline and after EOF', async () => {
    const transport = pair();
    let expire: (() => void) | undefined;
    let duration = 0;
    const schedule: Deadline = (work, milliseconds) => {
      duration = milliseconds;
      expire = work;
      return () => {
        expire = undefined;
      };
    };
    const bridge = new CoreBridge(transport.client, undefined, schedule, 1500);
    const pending = bridge.request('initialize', {
      protocol: 'tg-extension/v1',
      provider_id: 'agy',
      instance_id: 'instance',
      capabilities: ['reports'],
    });
    const result = pending.then(() => ({ error: undefined }), (error: unknown) => ({ error }));
    await transport.outgoing.read();
    expect(duration).toBe(1500);
    if (!expire) throw new Error('Deadline was not scheduled');
    expire();
    expect((await result).error).toBeInstanceOf(Error);
    expect(String((await result).error)).toContain('did not acknowledge');
    await transport.incoming.close();
    await bridge.closed;
    await expect(bridge.request('initialize', {})).rejects.toThrow('closed');
  });
  for (const refused of [false, true]) {
    test('presence closes its short bridge after ' + (refused ? 'refusal' : 'receipt'), async () => {
      const transport = pair();
      const bridge = new CoreBridge(transport.client);
      const observation = presenceObservation(
        { hookEventName: 'SessionStart', conversationId: 'native', cwd: '/workspace' },
        ['/installed/tg-agy', 'run']
      );
      const work = announcePresence(bridge, observation);
      const completion = work.then(() => ({ error: undefined }), (error: unknown) => ({ error }));
      try {
        const first = await transport.outgoing.read();
        if (first.done || !('id' in first.value)) throw new Error('Missing initialize request');
        expect(first.value).toMatchObject({ method: 'initialize', params: { capabilities: ['presence'] } });
        await transport.incoming.write({
          jsonrpc: '2.0',
          id: first.value.id,
          result: {
            protocol: 'tg-extension/v1',
            provider_id: 'agy',
            capabilities: ['presence'],
            policy_version: 'outbound/v1',
            skill_url: 'https://example.test/reports',
          },
        });
        const second = await transport.outgoing.read();
        if (second.done || !('id' in second.value)) throw new Error('Missing presence request');
        expect(second.value).toMatchObject({ method: 'presence.announce', params: observation });
        await transport.incoming.write(
          refused
            ? {
                jsonrpc: '2.0',
                id: second.value.id,
                error: { code: -32002, message: 'Unavailable' },
              }
            : {
                jsonrpc: '2.0',
                id: second.value.id,
                result: { presence_key: 'presence:native', expires_at: 300 },
              }
        );
        const outcome = await completion;
        if (refused) expect(String(outcome.error)).toContain('Unavailable');
        else expect(outcome.error).toBeUndefined();
        await bridge.closed;
        await expect(bridge.announce(observation)).rejects.toThrow('closed');
      } finally {
        await bridge.close();
        await Promise.allSettled([completion]);
        transport.incoming.releaseLock();
        transport.outgoing.releaseLock();
      }
    });
  }
  test('does not dispatch a duplicate event while its handler is active', async () => {
    const transport = pair();
    const bridge = new CoreBridge(transport.client);
    let count = 0;
    let release: () => void = () => undefined;
    let entered: () => void = () => undefined;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const blocked = new Promise<void>((resolve) => {
      release = resolve;
    });
    bridge.onEvent = async () => {
      count++;
      entered();
      await blocked;
    };
    const event = {
      jsonrpc: '2.0' as const,
      method: 'session.prompt',
      params: { event_id: 'e', session_key: 's', generation: 'g', request_id: 'r', text: 'task' },
    };
    await transport.incoming.write(event);
    await started;
    await transport.incoming.write(event);
    expect(count).toBe(1);
    release();
    await transport.incoming.close();
    await bridge.closed;
  });
});
