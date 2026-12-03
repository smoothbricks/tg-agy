import { describe, expect, test } from 'bun:test';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { PromptResponse } from '@agentclientprotocol/sdk';
import { ProviderSession } from './session.js';
import { FeedbackMailbox, feedbackHook } from './feedback.js';
import type { Core, EventAck, PolicyFeedback, QuestionCancel, QuestionOpen, Receipt } from './protocol.js';

function deferred<T>() {
  let resolve: (value: T) => void = () => undefined;
  const promise = new Promise<T>((accept) => { resolve = accept; });
  return { promise, resolve };
}
function receipt(intent: string): Receipt {
  return { intent_id: intent, state: 'delivered', retry_retained: false, policy_version: 'outbound/v1', skill_url: 'https://example.test/reports' };
}
async function fixture() {
  const acks: EventAck[] = [], cancelled: QuestionCancel[] = [];
  const opened = deferred<QuestionOpen>();
  const core: Core = {
    initialize: async () => { throw new Error('Not used by an already registered session'); },
    register: async () => { throw new Error('Not used by an already registered session'); },
    connect: async () => ({}),
    report: async (input) => receipt(input.intent_id),
    receipt: async (input) => receipt(input.intent_id),
    question: async (input) => { opened.resolve(input); return receipt(input.intent_id); },
    cancelQuestion: async (input) => { cancelled.push(input); },
    ack: async (input) => { acks.push(input); },
  };
  const mailbox = await FeedbackMailbox.create('generation', 'session');
  await mailbox.bind('native');
  const warnings: string[] = [];
  const provider = new ProviderSession(core, 'session', 'generation', async (_name, work) => work(), mailbox, 'https://example.test/reports', false, (warning) => warnings.push(warning));
  return { core, provider, mailbox, acks, cancelled, opened, warnings, close: async () => { await provider.stop(); await mailbox.close(); } };
}
function prompt(id: string) {
  return { method: 'session.prompt' as const, params: { event_id: id, session_key: 'session', generation: 'generation', request_id: id, text: 'Task' } };
}
function feedback(id: string): PolicyFeedback {
  return { event_id: id, session_key: 'session', generation: 'generation', window_seconds: 60,
    counts: { report: 1, milestone: 0, problem: 0, progress: 40, question: 1, rejected: 4, coalesced: 30 },
    pressure: 'limited', policy_version: 'outbound/v1', skill_url: 'https://example.test/reports',
    suggested_policy: { progress_interval_seconds: 120, allowed_kinds: ['report', 'problem'] }, requires_user_confirmation: true };
}
describe('owned session lifecycle', () => {
  test('unconfirmed outcomes bound new work and recover without repeating native prompts', async () => {
    const f = await fixture();
    let calls = 0, loseAck = true;
    const priorAck = f.core.ack;
    f.core.ack = async (input) => {
      await priorAck(input);
      if (loseAck) throw new Error('fixture core applied ACK but reply was lost');
    };
    f.provider.attach({ sessionId: 'native', closed: Promise.resolve(),
      prompt: async () => { calls++; return { stopReason: 'end_turn' }; },
      cancel: async () => undefined, close: async () => undefined });
    try {
      for (let i = 0; i < 256; i++) await f.provider.handle(prompt('original-' + i));
      expect(calls).toBe(256);
      await Promise.all(Array.from({ length: 8 }, (_, i) => f.provider.handle(prompt('overflow-' + i))));
      expect(calls).toBe(256);
      expect(new Set(f.acks.map((ack) => ack.event_id)).size).toBe(256);
      expect(f.acks.some((ack) => ack.event_id.startsWith('overflow-'))).toBe(false);
      await f.provider.handle(prompt('original-0'));
      expect(calls).toBe(256);
      expect(f.warnings.some((warning) => warning.includes('acknowledgement backlog'))).toBe(true);
      loseAck = false;
      await f.provider.handle(prompt('overflow-0'));
      expect(calls).toBe(257);
      await f.provider.handle(prompt('original-1'));
      expect(calls).toBe(257);
      expect(f.acks.filter((ack) => ack.event_id === 'original-1').at(-1)?.state).toBe('accepted');
    } finally { await f.close(); }
  });
  test('foreground remains owned until prior answer cleanup finishes', async () => {
    const f = await fixture();
    const first = deferred<PromptResponse>(), second = deferred<PromptResponse>();
    const started = deferred<void>(), cleanup = deferred<void>(), release = deferred<void>();
    let calls = 0;
    f.provider.attach({ sessionId: 'native', closed: Promise.resolve(),
      prompt: () => { calls++; started.resolve(); return calls === 1 ? first.promise : second.promise; },
      cancel: async () => undefined, close: async () => undefined });
    const priorAck = f.core.ack;
    f.core.ack = async (input) => {
      if (input.event_id === 'answer' && input.state === 'uncertain') { cleanup.resolve(); await release.promise; }
      return priorAck(input);
    };
    const foreground = f.provider.handle(prompt('one'));
    let next: Promise<void> | undefined;
    try {
      await started.promise;
      const permission = f.provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'tool' }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, 1, new AbortController().signal);
      const question = await f.opened.promise;
      await f.provider.handle({ method: 'question.answer', params: { event_id: 'answer', session_key: 'session', generation: 'generation', request_id: question.request_id, option_id: 'p0' } });
      await permission;
      await f.provider.responseSent(1);
      first.resolve({ stopReason: 'end_turn' });
      await cleanup.promise;
      next = f.provider.handle(prompt('two'));
      await Bun.sleep(0);
      expect(calls).toBe(1);
      expect(f.acks.find((ack) => ack.event_id === 'two')?.state).toBe('rejected');
    } finally {
      release.resolve(); first.resolve({ stopReason: 'cancelled' }); second.resolve({ stopReason: 'cancelled' });
      await Promise.allSettled([foreground, ...(next ? [next] : [])]);
      await f.close();
    }
  });
  test.each(['core cleanup', 'native write'] as const)('question cancellation keeps its turn owned while %s is delayed', async (stage) => {
    const f = await fixture();
    const first = deferred<PromptResponse>(), second = deferred<PromptResponse>();
    const started = deferred<void>(), held = deferred<void>(), release = deferred<void>();
    const cancelTargets: number[] = [];
    let calls = 0;
    const priorCancel = f.core.cancelQuestion;
    f.core.cancelQuestion = async (input) => {
      await priorCancel(input);
      if (stage === 'core cleanup') { held.resolve(); await release.promise; }
    };
    f.provider.attach({ sessionId: 'native', closed: Promise.resolve(),
      prompt: () => { calls++; started.resolve(); return calls === 1 ? first.promise : second.promise; },
      cancel: async () => {
        if (stage === 'native write') { held.resolve(); await release.promise; }
        cancelTargets.push(calls);
      },
      close: async () => undefined });
    const foreground = f.provider.handle(prompt('cancel-origin'));
    let permission: Promise<unknown> | undefined, cancellation: Promise<void> | undefined, replay: Promise<void> | undefined, next: Promise<void> | undefined;
    try {
      await started.promise;
      permission = f.provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'tool' }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, 1, new AbortController().signal);
      const question = await f.opened.promise;
      const event = { method: 'session.cancel' as const, params: { event_id: 'cancel', session_key: 'session', generation: 'generation', request_id: question.request_id } };
      cancellation = f.provider.handle(event);
      await held.promise;
      replay = f.provider.handle(event);
      first.resolve({ stopReason: 'cancelled' });
      await Bun.sleep(0);
      next = f.provider.handle(prompt('during-cancel'));
      await Bun.sleep(0);
      expect(calls).toBe(1);
      expect(f.acks.find((ack) => ack.event_id === 'during-cancel')?.state).toBe('rejected');
      release.resolve();
      await Promise.all([foreground, cancellation, replay, next, permission]);
      expect(cancelTargets).toEqual([1]);
      expect(f.acks.filter((ack) => ack.event_id === 'cancel').map((ack) => ack.state)).toEqual(['accepted']);
      next = f.provider.handle(prompt('after-cancel'));
      await Bun.sleep(0);
      expect(calls).toBe(2);
      second.resolve({ stopReason: 'end_turn' });
      await next;
      expect(cancelTargets).toEqual([1]);
    } finally {
      release.resolve(); first.resolve({ stopReason: 'cancelled' }); second.resolve({ stopReason: 'cancelled' });
      await Promise.allSettled([foreground, ...(permission ? [permission] : []), ...(cancellation ? [cancellation] : []), ...(replay ? [replay] : []), ...(next ? [next] : [])]);
      await f.close();
    }
  });
  test('a lost feedback ACK does not poison subsequent staging or its native receipt', async () => {
    const f = await fixture();
    let fail = true;
    const priorAck = f.core.ack;
    f.core.ack = async (input) => {
      if (input.event_id === 'e1' && fail) { fail = false; throw new Error('fixture acknowledgement lost'); }
      return priorAck(input);
    };
    const env = { TG_AGY_OWNED: '1', TG_SESSION: 'session', TG_AGY_GENERATION: 'generation', TG_AGY_FEEDBACK_DIR: f.mailbox.directory };
    try {
      await f.provider.handle({ method: 'policy.feedback', params: feedback('e1') });
      await feedbackHook(JSON.stringify({ hookEventName: 'PreInvocation', conversationId: 'native', invocationNum: 1 }), env);
      await feedbackHook(JSON.stringify({ hookEventName: 'PostInvocation', conversationId: 'native', invocationNum: 1 }), env);
      await f.provider.handle({ method: 'policy.feedback', params: feedback('e2') }).catch(() => undefined);
      await f.provider.handle({ method: 'policy.feedback', params: feedback('e3') });
      expect(JSON.parse(await readFile(join(f.mailbox.directory, 'pending.json'), 'utf8')).eventId).toBe('e3');
      expect(f.acks.find((ack) => ack.event_id === 'e1')?.state).toBe('accepted');
    } finally { await f.close(); }
  });
});
