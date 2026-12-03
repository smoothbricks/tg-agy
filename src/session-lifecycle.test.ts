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
async function fixture(sendFinalReport = false) {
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
  const provider = new ProviderSession(core, 'session', 'generation', async (_name, work) => work(), mailbox, 'https://example.test/reports', sendFinalReport, (warning) => warnings.push(warning));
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
  test.each(['turn', 'question'] as const)('%s cancellation resolves every permission and form owned by that turn', async (target) => {
    const f = await fixture();
    const first = deferred<PromptResponse>(), next = deferred<PromptResponse>(), started = deferred<void>();
    const opened: QuestionOpen[] = [], responses: unknown[] = [];
    let prompts = 0, cancellations = 0;
    f.core.question = async (input) => { opened.push(input); return receipt(input.intent_id); };
    f.provider.attach({ sessionId: 'native', closed: Promise.resolve(),
      prompt: () => { prompts++; started.resolve(); return prompts === 1 ? first.promise : next.promise; },
      cancel: async () => { cancellations++; }, close: async () => undefined });
    const foreground = f.provider.handle(prompt('original'));
    const waits: Promise<unknown>[] = [];
    let cancellation: Promise<void> | undefined, later: Promise<void> | undefined;
    try {
      await started.promise;
      for (let index = 0; index < 2; index++) waits.push(f.provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'tool-' + index }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, index + 1, new AbortController().signal).then((value) => { responses.push(value); }));
      waits.push(f.provider.elicitation({ mode: 'form', sessionId: 'native', message: 'Choose a value', requestedSchema: { type: 'object', properties: { title: { type: 'string' } } } }, 3, new AbortController().signal).then((value) => { responses.push(value); }));
      await Bun.sleep(0);
      expect(opened).toHaveLength(3);
      // A native turn may await all client requests before reporting cancellation.
      void Promise.all(waits).then(() => first.resolve({ stopReason: 'cancelled' }));
      const requestId = target === 'turn' ? 'original' : opened[0]!.request_id;
      cancellation = f.provider.handle({ method: 'session.cancel', params: { event_id: 'cancel-all', session_key: 'session', generation: 'generation', request_id: requestId } });
      await Bun.sleep(0);
      expect(responses).toHaveLength(3);
      expect(responses.filter((value) => JSON.stringify(value) === JSON.stringify({ outcome: { outcome: 'cancelled' } }))).toHaveLength(2);
      expect(responses).toContainEqual({ action: 'cancel' });
      await Promise.all([foreground, cancellation, ...waits]);
      expect(cancellations).toBe(1);
      expect(f.cancelled.map((input) => input.request_id).sort()).toEqual(opened.map((input) => input.request_id).sort());
      expect(f.acks.find((ack) => ack.event_id === 'cancel-all')?.state).toBe('accepted');
      later = f.provider.handle(prompt('later'));
      await Bun.sleep(0);
      await f.provider.handle({ method: 'session.cancel', params: { event_id: 'stale-cancel', session_key: 'session', generation: 'generation', request_id: requestId } });
      expect(prompts).toBe(2);
      expect(cancellations).toBe(1);
      expect(f.acks.find((ack) => ack.event_id === 'stale-cancel')?.state).toBe('rejected');
      expect(f.cancelled).toHaveLength(3);
    } finally {
      first.resolve({ stopReason: 'cancelled' }); next.resolve({ stopReason: 'cancelled' });
      await f.close();
      await Promise.allSettled([foreground, ...waits, ...(cancellation ? [cancellation] : []), ...(later ? [later] : [])]);
    }
  });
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
      expect(calls).toBe(247);
      await Promise.all(Array.from({ length: 8 }, (_, i) => f.provider.handle(prompt('overflow-' + i))));
      expect(calls).toBe(247);
      expect(new Set(f.acks.map((ack) => ack.event_id)).size).toBe(247);
      expect(f.acks.some((ack) => ack.event_id.startsWith('overflow-'))).toBe(false);
      await f.provider.handle(prompt('original-0'));
      expect(calls).toBe(247);
      expect(f.warnings.some((warning) => warning.includes('acknowledgement backlog'))).toBe(true);
      loseAck = false;
      await f.provider.handle(prompt('overflow-0'));
      expect(calls).toBe(247);
      await Bun.sleep(0);
      // The core redelivers the same pending ID after saved-outcome recovery.
      await f.provider.handle(prompt('overflow-0'));
      expect(calls).toBe(248);
      await f.provider.handle(prompt('original-1'));
      expect(calls).toBe(248);
      expect(f.acks.filter((ack) => ack.event_id === 'original-1').at(-1)?.state).toBe('accepted');
    } finally { await f.close(); }
  });
  test('ACK pressure reserves bounded admission for active answers and cancellation', async () => {
    const f = await fixture();
    const active = deferred<PromptResponse>(), started = deferred<void>();
    const questions: QuestionOpen[] = [], answers: unknown[] = [];
    let calls = 0, cancellations = 0;
    const priorAck = f.core.ack;
    f.core.ack = async (input) => { await priorAck(input); throw new Error('fixture ACK reply lost'); };
    f.core.question = async (input) => { questions.push(input); return receipt(input.intent_id); };
    f.provider.attach({ sessionId: 'native', closed: Promise.resolve(),
      prompt: async () => { calls++; if (calls < 247) return { stopReason: 'end_turn' }; started.resolve(); return active.promise; },
      cancel: async () => { cancellations++; active.resolve({ stopReason: 'cancelled' }); },
      close: async () => undefined });
    let foreground: Promise<void> | undefined;
    const permissions: Promise<unknown>[] = [];
    try {
      for (let index = 0; index < 246; index++) await f.provider.handle(prompt('prior-' + index));
      foreground = f.provider.handle(prompt('active'));
      await started.promise;
      await f.provider.handle(prompt('active'));
      expect(calls).toBe(247);
      expect(f.acks.some((ack) => ack.event_id === 'active')).toBe(false);
      for (let index = 0; index < 8; index++) permissions.push(f.provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'tool-' + index }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, index + 1, new AbortController().signal).then((answer) => { answers.push(answer); }));
      await Bun.sleep(0);
      expect(questions).toHaveLength(8);
      for (let index = 0; index < 12; index++) {
        await f.provider.handle({ method: 'question.answer', params: { event_id: 'invalid-' + index, session_key: 'session', generation: 'generation', request_id: questions[0]!.request_id, option_id: 'not-an-option' } });
        await f.provider.handle({ method: 'session.cancel', params: { event_id: 'stale-' + index, session_key: 'session', generation: 'generation', request_id: 'old-turn' } });
      }
      for (let index = 0; index < 8; index++) {
        const event = { method: 'question.answer' as const, params: { event_id: 'answer-' + index, session_key: 'session', generation: 'generation', request_id: questions[index]!.request_id, option_id: 'p0' } };
        await Promise.all([f.provider.handle(event), f.provider.handle(event)]);
        await f.provider.responseSent(index + 1);
      }
      await Bun.sleep(0);
      expect(answers).toHaveLength(8);
      expect(answers.every((answer) => JSON.stringify(answer) === JSON.stringify({ outcome: { outcome: 'selected', optionId: 'yes' } }))).toBe(true);
      expect(f.acks.some((ack) => ack.event_id.startsWith('invalid-') || ack.event_id.startsWith('stale-'))).toBe(false);
      expect(f.acks.some((ack) => ack.event_id.startsWith('answer-') && ack.state === 'rejected')).toBe(false);
      const refused = await f.provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'one-too-many' }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, 9, new AbortController().signal);
      expect(refused).toEqual({ outcome: { outcome: 'cancelled' } });
      expect(questions).toHaveLength(8);
      await f.provider.handle({ method: 'session.cancel', params: { event_id: 'cancel', session_key: 'session', generation: 'generation', request_id: 'active' } });
      await foreground;
      expect(cancellations).toBe(1);
      expect(f.acks.find((ack) => ack.event_id === 'cancel')?.state).toBe('accepted');
      expect(new Set(f.acks.map((ack) => ack.event_id)).size).toBe(256);
      expect(calls).toBe(247);
    } finally {
      active.resolve({ stopReason: 'cancelled' });
      if (foreground) await foreground;
      await Promise.allSettled(permissions);
      await f.close();
    }
  });
  test('concurrent prompt and cancellation preserve native write order', async () => {
    const f = await fixture();
    const completion = deferred<PromptResponse>();
    const calls: string[] = [];
    let started = false;
    f.provider.attach({ sessionId: 'native', closed: Promise.resolve(),
      prompt: () => { calls.push('prompt'); started = true; return completion.promise; },
      cancel: async () => { calls.push('cancel'); if (started) completion.resolve({ stopReason: 'cancelled' }); },
      close: async () => undefined });
    const foreground = f.provider.handle(prompt('ordered'));
    const cancellation = f.provider.handle({ method: 'session.cancel', params: { event_id: 'cancel', session_key: 'session', generation: 'generation', request_id: 'ordered' } });
    try {
      await Bun.sleep(0);
      expect(calls).toEqual(['prompt', 'cancel']);
      await Promise.all([foreground, cancellation]);
      expect(f.acks.find((ack) => ack.event_id === 'cancel')?.state).toBe('accepted');
    } finally {
      completion.resolve({ stopReason: 'end_turn' });
      await Promise.allSettled([foreground, cancellation]);
      await f.close();
    }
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
  test('late cancellation cannot escape foreground cleanup', async () => {
    const f = await fixture();
    const first = deferred<PromptResponse>(), second = deferred<PromptResponse>();
    const started = deferred<void>(), ackHeld = deferred<void>(), ackRelease = deferred<void>();
    const cancelHeld = deferred<void>(), cancelRelease = deferred<void>();
    let calls = 0;
    const targets: number[] = [];
    f.provider.attach({ sessionId: 'native', closed: Promise.resolve(),
      prompt: () => { calls++; started.resolve(); return calls === 1 ? first.promise : second.promise; },
      cancel: async () => { cancelHeld.resolve(); await cancelRelease.promise; targets.push(calls); },
      close: async () => undefined });
    const priorAck = f.core.ack;
    f.core.ack = async (input) => {
      if (input.event_id === 'answer' && input.state === 'uncertain') { ackHeld.resolve(); await ackRelease.promise; }
      return priorAck(input);
    };
    const foreground = f.provider.handle(prompt('first'));
    let cancellation: Promise<void> | undefined, next: Promise<void> | undefined;
    try {
      await started.promise;
      const permission = f.provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'tool' }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, 1, new AbortController().signal);
      const question = await f.opened.promise;
      await f.provider.handle({ method: 'question.answer', params: { event_id: 'answer', session_key: 'session', generation: 'generation', request_id: question.request_id, option_id: 'p0' } });
      await permission;
      await f.provider.responseSent(1);
      first.resolve({ stopReason: 'end_turn' });
      await ackHeld.promise;
      cancellation = f.provider.handle({ method: 'session.cancel', params: { event_id: 'late-cancel', session_key: 'session', generation: 'generation', request_id: question.request_id } });
      await cancelHeld.promise;
      ackRelease.resolve();
      await Bun.sleep(0);
      next = f.provider.handle(prompt('next'));
      await Bun.sleep(0);
      expect(calls).toBe(1);
      expect(f.acks.find((ack) => ack.event_id === 'next')?.state).toBe('rejected');
      cancelRelease.resolve();
      await Promise.all([foreground, cancellation, next]);
      expect(targets).toEqual([1]);
      expect(f.acks.find((ack) => ack.event_id === 'late-cancel')?.state).toBe('uncertain');
    } finally {
      ackRelease.resolve(); cancelRelease.resolve(); first.resolve({ stopReason: 'cancelled' }); second.resolve({ stopReason: 'cancelled' });
      await Promise.allSettled([foreground, ...(cancellation ? [cancellation] : []), ...(next ? [next] : [])]);
      await f.close();
    }
  });
  test('native completion closes question admission before final-report delivery', async () => {
    const f = await fixture(true);
    const first = deferred<PromptResponse>(), started = deferred<void>();
    const reportHeld = deferred<void>(), reportRelease = deferred<void>(), openRelease = deferred<void>();
    let opened = 0, originalAnswer: unknown, lateAnswer: unknown;
    f.core.question = async (input) => { opened++; await openRelease.promise; return receipt(input.intent_id); };
    f.core.report = async (input) => { reportHeld.resolve(); await reportRelease.promise; return receipt(input.intent_id); };
    f.provider.attach({ sessionId: 'native', closed: Promise.resolve(), prompt: () => { started.resolve(); return first.promise; }, cancel: async () => undefined, close: async () => undefined });
    const foreground = f.provider.handle(prompt('finishing'));
    const permissions: Promise<unknown>[] = [];
    try {
      await started.promise;
      permissions.push(f.provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'original' }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, 1, new AbortController().signal).then((answer) => { originalAnswer = answer; }));
      await f.provider.update({ sessionId: 'native', update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Completed.' } } });
      first.resolve({ stopReason: 'end_turn' });
      await reportHeld.promise;
      permissions.push(f.provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'late' }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, 2, new AbortController().signal).then((answer) => { lateAnswer = answer; }));
      await Bun.sleep(0);
      expect(opened).toBe(1);
      expect(lateAnswer).toEqual({ outcome: { outcome: 'cancelled' } });
      openRelease.resolve();
      await Bun.sleep(0);
      expect(originalAnswer).toEqual({ outcome: { outcome: 'cancelled' } });
      expect(f.cancelled.map((question) => question.reason)).toContain('native_question_not_waiting');
    } finally {
      openRelease.resolve(); reportRelease.resolve(); first.resolve({ stopReason: 'cancelled' });
      await foreground; await f.close(); await Promise.allSettled(permissions);
    }
  });
  test('closing turn rejects new native questions during held retirement', async () => {
    const f = await fixture();
    const first = deferred<PromptResponse>(), started = deferred<void>();
    const held = deferred<void>(), release = deferred<void>();
    const questions: QuestionOpen[] = [];
    let calls = 0, lateAnswer: unknown;
    f.core.question = async (input) => { questions.push(input); return receipt(input.intent_id); };
    f.core.cancelQuestion = async () => { held.resolve(); await release.promise; };
    f.provider.attach({ sessionId: 'native', closed: Promise.resolve(),
      prompt: async () => { calls++; started.resolve(); return calls === 1 ? first.promise : { stopReason: 'end_turn' }; },
      cancel: async () => undefined, close: async () => undefined });
    const foreground = f.provider.handle(prompt('closing'));
    const permissions: Promise<unknown>[] = [];
    try {
      await started.promise;
      permissions.push(f.provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'original' }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, 1, new AbortController().signal));
      await Bun.sleep(0);
      first.resolve({ stopReason: 'end_turn' });
      await held.promise;
      permissions.push(f.provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'late' }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, 2, new AbortController().signal).then((answer) => { lateAnswer = answer; }));
      await Bun.sleep(0);
      expect(questions).toHaveLength(1);
      expect(lateAnswer).toEqual({ outcome: { outcome: 'cancelled' } });
      release.resolve();
      await foreground;
      await f.provider.handle(prompt('next-turn'));
      expect(calls).toBe(2);
    } finally {
      release.resolve(); first.resolve({ stopReason: 'cancelled' });
      await foreground; await f.close(); await Promise.allSettled(permissions);
    }
  });
  test('closing turn rejects late answers while terminal ACK cleanup is held', async () => {
    const f = await fixture();
    const first = deferred<PromptResponse>(), started = deferred<void>();
    const held = deferred<void>(), release = deferred<void>();
    const questions: QuestionOpen[] = [];
    let lateAnswer: unknown;
    f.core.question = async (input) => { questions.push(input); return receipt(input.intent_id); };
    const priorAck = f.core.ack;
    f.core.ack = async (input) => { if (input.event_id === 'answered' && input.state === 'uncertain') { held.resolve(); await release.promise; } await priorAck(input); };
    f.provider.attach({ sessionId: 'native', closed: Promise.resolve(), prompt: () => { started.resolve(); return first.promise; }, cancel: async () => undefined, close: async () => undefined });
    const foreground = f.provider.handle(prompt('closing'));
    const permissions: Promise<unknown>[] = [];
    try {
      await started.promise;
      for (let index = 0; index < 2; index++) permissions.push(f.provider.permission({ sessionId: 'native', toolCall: { toolCallId: 'tool-' + index }, options: [{ optionId: 'yes', name: 'Yes', kind: 'allow_once' }] }, index + 1, new AbortController().signal).then((answer) => { if (index === 1) lateAnswer = answer; }));
      await Bun.sleep(0);
      await f.provider.handle({ method: 'question.answer', params: { event_id: 'answered', session_key: 'session', generation: 'generation', request_id: questions[0]!.request_id, option_id: 'p0' } });
      await f.provider.responseSent(1);
      first.resolve({ stopReason: 'end_turn' });
      await held.promise;
      await f.provider.handle({ method: 'question.answer', params: { event_id: 'late-answer', session_key: 'session', generation: 'generation', request_id: questions[1]!.request_id, option_id: 'p0' } });
      expect(f.acks.find((ack) => ack.event_id === 'late-answer')?.state).toBe('rejected');
      expect(lateAnswer).toBeUndefined();
      release.resolve();
      await foreground;
      expect(lateAnswer).toEqual({ outcome: { outcome: 'cancelled' } });
    } finally {
      release.resolve(); first.resolve({ stopReason: 'cancelled' });
      await foreground; await f.close(); await Promise.allSettled(permissions);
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
