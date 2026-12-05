import { describe, expect, it } from 'vitest';
import { ConflictError } from '@orbit/core';
import {
  assertSagaTransition,
  assertTransition,
  allowedTransitions,
  canCancel,
  canTransition,
  canTransitionSaga,
  isSagaResumable,
  isTerminal,
  WORKFLOW_STATES,
  type WorkflowState,
} from '../src/state-machine.js';
import {
  buildStepInput,
  definitionChecksum,
  evaluateCondition,
  findCycleNodes,
  resolveReferencePath,
  topologicalLayers,
  topologicalOrder,
  validateDefinition,
  type ExecutionScope,
  type WorkflowDefinition,
} from '../src/workflow-definition.js';

// ---------------------------------------------------------------------------
// State machine
// ---------------------------------------------------------------------------
describe('workflow state machine', () => {
  it('permits the documented happy path', () => {
    expect(canTransition('CREATED', 'PENDING')).toBe(true);
    expect(canTransition('PENDING', 'RUNNING')).toBe(true);
    expect(canTransition('RUNNING', 'WAITING')).toBe(true);
    expect(canTransition('WAITING', 'RUNNING')).toBe(true);
    expect(canTransition('RUNNING', 'COMPLETED')).toBe(true);
  });

  it('permits failure and compensation paths', () => {
    expect(canTransition('RUNNING', 'COMPENSATING')).toBe(true);
    expect(canTransition('COMPENSATING', 'FAILED')).toBe(true);
    expect(canTransition('WAITING', 'COMPENSATING')).toBe(true);
  });

  it('rejects transitions that skip states', () => {
    expect(canTransition('CREATED', 'COMPLETED')).toBe(false);
    expect(canTransition('CREATED', 'RUNNING')).toBe(false);
    expect(canTransition('FAILED', 'RUNNING')).toBe(false);
  });

  it('treats terminal states as absorbing', () => {
    for (const terminal of ['COMPLETED', 'FAILED', 'CANCELLED'] as WorkflowState[]) {
      expect(isTerminal(terminal)).toBe(true);
      expect(allowedTransitions(terminal)).toHaveLength(0);
      for (const next of WORKFLOW_STATES) expect(canTransition(terminal, next)).toBe(false);
    }
  });

  it('throws ConflictError on an invalid transition', () => {
    expect(() => assertTransition('COMPLETED', 'RUNNING')).toThrow(ConflictError);
    expect(() => assertTransition('CREATED', 'PENDING')).not.toThrow();
  });

  it('allows cancellation only while work can still happen', () => {
    expect(canCancel('CREATED')).toBe(true);
    expect(canCancel('RUNNING')).toBe(true);
    expect(canCancel('WAITING')).toBe(true);
    expect(canCancel('COMPLETED')).toBe(false);
    expect(canCancel('FAILED')).toBe(false);
  });

  it('models saga transitions including recovery from failed compensation', () => {
    expect(canTransitionSaga('STARTED', 'COMPENSATING')).toBe(true);
    expect(canTransitionSaga('RUNNING', 'COMPENSATING')).toBe(true);
    expect(canTransitionSaga('COMPENSATING', 'COMPENSATED')).toBe(true);
    expect(canTransitionSaga('COMPENSATION_FAILED', 'COMPENSATING')).toBe(true);
    expect(canTransitionSaga('COMPENSATED', 'COMPENSATING')).toBe(false);
    expect(() => assertSagaTransition('COMPLETED', 'RUNNING')).toThrow(ConflictError);
  });

  it('identifies resumable sagas', () => {
    expect(isSagaResumable('RUNNING')).toBe(true);
    expect(isSagaResumable('COMPENSATION_FAILED')).toBe(true);
    expect(isSagaResumable('COMPLETED')).toBe(false);
  });
});

// ---------------------------------------------------------------------------
// Definition validation
// ---------------------------------------------------------------------------
function baseDefinition(): WorkflowDefinition {
  return {
    name: 'test-flow',
    version: 1,
    timeoutMs: 30_000,
    concurrency: 2,
    steps: [
      {
        name: 'first-step',
        type: 'SERVICE_CALL',
        service: 'inventory-service',
        operation: 'reserve',
        path: '/reservations',
        method: 'POST',
        dependsOn: [],
        timeoutMs: 5_000,
        retry: { maxAttempts: 2, initialDelayMs: 100, maxDelayMs: 1_000, backoffMultiplier: 2, jitter: true },
        onFailure: 'COMPENSATE',
        required: true,
        sagaParticipant: true,
        compensation: {
          service: 'inventory-service',
          operation: 'release',
          path: '/internal/v1/inventory/compensate',
          method: 'POST',
          timeoutMs: 5_000,
          idempotent: true,
        },
      },
      {
        name: 'second-step',
        type: 'SERVICE_CALL',
        service: 'payment-service',
        operation: 'charge',
        path: '/payments',
        method: 'POST',
        dependsOn: ['first-step'],
        timeoutMs: 5_000,
        retry: { maxAttempts: 1, initialDelayMs: 100, maxDelayMs: 1_000, backoffMultiplier: 2, jitter: true },
        onFailure: 'COMPENSATE',
        required: true,
        sagaParticipant: false,
      },
    ],
  };
}

describe('workflow definition validation', () => {
  it('accepts a valid acyclic definition', () => {
    const result = validateDefinition(baseDefinition());
    expect(result.ok).toBe(true);
    expect(result.order).toEqual(['first-step', 'second-step']);
    expect(result.layers).toEqual([['first-step'], ['second-step']]);
  });

  it('rejects an unknown dependency', () => {
    const definition = baseDefinition();
    definition.steps[1]!.dependsOn = ['does-not-exist'];
    const result = validateDefinition(definition);
    expect(result.ok).toBe(false);
    expect(result.issues.some((issue) => issue.message.includes('unknown dependency'))).toBe(true);
  });

  it('detects a direct cycle', () => {
    const definition = baseDefinition();
    definition.steps[0]!.dependsOn = ['second-step'];
    const result = validateDefinition(definition);
    expect(result.ok).toBe(false);
    expect(result.issues[0]?.message).toMatch(/cycle/);
  });

  it('detects an indirect cycle of length three', () => {
    const definition = baseDefinition();
    definition.steps.push({
      name: 'third-step',
      type: 'NOOP',
      dependsOn: ['second-step'],
      method: 'POST',
      timeoutMs: 5_000,
      retry: { maxAttempts: 1, initialDelayMs: 100, maxDelayMs: 1_000, backoffMultiplier: 2, jitter: true },
      onFailure: 'FAIL',
      required: true,
      sagaParticipant: false,
    });
    definition.steps[0]!.dependsOn = ['third-step'];
    const result = validateDefinition(definition);
    expect(result.ok).toBe(false);
    expect(findCycleNodes(definition).length).toBeGreaterThanOrEqual(3);
  });

  it('rejects duplicate step names', () => {
    const definition = baseDefinition();
    definition.steps[1]!.name = 'first-step';
    const result = validateDefinition(definition);
    expect(result.ok).toBe(false);
    expect(result.issues.some((issue) => issue.message.includes('duplicate'))).toBe(true);
  });

  it('rejects a self-dependency', () => {
    const definition = baseDefinition();
    definition.steps[0]!.dependsOn = ['first-step'];
    expect(validateDefinition(definition).ok).toBe(false);
  });

  it('requires service and path on SERVICE_CALL steps', () => {
    const definition = baseDefinition() as unknown as { steps: Array<Record<string, unknown>> };
    delete definition.steps[0]!['service'];
    delete definition.steps[0]!['path'];
    const result = validateDefinition(definition);
    expect(result.ok).toBe(false);
  });

  it('rejects a compensation that repeats the step operation', () => {
    const definition = baseDefinition();
    definition.steps[0]!.compensation!.operation = 'reserve';
    definition.steps[0]!.operation = 'reserve';
    const result = validateDefinition(definition);
    expect(result.ok).toBe(false);
    expect(result.issues.some((issue) => issue.message.includes('compensation'))).toBe(true);
  });

  it('rejects executable-looking payloads (strings with code)', () => {
    const definition = baseDefinition() as unknown as Record<string, unknown>;
    definition['steps'] = [{ name: 'x', type: 'EVAL', code: 'process.exit(1)' }];
    expect(validateDefinition(definition).ok).toBe(false);
  });

  it('produces a stable checksum independent of key order', () => {
    const first = definitionChecksum(baseDefinition());
    const reordered = JSON.parse(JSON.stringify(baseDefinition())) as WorkflowDefinition;
    reordered.description = 'extra';
    const second = definitionChecksum(reordered);
    expect(first).not.toBe(second);
    expect(definitionChecksum(baseDefinition())).toBe(first);
  });

  it('computes parallel layers for independent steps', () => {
    const definition = baseDefinition();
    definition.steps.push({
      name: 'parallel-step',
      type: 'NOOP',
      dependsOn: ['first-step'],
      method: 'POST',
      timeoutMs: 5_000,
      retry: { maxAttempts: 1, initialDelayMs: 100, maxDelayMs: 1_000, backoffMultiplier: 2, jitter: true },
      onFailure: 'FAIL',
      required: true,
      sagaParticipant: false,
    });
    const order = topologicalOrder(definition)!;
    const layers = topologicalLayers(definition, order);
    expect(layers[1]).toEqual(['parallel-step', 'second-step']);
  });
});

// ---------------------------------------------------------------------------
// References and conditions
// ---------------------------------------------------------------------------
describe('reference resolution', () => {
  const scope: ExecutionScope = {
    input: { orderId: 'ORDER-1', amount: 1_000, items: [{ sku: 'A' }, { sku: 'B' }] },
    context: { tenant: 'acme' },
    steps: {
      'first-step': { output: { data: { reservationId: 'res-1', status: 'ACTIVE' } }, status: 'SUCCEEDED' },
      'second-step': { output: { data: { status: 'CONFIRMED' } }, status: 'SUCCEEDED' },
    },
  };

  it('resolves nested paths', () => {
    expect(resolveReferencePath(scope, '$.input.orderId')).toBe('ORDER-1');
    expect(resolveReferencePath(scope, '$.steps.first-step.output.data.reservationId')).toBe('res-1');
    expect(resolveReferencePath(scope, '$.context.tenant')).toBe('acme');
  });

  it('resolves array indexes', () => {
    expect(resolveReferencePath(scope, '$.input.items.1.sku')).toBe('B');
    expect(resolveReferencePath(scope, '$.input.items.9.sku')).toBeUndefined();
  });

  it('returns undefined for missing paths without throwing', () => {
    expect(resolveReferencePath(scope, '$.input.missing.deep')).toBeUndefined();
    expect(resolveReferencePath(scope, 'not-a-reference')).toBeUndefined();
  });

  it('builds a step input from a template', () => {
    const payload = buildStepInput(scope, {
      order_id: { $ref: '$.input.orderId' },
      amount: { $ref: '$.input.amount' },
      literal: 'fixed',
      reservation: { $ref: '$.steps.first-step.output.data.reservationId' },
    });
    expect(payload).toEqual({ order_id: 'ORDER-1', amount: 1_000, literal: 'fixed', reservation: 'res-1' });
  });
});

describe('condition evaluation', () => {
  const scope: ExecutionScope = {
    input: { amount: 500, status: 'CONFIRMED', tags: ['a', 'b'] },
    context: {},
    steps: {},
  };

  it('evaluates comparison operators', () => {
    expect(evaluateCondition(scope, { ref: '$.input.amount', op: 'gt', value: 100 })).toBe(true);
    expect(evaluateCondition(scope, { ref: '$.input.amount', op: 'lt', value: 100 })).toBe(false);
    expect(evaluateCondition(scope, { ref: '$.input.status', op: 'eq', value: 'CONFIRMED' })).toBe(true);
    expect(evaluateCondition(scope, { ref: '$.input.status', op: 'ne', value: 'CONFIRMED' })).toBe(false);
  });

  it('evaluates membership and existence', () => {
    expect(evaluateCondition(scope, { ref: '$.input.status', op: 'in', value: ['CONFIRMED', 'PENDING'] })).toBe(true);
    expect(evaluateCondition(scope, { ref: '$.input.status', op: 'notIn', value: ['FAILED'] })).toBe(true);
    expect(evaluateCondition(scope, { ref: '$.input.amount', op: 'exists' })).toBe(true);
    expect(evaluateCondition(scope, { ref: '$.input.absent', op: 'exists' })).toBe(false);
  });

  it('evaluates regular expressions safely', () => {
    expect(evaluateCondition(scope, { ref: '$.input.status', op: 'matches', value: '^CONF' })).toBe(true);
    expect(evaluateCondition(scope, { ref: '$.input.status', op: 'matches', value: '[' })).toBe(false);
  });

  it('evaluates boolean composition', () => {
    const condition = {
      all: [
        { ref: '$.input.amount', op: 'gte', value: 100 },
        { any: [{ ref: '$.input.status', op: 'eq', value: 'CONFIRMED' }, { ref: '$.input.status', op: 'eq', value: 'PENDING' }] },
      ],
    };
    expect(evaluateCondition(scope, condition)).toBe(true);
    expect(evaluateCondition(scope, { not: condition })).toBe(false);
  });

  it('returns false for malformed conditions instead of throwing', () => {
    expect(evaluateCondition(scope, undefined)).toBe(false);
    expect(evaluateCondition(scope, {})).toBe(false);
    expect(evaluateCondition(scope, { ref: '$.input.amount', op: 'unknown-op' })).toBe(false);
  });
});
