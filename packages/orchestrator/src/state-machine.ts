/**
 * Explicit workflow state machine.
 *
 * The transition table is the single source of truth: nothing in the engine
 * mutates `status` without calling `assertTransition`, so an invalid state can
 * never be persisted. Terminal states have no outgoing edges.
 *
 *   CREATED ──► PENDING ──► RUNNING ──► WAITING ──► RUNNING
 *                  │           │           │
 *                  │           ├──► COMPENSATING ──► FAILED
 *                  │           ├──► COMPLETED
 *                  │           ├──► FAILED
 *                  │           └──► CANCELLED
 *                  └──► CANCELLED
 */
import { ConflictError } from '@orbit/core';

export const WORKFLOW_STATES = [
  'CREATED',
  'PENDING',
  'RUNNING',
  'WAITING',
  'COMPENSATING',
  'COMPLETED',
  'FAILED',
  'CANCELLED',
] as const;

export type WorkflowState = (typeof WORKFLOW_STATES)[number];

export const TERMINAL_STATES: ReadonlySet<WorkflowState> = new Set(['COMPLETED', 'FAILED', 'CANCELLED']);

const TRANSITIONS: Readonly<Record<WorkflowState, readonly WorkflowState[]>> = {
  CREATED: ['PENDING', 'CANCELLED', 'FAILED'],
  PENDING: ['RUNNING', 'CANCELLED', 'FAILED'],
  RUNNING: ['WAITING', 'COMPENSATING', 'COMPLETED', 'FAILED', 'CANCELLED'],
  WAITING: ['RUNNING', 'COMPENSATING', 'FAILED', 'CANCELLED'],
  COMPENSATING: ['FAILED', 'CANCELLED', 'COMPLETED'],
  COMPLETED: [],
  FAILED: [],
  CANCELLED: [],
};

export function canTransition(from: WorkflowState, to: WorkflowState): boolean {
  return TRANSITIONS[from].includes(to);
}

export function allowedTransitions(from: WorkflowState): readonly WorkflowState[] {
  return TRANSITIONS[from];
}

export function assertTransition(from: WorkflowState, to: WorkflowState): void {
  if (!canTransition(from, to)) {
    throw new ConflictError(`Invalid workflow state transition: ${from} -> ${to}`, 'INVALID_STATE_TRANSITION', {
      from,
      allowed: TRANSITIONS[from],
    });
  }
}

export function isTerminal(state: WorkflowState): boolean {
  return TERMINAL_STATES.has(state);
}

/**
 * Cancellation is cooperative: only states that still have work can be
 * cancelled. A COMPLETED workflow cannot be cancelled retroactively.
 */
export function canCancel(state: WorkflowState): boolean {
  return state === 'CREATED' || state === 'PENDING' || state === 'RUNNING' || state === 'WAITING';
}

// ---------------------------------------------------------------------------
// Saga states
// ---------------------------------------------------------------------------

export const SAGA_STATES = [
  'STARTED',
  'RUNNING',
  'COMPENSATING',
  'COMPENSATED',
  'COMPLETED',
  'FAILED',
  'COMPENSATION_FAILED',
  'CANCELLED',
] as const;

export type SagaState = (typeof SAGA_STATES)[number];

const SAGA_TRANSITIONS: Readonly<Record<SagaState, readonly SagaState[]>> = {
  // A saga can fail before any step is recorded (e.g. the first participant is
  // unreachable), so STARTED may go straight to COMPENSATING.
  STARTED: ['RUNNING', 'COMPENSATING', 'COMPLETED', 'FAILED', 'CANCELLED'],
  RUNNING: ['COMPLETED', 'COMPENSATING', 'FAILED', 'CANCELLED'],
  COMPENSATING: ['COMPENSATED', 'COMPENSATION_FAILED', 'FAILED'],
  COMPENSATED: [],
  COMPLETED: [],
  FAILED: [],
  COMPENSATION_FAILED: ['COMPENSATING'],
  CANCELLED: [],
};

export function canTransitionSaga(from: SagaState, to: SagaState): boolean {
  return SAGA_TRANSITIONS[from].includes(to);
}

export function assertSagaTransition(from: SagaState, to: SagaState): void {
  if (!canTransitionSaga(from, to)) {
    throw new ConflictError(`Invalid saga state transition: ${from} -> ${to}`, 'INVALID_SAGA_STATE_TRANSITION', {
      from,
      allowed: SAGA_TRANSITIONS[from],
    });
  }
}

/** A saga is resumable when it is mid-flight or its compensation failed. */
export function isSagaResumable(state: SagaState): boolean {
  return state === 'STARTED' || state === 'RUNNING' || state === 'COMPENSATING' || state === 'COMPENSATION_FAILED';
}
