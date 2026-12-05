/**
 * Workflow definition contract.
 *
 * Definitions are declarative JSON validated by Zod and then by a graph
 * validator. Nothing in a definition is executable: step inputs are built from
 * a small, total *reference* language (`$.input.x`, `$.steps.y.output.z`) and
 * conditions use a closed predicate grammar. A malicious definition can only
 * select which pre-registered service operation to call — never what code runs.
 */
import { z } from 'zod';

export const STEP_TYPES = ['SERVICE_CALL', 'SAGA', 'PARALLEL', 'CONDITION', 'NOOP'] as const;
export type StepType = (typeof STEP_TYPES)[number];

export const FAILURE_POLICIES = ['FAIL', 'COMPENSATE', 'CONTINUE', 'SKIP_REMAINING'] as const;

const NAME_RE = /^[a-z][a-z0-9-]{1,47}$/;
const pathRe = /^\/[A-Za-z0-9._~\-/{}$]*$/;

export const retryPolicySchema = z.object({
  maxAttempts: z.number().int().min(1).max(6).default(2),
  initialDelayMs: z.number().int().min(10).max(10_000).default(100),
  maxDelayMs: z.number().int().min(10).max(30_000).default(2_000),
  backoffMultiplier: z.number().min(1).max(5).default(2),
  jitter: z.boolean().default(true),
});

/**
 * A reference is either a literal or a pointer into the execution context.
 * Supported roots: `$.input`, `$.context`, `$.steps.<name>.output`,
 * `$.steps.<name>.status`.
 */
export const referenceSchema = z.union([
  z.string(),
  z.number(),
  z.boolean(),
  z.null(),
  z.array(z.union([z.string(), z.number(), z.boolean(), z.null()])),
  z.object({ $ref: z.string().min(4).max(160) }),
]);

export type Reference = z.infer<typeof referenceSchema>;

export const conditionSchema: z.ZodType<unknown> = z.lazy(() =>
  z.union([
    z.object({ all: z.array(conditionSchema).min(1).max(16) }),
    z.object({ any: z.array(conditionSchema).min(1).max(16) }),
    z.object({ not: conditionSchema }),
    z.object({
      ref: z.string().min(4).max(160),
      op: z.enum(['eq', 'ne', 'gt', 'gte', 'lt', 'lte', 'in', 'notIn', 'exists', 'matches']),
      value: z.union([z.string().max(512), z.number(), z.boolean(), z.null()]).optional(),
    }),
  ]),
);

export const compensationSchema = z.object({
  service: z.string().min(2).max(63).regex(/^[a-z][a-z0-9-]{1,62}$/),
  operation: z.string().min(1).max(64).regex(/^[a-z][a-z0-9._-]*$/),
  path: z.string().min(1).max(200).regex(pathRe),
  method: z.enum(['POST', 'PUT', 'PATCH', 'DELETE']).default('POST'),
  input: z.record(z.string(), referenceSchema).optional(),
  timeoutMs: z.number().int().min(50).max(30_000).default(5_000),
  retry: retryPolicySchema.optional(),
  idempotent: z.boolean().default(true),
});

export const stepDefinitionSchema = z.object({
  name: z.string().regex(NAME_RE, 'step names are lowercase kebab-case'),
  type: z.enum(STEP_TYPES).default('SERVICE_CALL'),
  service: z.string().min(2).max(63).regex(/^[a-z][a-z0-9-]{1,62}$/).optional(),
  operation: z.string().min(1).max(64).regex(/^[a-z][a-z0-9._-]*$/).optional(),
  path: z.string().min(1).max(200).regex(pathRe).optional(),
  method: z.enum(['GET', 'POST', 'PUT', 'PATCH', 'DELETE']).default('POST'),
  dependsOn: z.array(z.string().regex(NAME_RE)).max(16).default([]),
  input: z.record(z.string(), referenceSchema).optional(),
  condition: conditionSchema.optional(),
  /**
   * Post-condition on the step output. A service that answers `2xx` with a
   * business rejection (e.g. `{"status":"REJECTED"}`) succeeds at the transport
   * level but must fail the saga. `expect` is evaluated against
   * `$.steps.<name>.output` after a successful call; a false result turns the
   * step into a business failure and triggers compensation.
   */
  expect: conditionSchema.optional(),
  timeoutMs: z.number().int().min(50).max(60_000).default(5_000),
  retry: retryPolicySchema.default({ maxAttempts: 2, initialDelayMs: 100, maxDelayMs: 2_000, backoffMultiplier: 2, jitter: true }),
  compensation: compensationSchema.optional(),
  onFailure: z.enum(FAILURE_POLICIES).default('COMPENSATE'),
  required: z.boolean().default(true),
  /** Marks the step as a saga participant (its compensation is recorded). */
  sagaParticipant: z.boolean().default(false),
});

export const workflowDefinitionSchema = z.object({
  name: z.string().min(3).max(64).regex(/^[a-z][a-z0-9_.-]{2,63}$/),
  version: z.number().int().min(1).max(1000).default(1),
  description: z.string().max(512).optional(),
  timeoutMs: z.number().int().min(100).max(600_000).default(60_000),
  concurrency: z.number().int().min(1).max(16).default(4),
  steps: z.array(stepDefinitionSchema).min(1).max(50),
});

export type WorkflowDefinition = z.infer<typeof workflowDefinitionSchema>;
export type StepDefinition = z.infer<typeof stepDefinitionSchema>;
export type RetryPolicyDefinition = z.infer<typeof retryPolicySchema>;
export type CompensationDefinition = z.infer<typeof compensationSchema>;

export interface DefinitionValidationIssue {
  path: string;
  message: string;
}

export interface DefinitionValidationResult {
  ok: boolean;
  issues: DefinitionValidationIssue[];
  definition?: WorkflowDefinition;
  /** Topological order of step names when the graph is acyclic. */
  order?: string[];
  /** Execution layers: steps in the same layer may run in parallel. */
  layers?: string[][];
}

/**
 * Validates structure, referential integrity and the dependency graph.
 *
 * Cycle detection uses Kahn's algorithm: nodes with no remaining in-degree are
 * emitted layer by layer. If the emitted count is smaller than the node count,
 * the graph contains at least one cycle and the remaining nodes are reported.
 */
export function validateDefinition(raw: unknown): DefinitionValidationResult {
  const parsed = workflowDefinitionSchema.safeParse(raw);
  if (!parsed.success) {
    return {
      ok: false,
      issues: parsed.error.issues.map((issue) => ({ path: issue.path.join('.'), message: issue.message })),
    };
  }

  const definition = parsed.data;
  const issues: DefinitionValidationIssue[] = [];
  const names = new Set<string>();
  const duplicates = new Set<string>();

  for (const step of definition.steps) {
    if (names.has(step.name)) duplicates.add(step.name);
    names.add(step.name);
  }
  for (const duplicate of duplicates) {
    issues.push({ path: `steps.${duplicate}`, message: `duplicate step name "${duplicate}"` });
  }

  for (const step of definition.steps) {
    for (const dependency of step.dependsOn) {
      if (!names.has(dependency)) {
        issues.push({ path: `steps.${step.name}.dependsOn`, message: `unknown dependency "${dependency}"` });
      }
      if (dependency === step.name) {
        issues.push({ path: `steps.${step.name}.dependsOn`, message: 'a step cannot depend on itself' });
      }
    }
    if (step.type === 'SERVICE_CALL') {
      if (!step.service) issues.push({ path: `steps.${step.name}.service`, message: 'SERVICE_CALL steps require a target service' });
      if (!step.path) issues.push({ path: `steps.${step.name}.path`, message: 'SERVICE_CALL steps require a path' });
      if (!step.operation) issues.push({ path: `steps.${step.name}.operation`, message: 'SERVICE_CALL steps require an operation label' });
    }
    if (step.compensation && step.compensation.operation === step.operation && step.compensation.service === step.service) {
      issues.push({
        path: `steps.${step.name}.compensation`,
        message: 'compensation must not invoke the same operation as the step it compensates',
      });
    }
    if (step.type === 'CONDITION' && !step.condition) {
      issues.push({ path: `steps.${step.name}.condition`, message: 'CONDITION steps require a condition expression' });
    }
  }

  if (issues.length > 0) return { ok: false, issues };

  const order = topologicalOrder(definition);
  if (!order) {
    const cycleNodes = findCycleNodes(definition);
    return {
      ok: false,
      issues: [{ path: 'steps', message: `dependency graph contains a cycle involving: ${cycleNodes.join(' -> ')}` }],
    };
  }

  return { ok: true, issues: [], definition, order, layers: topologicalLayers(definition, order) };
}

/** Kahn topological sort; returns null when a cycle exists. */
export function topologicalOrder(definition: WorkflowDefinition): string[] | null {
  const inDegree = new Map<string, number>();
  const dependents = new Map<string, string[]>();

  for (const step of definition.steps) {
    inDegree.set(step.name, step.dependsOn.length);
    for (const dependency of step.dependsOn) {
      const list = dependents.get(dependency) ?? [];
      list.push(step.name);
      dependents.set(dependency, list);
    }
  }

  const queue = [...inDegree.entries()].filter(([, degree]) => degree === 0).map(([name]) => name);
  queue.sort();
  const order: string[] = [];

  while (queue.length > 0) {
    const current = queue.shift() as string;
    order.push(current);
    for (const dependent of dependents.get(current) ?? []) {
      const remaining = (inDegree.get(dependent) ?? 1) - 1;
      inDegree.set(dependent, remaining);
      if (remaining === 0) {
        queue.push(dependent);
        queue.sort();
      }
    }
  }

  return order.length === definition.steps.length ? order : null;
}

/** Groups the topological order into levels that can execute concurrently. */
export function topologicalLayers(definition: WorkflowDefinition, order: string[]): string[][] {
  const depth = new Map<string, number>();
  for (const name of order) {
    const step = definition.steps.find((candidate) => candidate.name === name);
    if (!step) continue;
    const parentDepth = step.dependsOn.length === 0 ? -1 : Math.max(...step.dependsOn.map((dependency) => depth.get(dependency) ?? 0));
    depth.set(name, parentDepth + 1);
  }

  const layers: string[][] = [];
  for (const [name, level] of depth) {
    while (layers.length <= level) layers.push([]);
    (layers[level] as string[]).push(name);
  }
  return layers;
}

/** Returns the nodes that remain after Kahn's algorithm (i.e. in a cycle). */
export function findCycleNodes(definition: WorkflowDefinition): string[] {
  // Kahn's algorithm partially resolves a cyclic graph: whatever it could not
  // emit is guaranteed to be part of (or reachable from) a cycle.
  const inDegree = new Map<string, number>();
  const dependents = new Map<string, string[]>();
  for (const step of definition.steps) {
    inDegree.set(step.name, step.dependsOn.length);
    for (const dependency of step.dependsOn) {
      const list = dependents.get(dependency) ?? [];
      list.push(step.name);
      dependents.set(dependency, list);
    }
  }

  const queue = [...inDegree.entries()].filter(([, degree]) => degree === 0).map(([name]) => name);
  const resolved = new Set<string>();
  while (queue.length > 0) {
    const current = queue.shift() as string;
    resolved.add(current);
    for (const dependent of dependents.get(current) ?? []) {
      const remaining = (inDegree.get(dependent) ?? 1) - 1;
      inDegree.set(dependent, remaining);
      if (remaining === 0) queue.push(dependent);
    }
  }

  return definition.steps.map((step) => step.name).filter((name) => !resolved.has(name));
}

/** Deterministic checksum of a canonical definition, used for version pinning. */
export function definitionChecksum(definition: WorkflowDefinition): string {
  const canonical = JSON.stringify(sortKeys(definition));
  let hash = 0x811c9dc5;
  for (let index = 0; index < canonical.length; index += 1) {
    hash ^= canonical.charCodeAt(index);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash.toString(16).padStart(8, '0');
}

function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value && typeof value === 'object') {
    const entries = Object.entries(value as Record<string, unknown>).sort(([a], [b]) => a.localeCompare(b));
    return Object.fromEntries(entries.map(([key, item]) => [key, sortKeys(item)]));
  }
  return value;
}

// ---------------------------------------------------------------------------
// Reference resolution and condition evaluation (data only, never code)
// ---------------------------------------------------------------------------

export interface ExecutionScope {
  input: Record<string, unknown>;
  context: Record<string, unknown>;
  steps: Record<string, { output: unknown; status: string }>;
}

/** Resolves `$.a.b.c` against the execution scope. Returns undefined if absent. */
export function resolveReferencePath(scope: ExecutionScope, path: string): unknown {
  if (!path.startsWith('$.')) return undefined;
  const segments = path.slice(2).split('.');
  let current: unknown = scope;

  for (const segment of segments) {
    if (current === null || current === undefined) return undefined;
    if (Array.isArray(current)) {
      const index = Number(segment);
      if (!Number.isInteger(index) || index < 0 || index >= current.length) return undefined;
      current = current[index];
      continue;
    }
    if (typeof current !== 'object') return undefined;
    if (!Object.prototype.hasOwnProperty.call(current, segment)) return undefined;
    current = (current as Record<string, unknown>)[segment];
  }
  return current;
}

export function resolveReference(scope: ExecutionScope, reference: Reference): unknown {
  if (reference && typeof reference === 'object' && !Array.isArray(reference) && '$ref' in reference) {
    return resolveReferencePath(scope, (reference as { $ref: string }).$ref);
  }
  return reference;
}

/** Builds a step's request payload by resolving every reference. */
export function buildStepInput(scope: ExecutionScope, template: Record<string, Reference> | undefined): Record<string, unknown> {
  if (!template) return {};
  const result: Record<string, unknown> = {};
  for (const [key, reference] of Object.entries(template)) {
    result[key] = resolveReference(scope, reference);
  }
  return result;
}

export interface ConditionNode {
  all?: unknown[];
  any?: unknown[];
  not?: unknown;
  ref?: string;
  op?: string;
  value?: unknown;
}

/**
 * Evaluates the closed predicate grammar. Unknown operators or malformed nodes
 * evaluate to false rather than throwing, so a bad definition cannot crash the
 * engine mid-execution; validation already rejects malformed definitions.
 */
export function evaluateCondition(scope: ExecutionScope, condition: unknown): boolean {
  if (!condition || typeof condition !== 'object') return false;
  const node = condition as ConditionNode;

  if (Array.isArray(node.all)) return node.all.every((item) => evaluateCondition(scope, item));
  if (Array.isArray(node.any)) return node.any.some((item) => evaluateCondition(scope, item));
  if (node.not !== undefined) return !evaluateCondition(scope, node.not);

  if (typeof node.ref === 'string' && typeof node.op === 'string') {
    const actual = resolveReferencePath(scope, node.ref);
    const expected = node.value;
    switch (node.op) {
      case 'eq':
        return looseEquals(actual, expected);
      case 'ne':
        return !looseEquals(actual, expected);
      case 'gt':
        return typeof actual === 'number' && typeof expected === 'number' && actual > expected;
      case 'gte':
        return typeof actual === 'number' && typeof expected === 'number' && actual >= expected;
      case 'lt':
        return typeof actual === 'number' && typeof expected === 'number' && actual < expected;
      case 'lte':
        return typeof actual === 'number' && typeof expected === 'number' && actual <= expected;
      case 'in':
        return Array.isArray(expected) && expected.some((item) => looseEquals(actual, item));
      case 'notIn':
        return Array.isArray(expected) && !expected.some((item) => looseEquals(actual, item));
      case 'exists':
        return actual !== undefined && actual !== null;
      case 'matches':
        return typeof actual === 'string' && typeof expected === 'string' && safeRegex(expected).test(actual);
      default:
        return false;
    }
  }

  return false;
}

function looseEquals(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a === null || a === undefined || b === null || b === undefined) return false;
  if (typeof a === 'number' && typeof b === 'string') return String(a) === b;
  if (typeof a === 'string' && typeof b === 'number') return a === String(b);
  return false;
}

/** Compiles a user-supplied regex with a length cap to bound backtracking risk. */
function safeRegex(pattern: string): RegExp {
  if (pattern.length > 200) return /$^/;
  try {
    return new RegExp(pattern);
  } catch {
    return /$^/;
  }
}
