/**
 * RBAC model.
 *
 * Roles are coarse-grained (ADMIN, OPERATOR, SERVICE, VIEWER) and permissions are
 * explicit strings so that a new endpoint must name the permission it requires.
 * This makes privilege escalation regressions visible in code review.
 */
export const ROLES = ['ADMIN', 'OPERATOR', 'SERVICE', 'VIEWER'] as const;
export type Role = (typeof ROLES)[number];

export const PERMISSIONS = [
  'gateway:routes:read',
  'gateway:routes:write',
  'registry:services:read',
  'registry:services:write',
  'registry:services:delete',
  'discovery:read',
  'workflows:read',
  'workflows:write',
  'workflows:execute',
  'workflows:cancel',
  'executions:read',
  'sagas:read',
  'sagas:compensate',
  'monitoring:read',
  'clients:read',
  'clients:write',
  'audit:read',
  'admin:all',
] as const;
export type Permission = (typeof PERMISSIONS)[number];

const ROLE_PERMISSIONS: Record<Role, ReadonlySet<Permission>> = {
  ADMIN: new Set<Permission>(PERMISSIONS),
  OPERATOR: new Set<Permission>([
    'gateway:routes:read',
    'gateway:routes:write',
    'registry:services:read',
    'registry:services:write',
    'registry:services:delete',
    'discovery:read',
    'workflows:read',
    'workflows:write',
    'workflows:execute',
    'workflows:cancel',
    'executions:read',
    'sagas:read',
    'sagas:compensate',
    'monitoring:read',
    'audit:read',
  ]),
  SERVICE: new Set<Permission>([
    'registry:services:read',
    'registry:services:write',
    'discovery:read',
    'workflows:read',
    'executions:read',
    'sagas:read',
    'monitoring:read',
  ]),
  VIEWER: new Set<Permission>(['gateway:routes:read', 'registry:services:read', 'discovery:read', 'workflows:read', 'executions:read', 'sagas:read', 'monitoring:read']),
};

export function rolePermissions(role: Role): ReadonlySet<Permission> {
  return ROLE_PERMISSIONS[role] ?? new Set<Permission>();
}

export function hasPermission(role: Role, permission: Permission, extraScopes: readonly string[] = []): boolean {
  if (role === 'ADMIN') return true;
  if (extraScopes.includes(permission) || extraScopes.includes('*')) return true;
  return rolePermissions(role).has(permission);
}

export function isRole(value: unknown): value is Role {
  return typeof value === 'string' && (ROLES as readonly string[]).includes(value);
}
