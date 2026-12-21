/**
 * `rm` options for a test's temporary tree. Detached Attempt supervisors may
 * still publish into a Queue's state directory after its daemon stops, so a
 * plain recursive `rm` can fail teardown with ENOTEMPTY; retry instead (#215).
 */
export const REMOVE_TREE = {
  recursive: true,
  force: true,
  maxRetries: 10,
  retryDelay: 50,
} as const;
