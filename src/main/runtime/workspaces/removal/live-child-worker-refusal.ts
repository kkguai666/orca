import {
  parseExecutionHostId,
  type ExecutionHostId
} from '../../../../shared/execution-host/execution-host'
import {
  folderWorkspaceKey,
  parseWorkspaceKey
} from '../../../../shared/workspace/identity/workspace-scope'
import {
  composeWorktreeId,
  splitWorktreeId,
  worktreeIdentityKey
} from '../../../../shared/worktree/id'
import type { NestedWorktreeRemovalApproval } from '../../../../shared/worktree/removal/nested-removal'
import type { OrcaRuntimeService } from '../../orca-runtime'
import type { RuntimeStore } from '../../construction/runtime-store-contract'
import { orchestrationReader } from '../../orchestration/db/reader-worker/orchestration-reader-client'
import type { ActiveWorkerWorktreeUseRow } from '../../orchestration/db/worker-dispatch/worker-created-worktrees'
import { WORKER_SETTLED_STATES } from '../../orchestration/terminal-authority/release/worker-terminal-ownership'
import {
  ptyFiledIn,
  type RuntimePtyWorktreeRecord
} from '../../terminal/records/runtime-terminal-state-records'
import { parseExactWorktreeIdSelector } from '../catalog/runtime-worktree-selection'
import {
  collectWorkspaceLineageChildren,
  collectWorktreeChildren,
  createWorktreeMetaLookup,
  formatFolderLabel,
  formatWorktreeLabel,
  type DiscoveredChild,
  type WorktreeParentTarget
} from './live-child-worker-lineage'
import { worktreePtyBelongsToHost, type WorktreePtyHostFence } from './worktree-pty-host-fence'

/** Definite refusal for a live child worker; user-chosen workspace labels must not look like lost contact. */
export class LiveChildWorkerRemovalRefusalError extends Error {}

export type LiveChildWorkerRefusalParent =
  | {
      kind: 'worktree'
      selector: string
      hostId?: string
      resolved?: { id: string; path: string; displayName?: string; instanceId?: string }
      approvedNestedWorktrees?: readonly Pick<NestedWorktreeRemovalApproval, 'path'>[]
    }
  | { kind: 'folder'; folderWorkspaceId: string }

type LiveChildWorkerRefusalRuntime = Partial<
  Pick<
    OrcaRuntimeService,
    | 'getExistingOrchestrationDb'
    | 'getTerminalPtyForHandle'
    | 'requireStore'
    | 'showManagedWorktree'
  >
>

function resolveConnectedPtyForHandle(
  runtime: LiveChildWorkerRefusalRuntime,
  handle: string
): RuntimePtyWorktreeRecord | null {
  if (!runtime.getTerminalPtyForHandle) {
    return null
  }
  try {
    const { pty } = runtime.getTerminalPtyForHandle(handle)
    return pty.connected ? pty : null
  } catch {
    return null
  }
}

function ptyMatchesExecutionHost(
  pty: Pick<RuntimePtyWorktreeRecord, 'ptyId' | 'connectionId'>,
  hostId: ExecutionHostId | undefined
): boolean {
  const parsed = parseExecutionHostId(hostId)
  if (!parsed) {
    return true
  }
  const fence: WorktreePtyHostFence =
    parsed.kind === 'runtime'
      ? { resolvedRuntimeEnvironmentId: parsed.environmentId }
      : { resolvedConnectionId: parsed.kind === 'ssh' ? parsed.targetId : null }
  return worktreePtyBelongsToHost(pty.ptyId, pty.connectionId, fence)
}

export function refuseLiveChildWorkers(
  runtime: LiveChildWorkerRefusalRuntime,
  params: {
    worktree: string
    approvedNestedWorktrees?: readonly Pick<NestedWorktreeRemovalApproval, 'path'>[]
  },
  hostId?: string,
  resolved?: { id: string; path: string; displayName?: string; instanceId?: string }
): Promise<void> {
  return refuseRemovalWithLiveChildWorkers(
    runtime,
    typeof runtime.requireStore === 'function' ? runtime.requireStore() : null,
    {
      kind: 'worktree',
      selector: params.worktree,
      hostId,
      resolved,
      approvedNestedWorktrees: params.approvedNestedWorktrees
    }
  )
}

async function resolveWorktreeParent(
  runtime: LiveChildWorkerRefusalRuntime,
  parent: Extract<LiveChildWorkerRefusalParent, { kind: 'worktree' }>,
  hostId: ExecutionHostId | undefined
): Promise<{ id: string; displayName?: string; instanceId?: string } | null> {
  if (parent.resolved) {
    return parent.resolved
  }
  const exact = parseExactWorktreeIdSelector(parent.selector)
  if (exact) {
    return { id: exact.id }
  }
  if (!runtime.showManagedWorktree) {
    return null
  }
  try {
    return await runtime.showManagedWorktree(parent.selector, hostId)
  } catch (error) {
    if (error instanceof Error && error.message === 'selector_not_found') {
      return null
    }
    throw error
  }
}

/** Refuses removing a parent workspace while a direct child still runs a live worker PTY. */
export async function refuseRemovalWithLiveChildWorkers(
  runtime: LiveChildWorkerRefusalRuntime,
  store: RuntimeStore | null,
  parent: LiveChildWorkerRefusalParent
): Promise<void> {
  if (!store) {
    return
  }

  const readMeta = createWorktreeMetaLookup(store)
  const children = new Map<string, DiscoveredChild>()

  if (parent.kind === 'folder') {
    const parentLabel = formatFolderLabel(store, parent.folderWorkspaceId)
    const parentKey = folderWorkspaceKey(parent.folderWorkspaceId)
    collectWorkspaceLineageChildren(
      store,
      readMeta,
      children,
      (edgeParentKey, edgeParentInstanceId) =>
        edgeParentKey === parentKey &&
        !(edgeParentInstanceId && edgeParentInstanceId !== parent.folderWorkspaceId)
          ? parentLabel
          : null,
      undefined
    )
  } else {
    const hostId = parseExecutionHostId(parent.hostId)?.id
    const target = await resolveWorktreeParent(runtime, parent, hostId)
    if (!target) {
      return
    }
    const parentsByKey = new Map<string, WorktreeParentTarget>([
      [
        worktreeIdentityKey(target.id),
        {
          id: target.id,
          instanceId: target.instanceId ?? readMeta(target.id, hostId)?.instanceId,
          label: formatWorktreeLabel(readMeta, target.id, hostId, target.displayName)
        }
      ]
    ])
    const repoId = splitWorktreeId(target.id)?.repoId
    if (repoId && parent.approvedNestedWorktrees) {
      for (const nested of parent.approvedNestedWorktrees) {
        const nestedId = composeWorktreeId(repoId, nested.path)
        const nestedKey = worktreeIdentityKey(nestedId)
        if (!parentsByKey.has(nestedKey)) {
          parentsByKey.set(nestedKey, {
            id: nestedId,
            instanceId: readMeta(nestedId, hostId)?.instanceId,
            label: formatWorktreeLabel(readMeta, nestedId, hostId)
          })
        }
      }
    }
    collectWorktreeChildren(store, readMeta, children, parentsByKey, hostId)
  }

  if (children.size === 0) {
    return
  }

  let rows: ActiveWorkerWorktreeUseRow[]
  try {
    const db = runtime.getExistingOrchestrationDb?.()
    if (!db) {
      return
    }
    rows = await orchestrationReader().read(db, 'workerWorktreeUses', {
      worktreeIds: [...children.values()].map((child) => child.worktreeId)
    })
  } catch (error) {
    console.warn('Workspace removal could not read child worker activity', error)
    return
  }

  for (const row of rows) {
    if (WORKER_SETTLED_STATES.includes(row.state) || !row.terminal_handle) {
      continue
    }
    const child = children.get(worktreeIdentityKey(row.worktree_id))
    const pty = resolveConnectedPtyForHandle(runtime, row.terminal_handle)
    if (
      !child ||
      !pty ||
      !ptyFiledIn(pty.worktreeId, row.worktree_id, 'every') ||
      !ptyMatchesExecutionHost(pty, child.hostId)
    ) {
      continue
    }
    const scope = parseWorkspaceKey(row.worktree_id)
    const childName =
      scope?.type === 'folder'
        ? formatFolderLabel(store, scope.folderWorkspaceId)
        : formatWorktreeLabel(readMeta, row.worktree_id, child.hostId)
    throw new LiveChildWorkerRemovalRefusalError(
      `Cannot remove ${child.parentLabel}: a worker is still running in child workspace ${childName} (${row.terminal_handle}). Stop the worker or remove the child workspace first.`
    )
  }
}
