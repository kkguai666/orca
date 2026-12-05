import { execFileSync } from 'node:child_process'
import { existsSync } from 'node:fs'
import { mkdir, mkdtemp, realpath } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, expect, it, vi } from 'vitest'
import { dispatch } from '../../../src/cli/dispatch/dispatch'
import { RuntimeClient } from '../../../src/cli/runtime/client'
import { RuntimeClientError } from '../../../src/cli/runtime/connection/types'
import { removeTree } from '../../../src/shared/file-write/windows-transient-lock-removal'
import { hostWorktreeTarget } from '../../../src/shared/worktree/host-qualified-identity'
import { composeWorktreeId } from '../../../src/shared/worktree/id'
import { UNSTOPPED_PTY_REMOVAL_PREFIX } from '../../../src/shared/worktree/removal/removal'
import { worktreeWorkspaceKey } from '../../../src/shared/workspace/identity/workspace-scope'
import { deleteLostContact } from '../../../src/main/runtime/workspaces/lifecycle/workspace-lifecycle-commands'
import {
  LiveChildWorkerRemovalRefusalError,
  refuseRemovalWithLiveChildWorkers
} from '../../../src/main/runtime/workspaces/removal/live-child-worker-refusal'
import { readActiveWorkerWorktreeUseRows } from '../../../src/main/runtime/orchestration/db/worker-dispatch/worker-created-worktrees'
import {
  closeTestStores,
  createStore,
  makeRepo,
  testState
} from '../../../src/main/persistence/persistence-test-harness'
import { LocalPtyProvider } from '../../../src/main/providers/local-pty/local-pty-provider'
import { OrcaRuntimeService } from '../../../src/main/runtime/orca-runtime'
import { OrchestrationDb } from '../../../src/main/runtime/orchestration/db/orchestration-db'
import { RpcDispatcher } from '../../../src/main/runtime/rpc/dispatcher'
import { WORKTREE_METHODS } from '../../../src/main/runtime/rpc/methods/workspaces/worktree'
import { installRealWorkerThreadChildProcesses } from '../../../src/main/worker-thread-child-process/worker-thread-child-process-real.test-fixtures'
import { loadWorktreeRemovalRecordsForStore } from '../../../src/main/workspaces/removal/worktree-removal-records-load'
import { closeWorktreeRemovalRecords } from '../../../src/main/workspaces/removal/worktree-removal-table'

installRealWorkerThreadChildProcesses()

afterEach(async () => {
  vi.restoreAllMocks()
  vi.unstubAllEnvs()
  await closeWorktreeRemovalRecords()
  await closeTestStores()
  await removeTree(testState.dir)
})

async function setupRepoFixture() {
  vi.stubEnv('ORCA_TERMINAL_HANDLE', '')
  vi.stubEnv('ORCA_PANE_KEY', '')
  vi.stubEnv('ORCA_SESSION_ID', '')

  testState.dir = await realpath(await mkdtemp(join(tmpdir(), 'orca-stale-dispatch-rm-')))
  const repoPath = join(testState.dir, 'repo')
  await mkdir(repoPath)
  const git = (...args: string[]): void => {
    execFileSync('git', args, { cwd: repoPath, windowsHide: true })
  }
  git('init', '-q')
  git('-c', 'user.name=T', '-c', 'user.email=t@e.invalid', 'commit', '--allow-empty', '-qm', 'seed')

  const store = createStore()
  await loadWorktreeRemovalRecordsForStore(store)
  const repo = makeRepo({ id: 'repo', path: repoPath })
  store.addRepo(repo)

  const db = new OrchestrationDb(':memory:')
  const provider = new LocalPtyProvider()
  const runtime = new OrcaRuntimeService(store, undefined, { getLocalProvider: () => provider })
  runtime.setOrchestrationDb(db)

  const rpc = new RpcDispatcher({ runtime, methods: WORKTREE_METHODS })
  const client = new RuntimeClient(testState.dir, undefined, null, 'test-host', 'orca')
  vi.spyOn(client, 'call').mockImplementation(async (method, params, options) => {
    const status = runtime.getStatus()
    if (method === 'status.get') {
      return {
        id: method,
        ok: true,
        result: status,
        _meta: { runtimeId: runtime.getRuntimeId() }
      }
    }
    const selection = options?.requestSelection
    const request = selection?.paramsForStatus(status) ?? params
    selection?.onDispatch?.()
    const reply = await rpc.dispatch({
      id: method,
      authToken: 'test',
      method,
      params: request
    })
    if (!reply.ok) {
      throw new RuntimeClientError(reply.error.code, reply.error.message, reply.error.data)
    }
    return reply
  })

  const addWorktree = (name: string) => {
    const path = join(testState.dir, name)
    git('worktree', 'add', '-qb', name, path)
    const id = composeWorktreeId(repo.id, path)
    store.setWorktreeMeta(hostWorktreeTarget({ id, hostId: 'local' }), {
      instanceId: name
    })
    return { id, path }
  }

  return { repoPath, store, db, runtime, client, addWorktree }
}

function linkChildWorktree(
  store: ReturnType<typeof createStore>,
  parent: { id: string; instanceId: string },
  child: { id: string; instanceId: string }
) {
  store.setWorktreeLineage(hostWorktreeTarget({ id: child.id, hostId: 'local' }), {
    worktreeId: child.id,
    worktreeInstanceId: child.instanceId,
    parentWorktreeId: parent.id,
    parentWorktreeInstanceId: parent.instanceId,
    origin: 'orchestration',
    capture: { source: 'orchestration-context', confidence: 'explicit' },
    createdAt: 1
  })
}

it('removes a worktree without --force when a stale context-only dispatch record exists', async () => {
  const { repoPath, db, client, addWorktree } = await setupRepoFixture()
  try {
    const target = addWorktree('target')
    db.db
      .prepare(
        `INSERT INTO dispatch_contexts (id, task_id, status, assignee_handle)
         VALUES ('stale-ctx', 'task-stale', 'dispatched', 'stale-terminal')`
      )
      .run()

    const log = vi.spyOn(console, 'log').mockImplementation(() => {})
    await dispatch(['worktree', 'rm'], {
      client,
      cwd: repoPath,
      flags: new Map<string, string | boolean>([
        ['worktree', `id:${target.id}`],
        ['force', false]
      ]),
      json: true
    })

    const output = JSON.parse(String(log.mock.calls.at(-1)?.[0]))
    expect(output.result.removed).toBe(true)
    expect(existsSync(target.path)).toBe(false)
  } finally {
    db.close()
  }
})

it('removes a parent when its child has an unsettled dispatch row whose handle is not live', async () => {
  const { repoPath, store, db, client, addWorktree } = await setupRepoFixture()
  try {
    const parent = addWorktree('parent')
    const child = addWorktree('child')
    linkChildWorktree(
      store,
      { id: parent.id, instanceId: 'parent' },
      { id: child.id, instanceId: 'child' }
    )

    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle)
         VALUES ('stale-worker', 'ready', ?, 'term_dead_handle')`
      )
      .run(child.id)

    const log = vi.spyOn(console, 'log').mockImplementation(() => {})
    await dispatch(['worktree', 'rm'], {
      client,
      cwd: repoPath,
      flags: new Map<string, string | boolean>([
        ['worktree', `id:${parent.id}`],
        ['force', false]
      ]),
      json: true
    })

    const output = JSON.parse(String(log.mock.calls.at(-1)?.[0]))
    expect(output.result.removed).toBe(true)
    expect(existsSync(parent.path)).toBe(false)
  } finally {
    db.close()
  }
})

it('refuses removing a parent even with --force while a child runs a live worker handle', async () => {
  const { repoPath, store, db, runtime, client, addWorktree } = await setupRepoFixture()
  try {
    const parent = addWorktree('parent')
    const child = addWorktree('child')
    linkChildWorktree(
      store,
      { id: parent.id, instanceId: 'parent' },
      { id: child.id, instanceId: 'child' }
    )

    runtime.registerPty('pty-live-child', child.id)
    const listed = await runtime.listTerminals(`id:${child.id}`, 10)
    const liveHandle = listed.terminals[0]?.handle
    expect(liveHandle).toEqual(expect.any(String))

    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle)
         VALUES ('live-worker', 'ready', ?, ?)`
      )
      .run(child.id, liveHandle)

    await expect(
      dispatch(['worktree', 'rm'], {
        client,
        cwd: repoPath,
        flags: new Map<string, string | boolean>([
          ['worktree', `id:${parent.id}`],
          ['force', true]
        ]),
        json: true
      })
    ).rejects.toThrow(
      `Cannot remove parent: a worker is still running in child workspace child (${liveHandle}). Stop the worker or remove the child workspace first.`
    )
    expect(existsSync(parent.path)).toBe(true)

    await runtime.onPtyExit('pty-live-child', 0)
    const log = vi.spyOn(console, 'log').mockImplementation(() => {})
    await dispatch(['worktree', 'rm'], {
      client,
      cwd: repoPath,
      flags: new Map<string, string | boolean>([
        ['worktree', `id:${parent.id}`],
        ['force', false]
      ]),
      json: true
    })
    const output = JSON.parse(String(log.mock.calls.at(-1)?.[0]))
    expect(output.result.removed).toBe(true)
    expect(existsSync(parent.path)).toBe(false)
  } finally {
    db.close()
  }
})

it('refuses removing a parent while a child worker runs in a renderer-adopted window tab', async () => {
  const { repoPath, store, db, runtime, client, addWorktree } = await setupRepoFixture()
  try {
    const parent = addWorktree('adopted-parent')
    const child = addWorktree('adopted-child')
    linkChildWorktree(
      store,
      { id: parent.id, instanceId: 'adopted-parent' },
      { id: child.id, instanceId: 'adopted-child' }
    )

    const tabId = '11111111-1111-4111-8111-111111111111'
    const leafId = '22222222-2222-4222-8222-222222222222'
    runtime.registerPty('pty-adopted-tab', child.id)
    await runtime.syncWindowGraph(1, {
      tabs: [
        {
          tabId,
          worktreeId: child.id,
          title: 'Codex',
          activeLeafId: leafId,
          layout: null
        }
      ],
      leaves: [{ tabId, worktreeId: child.id, leafId, paneRuntimeId: 1, ptyId: 'pty-adopted-tab' }]
    })
    const adoptedHandle = (await runtime.listTerminals(`id:${child.id}`, 10)).terminals[0]?.handle
    expect(adoptedHandle).toEqual(expect.any(String))

    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle)
         VALUES ('adopted-worker', 'ready', ?, ?)`
      )
      .run(child.id, adoptedHandle ?? '')

    await expect(
      dispatch(['worktree', 'rm'], {
        client,
        cwd: repoPath,
        flags: new Map<string, string | boolean>([
          ['worktree', `id:${parent.id}`],
          ['force', true]
        ]),
        json: true
      })
    ).rejects.toThrow(
      `Cannot remove adopted-parent: a worker is still running in child workspace adopted-child (${adoptedHandle}). Stop the worker or remove the child workspace first.`
    )
    expect(existsSync(parent.path)).toBe(true)

    await runtime.onPtyExit('pty-adopted-tab', 0)
    const log = vi.spyOn(console, 'log').mockImplementation(() => {})
    await dispatch(['worktree', 'rm'], {
      client,
      cwd: repoPath,
      flags: new Map<string, string | boolean>([
        ['worktree', `id:${parent.id}`],
        ['force', false]
      ]),
      json: true
    })
    expect(JSON.parse(String(log.mock.calls.at(-1)?.[0])).result.removed).toBe(true)
    expect(existsSync(parent.path)).toBe(false)
  } finally {
    db.close()
  }
})

it('fences live child PTYs by execution host, checks workspace-lineage fallbacks, and classifies refusals definitely', async () => {
  const { repoPath, store, db, runtime, client, addWorktree } = await setupRepoFixture()
  try {
    const parent = addWorktree('parent')
    const child = addWorktree('child')
    linkChildWorktree(
      store,
      { id: parent.id, instanceId: 'parent' },
      { id: child.id, instanceId: 'child' }
    )

    // An SSH twin PTY with the same worktreeId must not block removing the local parent.
    runtime.registerPty('pty-ssh-twin', child.id, 'ssh-box')
    const sshHandle = (await runtime.listTerminals(`id:${child.id}`, 10)).terminals.find(
      (terminal) => terminal.handle
    )?.handle
    expect(sshHandle).toEqual(expect.any(String))
    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle)
         VALUES ('ssh-twin-worker', 'ready', ?, ?)`
      )
      .run(child.id, sshHandle ?? '')

    const log = vi.spyOn(console, 'log').mockImplementation(() => {})
    await dispatch(['worktree', 'rm'], {
      client,
      cwd: repoPath,
      flags: new Map<string, string | boolean>([
        ['worktree', `id:${parent.id}`],
        ['force', false]
      ]),
      json: true
    })
    expect(JSON.parse(String(log.mock.calls.at(-1)?.[0])).result.removed).toBe(true)

    // Workspace-lineage-only child (no worktreeLineage row) still blocks removal while live.
    const fallbackParent = addWorktree('fallback-parent')
    const fallbackChild = addWorktree('fallback-child')
    store.setWorkspaceLineage({
      childWorkspaceKey: worktreeWorkspaceKey(fallbackChild.id),
      childInstanceId: 'fallback-child',
      parentWorkspaceKey: worktreeWorkspaceKey(fallbackParent.id),
      parentInstanceId: null,
      origin: 'orchestration',
      capture: { source: 'orchestration-context', confidence: 'explicit' },
      createdAt: 1
    })
    runtime.registerPty('pty-fallback-child', fallbackChild.id)
    const fallbackHandle = (await runtime.listTerminals(`id:${fallbackChild.id}`, 10)).terminals[0]
      ?.handle
    expect(fallbackHandle).toEqual(expect.any(String))
    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle)
         VALUES ('fallback-worker', 'ready', ?, ?)`
      )
      .run(fallbackChild.id, fallbackHandle ?? '')
    await expect(
      refuseRemovalWithLiveChildWorkers(runtime, store, {
        kind: 'worktree',
        selector: `id:${fallbackParent.id}`,
        hostId: 'local'
      })
    ).rejects.toBeInstanceOf(LiveChildWorkerRemovalRefusalError)

    // Equivalent Windows path casing resolves canonical metadata so stale parent instances are ignored.
    const winParentId = 'repo::C:/Parent'
    const winChildId = 'repo::C:/Child'
    store.setWorktreeMeta(hostWorktreeTarget({ id: winParentId, hostId: 'local' }), {
      instanceId: 'new-parent'
    })
    store.setWorktreeMeta(hostWorktreeTarget({ id: winChildId, hostId: 'local' }), {
      instanceId: 'win-child'
    })
    linkChildWorktree(
      store,
      { id: winParentId, instanceId: 'old-parent' },
      { id: winChildId, instanceId: 'win-child' }
    )
    runtime.registerPty('pty-win-child', winChildId)
    const winHandle = (await runtime.listTerminals(`id:${winChildId}`, 10)).terminals[0]?.handle
    expect(winHandle).toEqual(expect.any(String))
    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle)
         VALUES ('win-worker', 'ready', ?, ?)`
      )
      .run(winChildId, winHandle ?? '')
    await expect(
      refuseRemovalWithLiveChildWorkers(runtime, store, {
        kind: 'worktree',
        selector: 'id:repo::c:/parent',
        hostId: 'local'
      })
    ).resolves.toBeUndefined()

    // Equivalent Windows casing in worker_dispatches still matches canonical lineage and refuses removal.
    const winLiveParent = 'repo::C:/LiveParent'
    const winLiveChild = 'repo::C:/LiveChild'
    store.setWorktreeMeta(hostWorktreeTarget({ id: winLiveParent, hostId: 'local' }), {
      instanceId: 'win-live-parent'
    })
    store.setWorktreeMeta(hostWorktreeTarget({ id: winLiveChild, hostId: 'local' }), {
      instanceId: 'win-live-child'
    })
    linkChildWorktree(
      store,
      { id: winLiveParent, instanceId: 'win-live-parent' },
      { id: winLiveChild, instanceId: 'win-live-child' }
    )
    runtime.registerPty('pty-win-live', winLiveChild)
    const winLiveHandle = (await runtime.listTerminals(`id:${winLiveChild}`, 10)).terminals[0]
      ?.handle
    expect(winLiveHandle).toEqual(expect.any(String))
    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle)
         VALUES ('win-case-worker', 'ready', ?, ?)`
      )
      .run('repo::c:/livechild', winLiveHandle ?? '')
    await expect(
      refuseRemovalWithLiveChildWorkers(runtime, store, {
        kind: 'worktree',
        selector: `id:${winLiveParent}`,
        hostId: 'local'
      })
    ).rejects.toBeInstanceOf(LiveChildWorkerRemovalRefusalError)

    // Approved nested removal checks intermediate nested worktrees too (A -> B -> C where C is live).
    const nestedOuter = addWorktree('nested-outer')
    const nestedMiddle = addWorktree('nested-middle')
    const nestedLeaf = addWorktree('nested-leaf')
    linkChildWorktree(
      store,
      { id: nestedOuter.id, instanceId: 'nested-outer' },
      { id: nestedMiddle.id, instanceId: 'nested-middle' }
    )
    linkChildWorktree(
      store,
      { id: nestedMiddle.id, instanceId: 'nested-middle' },
      { id: nestedLeaf.id, instanceId: 'nested-leaf' }
    )
    runtime.registerPty('pty-nested-leaf', nestedLeaf.id)
    const nestedLeafHandle = (await runtime.listTerminals(`id:${nestedLeaf.id}`, 10)).terminals[0]
      ?.handle
    expect(nestedLeafHandle).toEqual(expect.any(String))
    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle)
         VALUES ('nested-leaf-worker', 'ready', ?, ?)`
      )
      .run(nestedLeaf.id, nestedLeafHandle ?? '')
    await expect(
      refuseRemovalWithLiveChildWorkers(runtime, store, {
        kind: 'worktree',
        selector: `id:${nestedOuter.id}`,
        hostId: 'local',
        approvedNestedWorktrees: [{ path: nestedMiddle.path }]
      })
    ).rejects.toThrow(
      `Cannot remove nested-middle: a worker is still running in child workspace nested-leaf (${nestedLeafHandle}).`
    )

    // Settled rows with large effects payloads are filtered out in SQL before crossing the worker boundary.
    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle, effects)
         VALUES ('settled-worker', 'succeeded', ?, 'term_settled', ?)`
      )
      .run('repo::C:/SettledOnly', 'x'.repeat(2048))
    expect(readActiveWorkerWorktreeUseRows(db, ['repo::C:/SettledOnly'])).toEqual([])

    // User-chosen labels quoting a PTY-stop marker never look like lost contact.
    expect(
      deleteLostContact(
        new LiveChildWorkerRemovalRefusalError(
          `Cannot remove ${UNSTOPPED_PTY_REMOVAL_PREFIX} x: a worker is still running`
        )
      )
    ).toBe(false)
  } finally {
    db.close()
  }
})
