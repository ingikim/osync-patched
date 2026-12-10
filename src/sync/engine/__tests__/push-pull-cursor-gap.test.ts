import { describe, expect, it } from "vitest";
import type { Plugin } from "obsidian";

import { VaultKeyCryptoService } from "../../core/crypto-service";
import type { ListEntryStatesResponse, RemoteEntryState } from "../../remote/changes";
import type { SyncBlobClient } from "../../remote/blob-client";
import type { SyncPullClient } from "../../remote/pull-client";
import type {
  CommitMutationBatchResult,
  CommitMutationPayload,
  SyncRealtimeSession,
} from "../../remote/realtime-client";
import { createDexieSyncStore } from "../../store/dexie";
import type { SyncStore } from "../../store/store";
import { createInitializedTestSyncStore } from "../../../test-support/test-plugin";
import { SyncEventRecorder } from "../event-recorder";
import type { PullConflictEvent } from "../pull-entry-state-applier";
import { SyncPullService } from "../pull-service";
import type { PushConflictEvent } from "../push-mutation-committer";
import { advanceCursorThroughOwnCommits, SyncPushService } from "../push-service";
import {
  createToken,
  createVaultAdapter,
  ignoreProgress,
  TEST_VAULT_KEY,
} from "./pull-service/helpers";

/**
 * Regression: push used to set the pull cursor to max(cursor, accepted.cursor).
 * accepted.cursor is the vault-global seq of OUR commit, so when another
 * device had committed in between (seqs N+1..N+k this device had not pulled),
 * the cursor jumped past them and the next pull (sinceCursor = new cursor)
 * never listed them again — those notes never arrived on this device.
 */

describe("advanceCursorThroughOwnCommits", () => {
  it("advances through an unbroken run of own commits", () => {
    expect(advanceCursorThroughOwnCommits(10, [11, 12, 13])).toEqual({
      cursor: 13,
      gap: false,
    });
    expect(advanceCursorThroughOwnCommits(10, [13, 11, 12])).toEqual({
      cursor: 13,
      gap: false,
    });
  });

  it("stops before the first seq it did not commit itself", () => {
    // Another device committed 11..13; our commit got 14.
    expect(advanceCursorThroughOwnCommits(10, [14])).toEqual({
      cursor: 10,
      gap: true,
    });
    // Ours: 11, 12, 15 — 13..14 belong to someone else.
    expect(advanceCursorThroughOwnCommits(10, [11, 15, 12])).toEqual({
      cursor: 12,
      gap: true,
    });
  });

  it("ignores seqs at or below the cursor (idempotent replays)", () => {
    expect(advanceCursorThroughOwnCommits(10, [7, 10])).toEqual({
      cursor: 10,
      gap: false,
    });
    expect(advanceCursorThroughOwnCommits(10, [])).toEqual({
      cursor: 10,
      gap: false,
    });
  });
});

type StoreKind = "memory" | "dexie";

describe.each<StoreKind>(["memory", "dexie"])(
  "push/pull cursor gap across two devices (%s store)",
  (storeKind) => {
    it("device A still receives B's commits N+1..N+3 after pushing its own edit at N+4", async () => {
      const server = new FakeSyncServer();
      const deviceA = await createDevice("A", server, storeKind);
      const deviceB = await createDevice("B", server, storeKind);

      // Both devices start from the same synced note.
      await deviceB.write("Daily/base.md", "base v1");
      await deviceB.push();
      await deviceA.pull();
      const n = await deviceA.store.getCursor();
      expect(n).toBe(server.seq);
      expect(deviceA.vault.text("Daily/base.md")).toBe("base v1");

      // B commits three notes A has not pulled (N+1..N+3).
      await deviceB.write("Inbox/one.md", "one");
      await deviceB.write("Inbox/two.md", "two");
      await deviceB.write("Inbox/three.md", "three");
      await deviceB.push();
      expect(server.seq).toBe(n + 3);

      // A, still at cursor N, pushes a local edit -> accepted at N+4.
      await deviceA.write("Daily/base.md", "base v2 from A");
      const pushResult = await deviceA.push();
      expect(pushResult.mutationsPushed).toBe(1);
      expect(server.seq).toBe(n + 4);
      // The cursor must not jump past B's commits, and a pull is requested
      // because the server never sends cursor_advanced to the committer.
      expect(await deviceA.store.getCursor()).toBe(n);
      expect(pushResult.shouldPullAfterPush).toBe(true);

      deviceA.downloads.length = 0;
      await deviceA.pull();

      expect(deviceA.vault.text("Inbox/one.md")).toBe("one");
      expect(deviceA.vault.text("Inbox/two.md")).toBe("two");
      expect(deviceA.vault.text("Inbox/three.md")).toBe("three");
      expect(await deviceA.store.getCursor()).toBe(n + 4);
      // Own echo (base.md @ N+4) is a no-op: not downloaded, not rewritten.
      expect(deviceA.downloads).toHaveLength(3);
      expect(deviceA.vault.text("Daily/base.md")).toBe("base v2 from A");
      expect(deviceA.conflicts).toEqual([]);
      expect(await deviceA.store.listDirtyEntries()).toEqual([]);

      // And B gets A's edit as usual.
      await deviceB.pull();
      expect(deviceB.vault.text("Daily/base.md")).toBe("base v2 from A");
    });

    it("contiguous own commits still advance the cursor without an extra pull", async () => {
      const server = new FakeSyncServer();
      const deviceA = await createDevice("A", server, storeKind);

      await deviceA.write("a.md", "a");
      await deviceA.write("b.md", "b");
      const result = await deviceA.push();

      expect(result.mutationsPushed).toBe(2);
      expect(result.shouldPullAfterPush).toBe(false);
      expect(await deviceA.store.getCursor()).toBe(server.seq);
    });

    it("an own echo does not turn a newer local edit into a conflict", async () => {
      const server = new FakeSyncServer();
      const deviceA = await createDevice("A", server, storeKind);
      const deviceB = await createDevice("B", server, storeKind);

      await deviceB.write("Notes/shared.md", "v1");
      await deviceB.push();
      await deviceA.pull();

      await deviceB.write("Notes/from-b.md", "from b");
      await deviceB.push();

      await deviceA.write("Notes/shared.md", "v2 from A");
      await deviceA.push();
      // User keeps typing before the follow-up pull runs.
      await deviceA.write("Notes/shared.md", "v3 from A (still typing)");

      deviceA.downloads.length = 0;
      await deviceA.pull();

      expect(deviceA.vault.text("Notes/from-b.md")).toBe("from b");
      expect(deviceA.vault.text("Notes/shared.md")).toBe("v3 from A (still typing)");
      expect(deviceA.conflicts).toEqual([]);
      expect([...deviceA.vault.files.keys()].filter((path) => path.includes("conflict"))).toEqual([]);
      const dirty = await deviceA.store.listDirtyEntries();
      expect(dirty).toHaveLength(1);

      // The pending edit is still based on the echoed revision and pushes cleanly.
      const result = await deviceA.push();
      expect(result.mutationsPushed).toBe(1);
      expect(result.mutationsRequeued).toBe(0);
      expect(await deviceA.store.getCursor()).toBe(server.seq);
      await deviceB.pull();
      expect(deviceB.vault.text("Notes/shared.md")).toBe("v3 from A (still typing)");
    });

    it("a delete echo does not remove a new file at the same path", async () => {
      const server = new FakeSyncServer();
      const deviceA = await createDevice("A", server, storeKind);
      const deviceB = await createDevice("B", server, storeKind);

      await deviceB.write("Notes/old.md", "old");
      await deviceB.push();
      await deviceA.pull();

      await deviceB.write("Notes/from-b.md", "from b");
      await deviceB.push();

      await deviceA.remove("Notes/old.md");
      await deviceA.push();
      // A new file lands at the freed path before its vault event is recorded.
      await deviceA.vault.writeText("Notes/old.md", "brand new, unrelated");

      await deviceA.pull();

      expect(deviceA.vault.text("Notes/from-b.md")).toBe("from b");
      expect(deviceA.vault.text("Notes/old.md")).toBe("brand new, unrelated");
      expect(await deviceA.store.getCursor()).toBe(server.seq);
    });

    it("still re-applies known revisions after local state is wiped (restore)", async () => {
      const server = new FakeSyncServer();
      const deviceA = await createDevice("A", server, storeKind);

      await deviceA.write("Notes/keep.md", "keep me");
      await deviceA.push();
      expect(await deviceA.store.getCursor()).toBe(server.seq);

      // Same steps as SyncEngine.wipeLocalEntriesForRestore.
      for (const local of await deviceA.store.listLocalStates()) {
        await deviceA.store.clearLocalState(local.entryId);
      }
      await deviceA.store.setCursor(0);
      await deviceA.vault.remove("Notes/keep.md");

      await deviceA.pull();

      expect(deviceA.vault.text("Notes/keep.md")).toBe("keep me");
    });
  },
);

// ---------------------------------------------------------------------------
// Test doubles

type ServerEntry = RemoteEntryState & { entryType: "file" | "folder" };

/** Minimal in-memory stand-in for the osync coordinator (state-based pull). */
class FakeSyncServer {
  seq = 0;
  readonly entries = new Map<string, ServerEntry>();
  readonly blobs = new Map<string, Uint8Array>();

  commit(mutations: CommitMutationPayload[]): {
    cursor: number;
    results: CommitMutationBatchResult[];
  } {
    const results: CommitMutationBatchResult[] = [];
    for (const mutation of mutations) {
      const current = this.entries.get(mutation.entryId);
      const currentRevision = current?.revision ?? 0;
      if (mutation.baseRevision !== currentRevision) {
        results.push({
          status: "rejected",
          mutationId: mutation.mutationId,
          entryId: mutation.entryId,
          code: "stale_revision",
          message: `expected base revision ${currentRevision}`,
          expectedBaseRevision: currentRevision,
          receivedBaseRevision: mutation.baseRevision,
        });
        continue;
      }
      this.seq += 1;
      const revision = currentRevision + 1;
      this.entries.set(mutation.entryId, {
        entryId: mutation.entryId,
        revision,
        blobId: mutation.op === "delete" ? null : mutation.blobId,
        encryptedMetadata: mutation.encryptedMetadata,
        deleted: mutation.op === "delete",
        updatedSeq: this.seq,
        updatedAt: this.seq,
        entryType: mutation.entryType ?? "file",
      });
      results.push({
        status: "accepted",
        mutationId: mutation.mutationId,
        cursor: this.seq,
        entryId: mutation.entryId,
        revision,
      });
    }
    return { cursor: this.seq, results };
  }

  listEntryStates(input: {
    sinceCursor: number;
    targetCursor: number | null;
    after: { updatedSeq: number; entryId: string } | null;
    limit: number;
  }): ListEntryStatesResponse {
    const target = input.targetCursor ?? this.seq;
    const inRange = [...this.entries.values()]
      .filter((entry) => entry.updatedSeq > input.sinceCursor && entry.updatedSeq <= target)
      .sort((left, right) =>
        left.updatedSeq !== right.updatedSeq
          ? left.updatedSeq - right.updatedSeq
          : left.entryId.localeCompare(right.entryId),
      );
    const after = input.after;
    const remaining = after
      ? inRange.filter(
          (entry) =>
            entry.updatedSeq > after.updatedSeq ||
            (entry.updatedSeq === after.updatedSeq && entry.entryId > after.entryId),
        )
      : inRange;
    const page = remaining.slice(0, input.limit);
    const hasMore = remaining.length > page.length;
    const last = page[page.length - 1];
    return {
      targetCursor: target,
      totalEntries: inRange.length,
      hasMore,
      nextAfter: hasMore && last ? { updatedSeq: last.updatedSeq, entryId: last.entryId } : null,
      entries: page.map((entry) => ({ ...entry })),
    };
  }

  session(): SyncRealtimeSession {
    return {
      serverCursor: this.seq,
      storageUsedBytes: 0,
      storageLimitBytes: 100_000_000,
      maxFileSizeBytes: 3_000_000,
      watchStorageStatus() {},
      unwatchStorageStatus() {},
      listEntryStates: async (input) => this.listEntryStates(input),
      async listEntryVersions() {
        throw new Error("not used");
      },
      async restoreEntryVersion() {
        throw new Error("not used");
      },
      async ackCursor() {},
      async commitMutation() {
        throw new Error("push uses commitMutations");
      },
      commitMutations: async (mutations) => this.commit(mutations),
      close() {},
    };
  }
}

async function createDevice(name: string, server: FakeSyncServer, storeKind: StoreKind) {
  const store = await createStore(storeKind);
  const vault = createVaultAdapter();
  const crypto = new VaultKeyCryptoService(() => TEST_VAULT_KEY);
  const downloads: string[] = [];
  const conflicts: Array<PullConflictEvent | PushConflictEvent> = [];
  const session = server.session();
  const recorder = new SyncEventRecorder({ getSyncStore: () => store, crypto });
  const blobClient = {
    async uploadBlob(
      _apiBaseUrl: string,
      _syncToken: string,
      _vaultId: string,
      blobId: string,
      bytes: Uint8Array,
    ): Promise<void> {
      server.blobs.set(blobId, bytes);
    },
  } as unknown as SyncBlobClient;
  const pullClient = {
    async downloadBlob(
      _apiBaseUrl: string,
      _syncToken: string,
      _vaultId: string,
      blobId: string,
    ): Promise<Uint8Array> {
      downloads.push(blobId);
      const bytes = server.blobs.get(blobId);
      if (!bytes) {
        throw new Error(`device ${name}: missing blob ${blobId}`);
      }
      return bytes;
    },
  } as unknown as SyncPullClient;
  const pushService = new SyncPushService({
    getApiBaseUrl: () => "http://127.0.0.1:8787",
    getSyncToken: async () => createToken(),
    getSyncStore: () => store,
    crypto,
    fileReader: vault,
    conflictFileWriter: vault,
    blobClient,
    onProgress: ignoreProgress,
    onConflict: (event) => conflicts.push(event),
  });
  const pullService = new SyncPullService({
    getApiBaseUrl: () => "http://127.0.0.1:8787",
    getSyncToken: async () => createToken(),
    getSyncStore: () => store,
    crypto,
    vaultAdapter: vault,
    pullClient,
    onProgress: ignoreProgress,
    onConflict: (event) => conflicts.push(event),
  });

  return {
    store,
    vault,
    downloads,
    conflicts,
    async write(path: string, text: string): Promise<void> {
      await vault.writeText(path, text);
      await recorder.recordUpsert(path, new TextEncoder().encode(text));
    },
    async remove(path: string): Promise<void> {
      await vault.remove(path);
      await recorder.recordDelete(path);
    },
    push: async () => await pushService.pushPendingMutations(session),
    pull: async () => await pullService.pullOnce(session),
  };
}

async function createStore(kind: StoreKind): Promise<SyncStore> {
  if (kind === "memory") {
    return await createInitializedTestSyncStore();
  }
  const store = await createDexieSyncStore(createDexiePlugin());
  await store.writeSyncConnection({
    localVaultId: await store.readLocalVaultId(),
    remoteVaultId: "vault-1",
    lastPulledCursor: 0,
  });
  return store;
}

function createDexiePlugin(): Plugin {
  const localStorageValues = new Map<string, unknown>();
  return {
    manifest: { dir: ".obsidian/plugins/osync" },
    app: {
      loadLocalStorage(key: string): unknown | null {
        return localStorageValues.get(key) ?? null;
      },
      saveLocalStorage(key: string, value: unknown | null): void {
        if (value === null) {
          localStorageValues.delete(key);
          return;
        }
        localStorageValues.set(key, value);
      },
    },
    async loadData(): Promise<unknown> {
      return null;
    },
    async saveData(): Promise<void> {},
  } as unknown as Plugin;
}
