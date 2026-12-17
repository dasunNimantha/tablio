import { create } from "zustand";
import {
  api,
  ConnectionConfig,
  parseSshHostKeyMismatch,
  type SshHostKeyMismatchInfo,
} from "../lib/tauri";
import { useTabStore } from "./tabStore";
import { useAlterTableDraftStore } from "./alterTableDraftStore";

/**
 * In-flight request for the user to enter an SSH key passphrase. The
 * `PassphrasePrompt` component subscribes to this and resolves/rejects
 * the connect call. The passphrase is never persisted.
 */
export interface PendingPassphrasePrompt {
  /** Display name shown in the prompt UI. */
  connectionName: string;
  /** Identity-file path shown in the prompt UI. */
  keyPath: string;
  /** What's being asked for: an identity-file passphrase or the SSH
   *  account password (password auth with "Ask when connecting"). */
  kind?: "passphrase" | "password";
  /** SSH `user@host` shown for password prompts. */
  sshTarget?: string;
  /** Caller resolves with the entered passphrase (empty string is allowed). */
  resolve: (passphrase: string) => void;
  /** Caller rejects to cancel the connect attempt. */
  reject: (reason: Error) => void;
}

/**
 * In-flight host-key-mismatch confirmation. The `HostKeyMismatchPrompt`
 * subscribes to this; "Forget & retry" calls `resolve(true)` so the
 * caller forgets the recorded key and attempts the connect again, while
 * Cancel calls `resolve(false)` to give up.
 */
export interface PendingHostKeyMismatchPrompt {
  connectionName: string;
  info: SshHostKeyMismatchInfo;
  resolve: (forgetAndRetry: boolean) => void;
}

interface ConnectionState {
  connections: ConnectionConfig[];
  activeConnections: Set<string>;
  loading: boolean;
  /** False until the first `loadConnections` finishes (successfully or not). */
  connectionsLoaded: boolean;
  error: string | null;
  pendingPassphrasePrompt: PendingPassphrasePrompt | null;
  pendingHostKeyMismatch: PendingHostKeyMismatchPrompt | null;
  /** Bumped per connection when its cached schema metadata should be re-read. */
  schemaVersions: Record<string, number>;
  /** Bumped per table (see {@link tableDataKey}) when its rows changed
   *  outside the grid, e.g. after an import, so open views re-fetch. */
  tableDataVersions: Record<string, number>;

  loadConnections: () => Promise<void>;
  addConnection: (config: ConnectionConfig) => Promise<void>;
  updateConnection: (config: ConnectionConfig) => Promise<void>;
  removeConnection: (id: string) => Promise<void>;
  connectTo: (config: ConnectionConfig) => Promise<void>;
  disconnectFrom: (id: string) => Promise<void>;
  isConnected: (id: string) => boolean;
  invalidateSchema: (id: string) => void;
  invalidateTableData: (connectionId: string, database: string, schema: string, table: string) => void;
}

export function tableDataKey(connectionId: string, database: string, schema: string, table: string): string {
  return JSON.stringify([connectionId, database, schema, table]);
}

/** Fields that only affect how a connection is displayed; changing them
 *  doesn't require re-opening the live pool. */
const DISPLAY_ONLY_FIELDS = new Set<keyof ConnectionConfig>(["name", "color", "group"]);

const normalizeField = (v: unknown) => (v === undefined || v === "" ? null : v);

export function requiresReconnect(prev: ConnectionConfig, next: ConnectionConfig): boolean {
  const keys = new Set([...Object.keys(prev), ...Object.keys(next)] as (keyof ConnectionConfig)[]);
  for (const key of keys) {
    if (DISPLAY_ONLY_FIELDS.has(key)) continue;
    if (normalizeField(prev[key]) !== normalizeField(next[key])) return true;
  }
  return false;
}

export const useConnectionStore = create<ConnectionState>((set, get) => ({
  connections: [],
  activeConnections: new Set(),
  loading: false,
  connectionsLoaded: false,
  error: null,
  pendingPassphrasePrompt: null,
  pendingHostKeyMismatch: null,
  schemaVersions: {},
  tableDataVersions: {},

  loadConnections: async () => {
    set({ loading: true, error: null });
    try {
      const connections = await api.loadConnections();
      set({ connections, loading: false, connectionsLoaded: true });
    } catch (e) {
      set({ error: String(e), loading: false, connectionsLoaded: true });
    }
  },

  // Save / delete / disconnect failures are recorded *and* rethrown so the
  // caller (dialog, tree action) can tell the user instead of carrying on
  // as if it had worked.
  addConnection: async (config) => {
    try {
      await api.saveConnection(config);
      set((s) => ({ connections: [...s.connections, config] }));
    } catch (e) {
      set({ error: String(e) });
      throw e;
    }
  },

  updateConnection: async (config) => {
    const previous = get().connections.find((c) => c.id === config.id);
    try {
      await api.saveConnection(config);
      set((s) => ({
        connections: s.connections.map((c) => (c.id === config.id ? config : c)),
      }));
    } catch (e) {
      set({ error: String(e) });
      throw e;
    }

    if (!previous || !get().activeConnections.has(config.id)) return;

    if (requiresReconnect(previous, config)) {
      try {
        await get().connectTo(config);
      } catch (e) {
        // The backend drops the old pool before opening the new one, so a
        // failed reconnect leaves the connection closed.
        set((s) => {
          const next = new Set(s.activeConnections);
          next.delete(config.id);
          return { activeConnections: next };
        });
        throw new Error(`Saved, but reconnecting failed: ${e instanceof Error ? e.message : String(e)}`);
      }
      get().invalidateSchema(config.id);
    } else if (previous.color !== config.color) {
      get().invalidateSchema(config.id);
    }
  },

  removeConnection: async (id) => {
    try {
      await api.deleteConnection(id);
    } catch (e) {
      set({ error: String(e) });
      throw e;
    }
    // Close the live pool too. Best effort: the saved config is already
    // gone, and a backend that never opened this pool may reject it.
    try {
      await api.disconnect(id);
    } catch {
      // ignore
    }
    set((s) => {
      const active = new Set(s.activeConnections);
      active.delete(id);
      const { [id]: _removed, ...schemaVersions } = s.schemaVersions;
      return {
        connections: s.connections.filter((c) => c.id !== id),
        activeConnections: active,
        schemaVersions,
      };
    });
    // Tabs and Alter Table drafts of a deleted connection can't be used
    // any more; drop them so they stop polling / erroring.
    const valid = new Set(get().connections.map((c) => c.id));
    useTabStore.getState().pruneStaleConnections(valid);
    useAlterTableDraftStore.getState().pruneStaleConnections(valid);
  },

  connectTo: async (config) => {
    try {
      const effectiveConfig = await resolveSshPassphrase(config);
      await withHostKeyMismatchRetry(config.name, () =>
        api.connect(effectiveConfig),
      );

      set((s) => {
        const next = new Set(s.activeConnections);
        next.add(config.id);
        return { activeConnections: next };
      });
    } catch (e) {
      set({ error: String(e) });
      throw e;
    }
  },

  disconnectFrom: async (id) => {
    try {
      await api.disconnect(id);
      set((s) => {
        const next = new Set(s.activeConnections);
        next.delete(id);
        return { activeConnections: next };
      });
    } catch (e) {
      set({ error: String(e) });
      throw e;
    }
  },

  isConnected: (id) => get().activeConnections.has(id),

  invalidateSchema: (id) =>
    set((s) => ({
      schemaVersions: { ...s.schemaVersions, [id]: (s.schemaVersions[id] ?? 0) + 1 },
    })),

  invalidateTableData: (connectionId, database, schema, table) => {
    const key = tableDataKey(connectionId, database, schema, table);
    set((s) => ({
      tableDataVersions: { ...s.tableDataVersions, [key]: (s.tableDataVersions[key] ?? 0) + 1 },
    }));
  },
}));

/** Connections can open in parallel, but the passphrase and host-key
 *  dialogs each hold one prompt at a time: a second prompt would replace the
 *  first and leave its connect waiting forever. Prompts take turns instead. */
let promptQueue: Promise<unknown> = Promise.resolve();

function oneAtATime<T>(showPrompt: () => Promise<T>): Promise<T> {
  const turn = promptQueue.then(showPrompt, showPrompt);
  promptQueue = turn.catch(() => undefined);
  return turn;
}

/**
 * Surface the passphrase prompt for SSH identity-file connections that
 * opted out of persisting the passphrase, and return a config with the
 * just-entered passphrase injected into `ssh_password` (and the prompt
 * flag cleared so the backend uses the supplied value verbatim).
 *
 * For every other case the original config is returned unchanged.
 *
 * Exported so any caller that initiates an SSH connect — currently
 * `connectTo` and the dialog's "Test Connection" button — can share
 * the same UX without re-implementing the modal lifecycle.
 */
export async function resolveSshPassphrase(
  config: ConnectionConfig,
): Promise<ConnectionConfig> {
  const method = config.ssh_auth_method ?? "password";
  if (!config.ssh_enabled || method === "agent" || !config.ssh_prompt_passphrase) {
    return config;
  }
  const isPassword = method === "password";
  const passphrase = await oneAtATime(() => new Promise<string>((resolve, reject) => {
    useConnectionStore.setState({
      pendingPassphrasePrompt: {
        connectionName: config.name,
        keyPath: isPassword ? "" : config.ssh_key_path ?? "",
        kind: isPassword ? "password" : "passphrase",
        sshTarget: isPassword
          ? `${config.ssh_user || "ssh"}@${config.ssh_host || "bastion"}`
          : undefined,
        resolve: (p) => {
          useConnectionStore.setState({ pendingPassphrasePrompt: null });
          resolve(p);
        },
        reject: (err) => {
          useConnectionStore.setState({ pendingPassphrasePrompt: null });
          reject(err);
        },
      },
    });
  }));
  return {
    ...config,
    ssh_password: passphrase,
    ssh_prompt_passphrase: false,
  };
}

/**
 * Run `action`; if it fails with a structured `ssh_host_key_mismatch`
 * error, surface the prompt and — when the user confirms — forget the
 * recorded key and call `action` exactly once more. Any non-mismatch
 * error or a Cancel decision propagates the original error.
 *
 * Use this around any backend call that can open an SSH session
 * (`api.connect`, `api.testConnection`, `api.backupDatabase`,
 * `api.restoreDatabase`, `api.dumpAndRestore`) so users get a
 * consistent Forget & Retry experience instead of a raw
 * `ssh_host_key_mismatch:{...}` string.
 *
 * `connectionName` is shown to the user in the modal — keep it stable
 * (no IDs) so the message is meaningful.
 */
/** Errors that reached the caller only because the user dismissed a
 *  prompt (host key mismatch "Cancel"). Callers use
 *  {@link wasCancelledByUser} to skip reporting them as failures. */
const cancelledErrors = new Set<unknown>();

export function wasCancelledByUser(err: unknown): boolean {
  if (cancelledErrors.has(err)) return true;
  const msg = err instanceof Error ? err.message : String(err);
  return /prompt cancelled/i.test(msg);
}

export async function withHostKeyMismatchRetry<T>(
  connectionName: string,
  action: () => Promise<T>,
): Promise<T> {
  try {
    return await action();
  } catch (err) {
    const mismatch = parseSshHostKeyMismatch(err);
    if (!mismatch) throw err;
    const forgetAndRetry = await oneAtATime(() => new Promise<boolean>((resolve) => {
      useConnectionStore.setState({
        pendingHostKeyMismatch: {
          connectionName,
          info: mismatch,
          resolve: (decision) => {
            useConnectionStore.setState({ pendingHostKeyMismatch: null });
            resolve(decision);
          },
        },
      });
    }));
    if (!forgetAndRetry) {
      cancelledErrors.add(err);
      throw err;
    }
    await api.forgetKnownHost(
      mismatch.host,
      mismatch.port,
      mismatch.fingerprint,
    );
    return action();
  }
}
