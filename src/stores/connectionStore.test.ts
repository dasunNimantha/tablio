import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import {
  api,
  SSH_HOST_KEY_MISMATCH_PREFIX,
  type ConnectionConfig,
} from "../lib/tauri";
import {
  requiresReconnect,
  resolveSshPassphrase,
  useConnectionStore,
  wasCancelledByUser,
  withHostKeyMismatchRetry,
} from "./connectionStore";
import { useTabStore, type TabInfo } from "./tabStore";
import { useAlterTableDraftStore } from "./alterTableDraftStore";

function baseConfig(overrides: Partial<ConnectionConfig> = {}): ConnectionConfig {
  return {
    id: "conn-1",
    name: "Test DB",
    db_type: "postgres",
    host: "db.example",
    port: 5432,
    user: "u",
    password: "p",
    database: "appdb",
    color: "#000",
    ssl: false,
    trust_server_cert: false,
    ssh_enabled: false,
    ssh_host: "",
    ssh_port: 22,
    ssh_user: "",
    ssh_password: "",
    ssh_key_path: "",
    ssh_auth_method: "password",
    ssh_prompt_passphrase: false,
    ...overrides,
  };
}

function resetStore() {
  useConnectionStore.setState({
    connections: [],
    activeConnections: new Set(),
    loading: false,
    error: null,
    pendingPassphrasePrompt: null,
    pendingHostKeyMismatch: null,
    schemaVersions: {},
  });
}

describe("requiresReconnect", () => {
  it("ignores display-only fields", () => {
    expect(
      requiresReconnect(baseConfig(), baseConfig({ name: "Renamed", color: "#fff", group: "prod" })),
    ).toBe(false);
  });

  it("treats empty, undefined and null as equal", () => {
    expect(requiresReconnect(baseConfig({ ssh_key_path: "" }), baseConfig({ ssh_key_path: undefined }))).toBe(false);
  });

  it("flags connection-relevant changes", () => {
    expect(requiresReconnect(baseConfig(), baseConfig({ host: "other.example" }))).toBe(true);
    expect(requiresReconnect(baseConfig(), baseConfig({ database: "otherdb" }))).toBe(true);
    expect(requiresReconnect(baseConfig(), baseConfig({ ssh_enabled: true }))).toBe(true);
  });
});

describe("connectionStore.updateConnection — live connections", () => {
  beforeEach(() => {
    resetStore();
    vi.spyOn(api, "saveConnection").mockResolvedValue(undefined);
    vi.spyOn(api, "connect").mockResolvedValue("ok");
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  function seed(active: boolean) {
    useConnectionStore.setState({
      connections: [baseConfig()],
      activeConnections: new Set(active ? ["conn-1"] : []),
    });
  }

  it("reconnects an active connection and invalidates its schema", async () => {
    seed(true);
    const edited = baseConfig({ host: "new.example" });
    await useConnectionStore.getState().updateConnection(edited);
    expect(api.connect).toHaveBeenCalledWith(edited);
    expect(useConnectionStore.getState().schemaVersions["conn-1"]).toBe(1);
    expect(useConnectionStore.getState().activeConnections.has("conn-1")).toBe(true);
  });

  it("does not reconnect for display-only edits", async () => {
    seed(true);
    await useConnectionStore.getState().updateConnection(baseConfig({ group: "prod" }));
    expect(api.connect).not.toHaveBeenCalled();
    expect(useConnectionStore.getState().schemaVersions["conn-1"]).toBeUndefined();
  });

  it("does not connect an inactive connection", async () => {
    seed(false);
    await useConnectionStore.getState().updateConnection(baseConfig({ host: "new.example" }));
    expect(api.connect).not.toHaveBeenCalled();
  });

  it("marks the connection closed and throws when reconnecting fails", async () => {
    seed(true);
    vi.mocked(api.connect).mockRejectedValue(new Error("auth failed"));
    await expect(
      useConnectionStore.getState().updateConnection(baseConfig({ password: "wrong" })),
    ).rejects.toThrow(/Saved, but reconnecting failed: auth failed/);
    expect(useConnectionStore.getState().activeConnections.has("conn-1")).toBe(false);
    expect(useConnectionStore.getState().connections[0].password).toBe("wrong");
  });
});

/**
 * Spin the event loop until `selector` returns a non-null value or the
 * timeout expires. Used to wait for a prompt to appear when the connect
 * helper has more than one microtask hop before raising it (e.g. after
 * the resolveSshPassphrase / withHostKeyMismatchRetry refactor).
 */
async function waitForPending<T>(
  selector: () => T | null,
  timeoutMs = 1000,
): Promise<T> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const v = selector();
    if (v) return v;
    await new Promise((r) => setTimeout(r, 0));
  }
  throw new Error("timed out waiting for pending prompt to be raised");
}

describe("connectionStore.connectTo — SSH passphrase prompt", () => {
  beforeEach(() => {
    resetStore();
    vi.spyOn(api, "connect").mockResolvedValue("ok");
    vi.spyOn(api, "forgetKnownHost").mockResolvedValue(undefined);
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("does NOT raise the prompt when SSH is disabled", async () => {
    const cfg = baseConfig({
      ssh_enabled: false,
      ssh_auth_method: "identityfile",
      ssh_prompt_passphrase: true,
    });
    await useConnectionStore.getState().connectTo(cfg);
    expect(useConnectionStore.getState().pendingPassphrasePrompt).toBeNull();
    expect(api.connect).toHaveBeenCalledTimes(1);
  });

  it("does NOT raise the prompt for ssh-agent auth even with the flag set", async () => {
    const cfg = baseConfig({
      ssh_enabled: true,
      ssh_host: "bastion",
      ssh_auth_method: "agent",
      ssh_prompt_passphrase: true,
    });
    await useConnectionStore.getState().connectTo(cfg);
    expect(useConnectionStore.getState().pendingPassphrasePrompt).toBeNull();
    expect(api.connect).toHaveBeenCalledTimes(1);
  });

  it("surfaces the prompt and threads the entered passphrase into ssh_password", async () => {
    const cfg = baseConfig({
      ssh_enabled: true,
      ssh_host: "bastion",
      ssh_auth_method: "identityfile",
      ssh_key_path: "/keys/id_ed25519",
      ssh_prompt_passphrase: true,
      ssh_password: "",
    });

    const promise = useConnectionStore.getState().connectTo(cfg);
    const pending = await waitForPending(
      () => useConnectionStore.getState().pendingPassphrasePrompt,
    );
    expect(pending.connectionName).toBe("Test DB");
    expect(pending.keyPath).toBe("/keys/id_ed25519");

    pending.resolve("super-secret");
    await promise;

    expect(useConnectionStore.getState().pendingPassphrasePrompt).toBeNull();
    expect(api.connect).toHaveBeenCalledTimes(1);
    const passed = (api.connect as ReturnType<typeof vi.fn>).mock
      .calls[0][0] as ConnectionConfig;
    expect(passed.ssh_password).toBe("super-secret");
    expect(passed.ssh_prompt_passphrase).toBe(false);
    // Original config object must not be mutated.
    expect(cfg.ssh_password).toBe("");
    expect(cfg.ssh_prompt_passphrase).toBe(true);
    expect(useConnectionStore.getState().isConnected("conn-1")).toBe(true);
  });

  it("rejecting the prompt aborts the connect and never calls api.connect", async () => {
    const cfg = baseConfig({
      ssh_enabled: true,
      ssh_host: "bastion",
      ssh_auth_method: "identityfile",
      ssh_key_path: "/keys/id_ed25519",
      ssh_prompt_passphrase: true,
    });

    const promise = useConnectionStore.getState().connectTo(cfg);
    const pending = await waitForPending(
      () => useConnectionStore.getState().pendingPassphrasePrompt,
    );
    pending.reject(new Error("user cancelled"));

    await expect(promise).rejects.toThrow("user cancelled");
    expect(api.connect).not.toHaveBeenCalled();
    expect(useConnectionStore.getState().pendingPassphrasePrompt).toBeNull();
    expect(useConnectionStore.getState().isConnected("conn-1")).toBe(false);
  });
});

describe("connectionStore.connectTo — SSH host-key mismatch", () => {
  const mismatchPayload = {
    host: "bastion.example",
    port: 22,
    fingerprint: "SHA256:newkey",
    knownHostsPath: "/home/u/.tablio/known_hosts",
  };
  const mismatchError = new Error(
    `${SSH_HOST_KEY_MISMATCH_PREFIX}${JSON.stringify(mismatchPayload)}`,
  );

  beforeEach(() => {
    resetStore();
    vi.spyOn(api, "forgetKnownHost").mockResolvedValue(undefined);
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("propagates non-mismatch errors without raising the prompt", async () => {
    vi.spyOn(api, "connect").mockRejectedValueOnce(
      new Error("connection refused"),
    );
    const cfg = baseConfig({ ssh_enabled: true, ssh_host: "bastion" });
    await expect(
      useConnectionStore.getState().connectTo(cfg),
    ).rejects.toThrow("connection refused");
    expect(useConnectionStore.getState().pendingHostKeyMismatch).toBeNull();
    expect(api.forgetKnownHost).not.toHaveBeenCalled();
  });

  it("on Forget & retry: forgets the recorded key and re-invokes api.connect once", async () => {
    const connectMock = vi
      .spyOn(api, "connect")
      .mockRejectedValueOnce(mismatchError)
      .mockResolvedValueOnce("ok");

    const cfg = baseConfig({ ssh_enabled: true, ssh_host: "bastion" });
    const promise = useConnectionStore.getState().connectTo(cfg);
    const pending = await waitForPending(
      () => useConnectionStore.getState().pendingHostKeyMismatch,
    );
    expect(pending.connectionName).toBe("Test DB");
    expect(pending.info).toEqual(mismatchPayload);

    pending.resolve(true);
    await promise;

    expect(api.forgetKnownHost).toHaveBeenCalledExactlyOnceWith(
      mismatchPayload.host,
      mismatchPayload.port,
      mismatchPayload.fingerprint,
    );
    expect(connectMock).toHaveBeenCalledTimes(2);
    expect(useConnectionStore.getState().pendingHostKeyMismatch).toBeNull();
    expect(useConnectionStore.getState().isConnected("conn-1")).toBe(true);
  });

  it("on Cancel: throws the original mismatch error and does NOT forget or retry", async () => {
    const connectMock = vi
      .spyOn(api, "connect")
      .mockRejectedValueOnce(mismatchError);

    const cfg = baseConfig({ ssh_enabled: true, ssh_host: "bastion" });
    const promise = useConnectionStore.getState().connectTo(cfg);
    const pending = await waitForPending(
      () => useConnectionStore.getState().pendingHostKeyMismatch,
    );
    pending.resolve(false);

    await expect(promise).rejects.toBe(mismatchError);
    expect(wasCancelledByUser(mismatchError)).toBe(true);
    expect(api.forgetKnownHost).not.toHaveBeenCalled();
    expect(connectMock).toHaveBeenCalledTimes(1);
    expect(useConnectionStore.getState().pendingHostKeyMismatch).toBeNull();
    expect(useConnectionStore.getState().isConnected("conn-1")).toBe(false);
  });

  it("does NOT retry a second time if the new key also mismatches (retry budget = 1)", async () => {
    const secondMismatch = new Error(
      `${SSH_HOST_KEY_MISMATCH_PREFIX}${JSON.stringify({
        ...mismatchPayload,
        fingerprint: "SHA256:secondkey",
      })}`,
    );
    const connectMock = vi
      .spyOn(api, "connect")
      .mockRejectedValueOnce(mismatchError)
      .mockRejectedValueOnce(secondMismatch);

    const cfg = baseConfig({ ssh_enabled: true, ssh_host: "bastion" });
    const promise = useConnectionStore.getState().connectTo(cfg);
    const pending = await waitForPending(
      () => useConnectionStore.getState().pendingHostKeyMismatch,
    );
    pending.resolve(true);

    await expect(promise).rejects.toBe(secondMismatch);
    expect(connectMock).toHaveBeenCalledTimes(2);
    expect(api.forgetKnownHost).toHaveBeenCalledTimes(1);
  });
});

describe("resolveSshPassphrase", () => {
  beforeEach(() => {
    resetStore();
  });

  it("returns the original config unchanged when SSH is disabled", async () => {
    const cfg = baseConfig({
      ssh_enabled: false,
      ssh_auth_method: "identityfile",
      ssh_prompt_passphrase: true,
      ssh_password: "kept",
    });
    const out = await resolveSshPassphrase(cfg);
    expect(out).toBe(cfg);
    expect(useConnectionStore.getState().pendingPassphrasePrompt).toBeNull();
  });

  it("shows two connections' prompts one after the other", async () => {
    const promptingConfig = (id: string, name: string) =>
      baseConfig({ id, name, ssh_enabled: true, ssh_auth_method: "password", ssh_prompt_passphrase: true });
    const first = resolveSshPassphrase(promptingConfig("a", "First"));
    const second = resolveSshPassphrase(promptingConfig("b", "Second"));
    await vi.waitFor(() => expect(useConnectionStore.getState().pendingPassphrasePrompt?.connectionName).toBe("First"));
    useConnectionStore.getState().pendingPassphrasePrompt!.resolve("one");
    await vi.waitFor(() => expect(useConnectionStore.getState().pendingPassphrasePrompt?.connectionName).toBe("Second"));
    useConnectionStore.getState().pendingPassphrasePrompt!.resolve("two");
    expect((await first).ssh_password).toBe("one");
    expect((await second).ssh_password).toBe("two");
  });

  it("asks for the SSH password when password auth opted into prompting", async () => {
    const cfg = baseConfig({
      ssh_enabled: true,
      ssh_host: "bastion",
      ssh_user: "ops",
      ssh_auth_method: "password",
      ssh_prompt_passphrase: true,
    });
    const promise = resolveSshPassphrase(cfg);
    const pending = await waitForPending(
      () => useConnectionStore.getState().pendingPassphrasePrompt,
    );
    expect(pending.kind).toBe("password");
    expect(pending.sshTarget).toBe("ops@bastion");
    pending.resolve("pw");
    const out = await promise;
    expect(out.ssh_password).toBe("pw");
    expect(out.ssh_prompt_passphrase).toBe(false);
  });

  it("never prompts for ssh-agent auth", async () => {
    const cfg = baseConfig({
      ssh_enabled: true,
      ssh_host: "bastion",
      ssh_auth_method: "agent",
      ssh_prompt_passphrase: true,
    });
    const out = await resolveSshPassphrase(cfg);
    expect(out).toBe(cfg);
    expect(useConnectionStore.getState().pendingPassphrasePrompt).toBeNull();
  });

  it("returns the original config unchanged when prompt-for-passphrase is off", async () => {
    const cfg = baseConfig({
      ssh_enabled: true,
      ssh_host: "bastion",
      ssh_auth_method: "identityfile",
      ssh_prompt_passphrase: false,
      ssh_password: "stored",
    });
    const out = await resolveSshPassphrase(cfg);
    expect(out).toBe(cfg);
    expect(useConnectionStore.getState().pendingPassphrasePrompt).toBeNull();
  });

  it("raises the prompt and returns a fresh config with the entered passphrase", async () => {
    const cfg = baseConfig({
      ssh_enabled: true,
      ssh_host: "bastion",
      ssh_auth_method: "identityfile",
      ssh_key_path: "/keys/id_ed25519",
      ssh_prompt_passphrase: true,
      ssh_password: "",
    });
    const promise = resolveSshPassphrase(cfg);
    const pending = await waitForPending(
      () => useConnectionStore.getState().pendingPassphrasePrompt,
    );
    pending.resolve("entered");
    const out = await promise;
    expect(out).not.toBe(cfg);
    expect(out.ssh_password).toBe("entered");
    expect(out.ssh_prompt_passphrase).toBe(false);
    // Original config object stays untouched.
    expect(cfg.ssh_password).toBe("");
    expect(cfg.ssh_prompt_passphrase).toBe(true);
  });

  it("rejects when the user cancels the prompt", async () => {
    const cfg = baseConfig({
      ssh_enabled: true,
      ssh_host: "bastion",
      ssh_auth_method: "identityfile",
      ssh_key_path: "/keys/id_ed25519",
      ssh_prompt_passphrase: true,
    });
    const promise = resolveSshPassphrase(cfg);
    const pending = await waitForPending(
      () => useConnectionStore.getState().pendingPassphrasePrompt,
    );
    pending.reject(new Error("cancelled"));
    await expect(promise).rejects.toThrow("cancelled");
  });
});

describe("withHostKeyMismatchRetry", () => {
  const mismatchPayload = {
    host: "bastion",
    port: 22,
    fingerprint: "SHA256:fp",
    knownHostsPath: "/known_hosts",
  };
  const mismatchError = new Error(
    `${SSH_HOST_KEY_MISMATCH_PREFIX}${JSON.stringify(mismatchPayload)}`,
  );

  beforeEach(() => {
    resetStore();
    vi.spyOn(api, "forgetKnownHost").mockResolvedValue(undefined);
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("returns the action's value on a clean run without raising any prompt", async () => {
    const action = vi.fn().mockResolvedValue("ok");
    const out = await withHostKeyMismatchRetry("Test DB", action);
    expect(out).toBe("ok");
    expect(action).toHaveBeenCalledTimes(1);
    expect(useConnectionStore.getState().pendingHostKeyMismatch).toBeNull();
    expect(api.forgetKnownHost).not.toHaveBeenCalled();
  });

  it("propagates non-mismatch errors and never raises the prompt", async () => {
    const err = new Error("boom");
    const action = vi.fn().mockRejectedValue(err);
    await expect(
      withHostKeyMismatchRetry("Test DB", action),
    ).rejects.toBe(err);
    expect(action).toHaveBeenCalledTimes(1);
    expect(useConnectionStore.getState().pendingHostKeyMismatch).toBeNull();
    expect(api.forgetKnownHost).not.toHaveBeenCalled();
  });

  it("on Forget & retry: forgets the recorded key and re-runs the action once", async () => {
    const action = vi
      .fn<() => Promise<string>>()
      .mockRejectedValueOnce(mismatchError)
      .mockResolvedValueOnce("retried");
    const promise = withHostKeyMismatchRetry("My Conn", action);
    const pending = await waitForPending(
      () => useConnectionStore.getState().pendingHostKeyMismatch,
    );
    expect(pending.connectionName).toBe("My Conn");
    expect(pending.info).toEqual(mismatchPayload);
    pending.resolve(true);
    const out = await promise;
    expect(out).toBe("retried");
    expect(action).toHaveBeenCalledTimes(2);
    expect(api.forgetKnownHost).toHaveBeenCalledExactlyOnceWith(
      mismatchPayload.host,
      mismatchPayload.port,
      mismatchPayload.fingerprint,
    );
  });

  it("on Cancel: rethrows the original mismatch and does not forget", async () => {
    const action = vi.fn().mockRejectedValueOnce(mismatchError);
    const promise = withHostKeyMismatchRetry("My Conn", action);
    const pending = await waitForPending(
      () => useConnectionStore.getState().pendingHostKeyMismatch,
    );
    pending.resolve(false);
    await expect(promise).rejects.toBe(mismatchError);
    expect(action).toHaveBeenCalledTimes(1);
    expect(api.forgetKnownHost).not.toHaveBeenCalled();
  });
});

describe("connectionStore.removeConnection", () => {
  beforeEach(() => {
    resetStore();
    useTabStore.setState({ tabs: [], activeTabId: null, dirtyTabs: {} });
    vi.spyOn(api, "deleteConnection").mockResolvedValue(undefined);
    vi.spyOn(api, "disconnect").mockResolvedValue(undefined);
  });

  afterEach(() => {
    vi.restoreAllMocks();
  });

  function tab(id: string, connectionId: string): TabInfo {
    return {
      id, type: "table", title: id, connectionId, connectionColor: "#000",
      database: "db", schema: "public", table: "t",
    };
  }

  it("disconnects, forgets the active state and closes the connection's tabs and drafts", async () => {
    useConnectionStore.setState({
      connections: [baseConfig(), baseConfig({ id: "conn-2" })],
      activeConnections: new Set(["conn-1", "conn-2"]),
    });
    useTabStore.getState().openTab(tab("a", "conn-1"));
    useTabStore.getState().openTab(tab("b", "conn-2"));
    useAlterTableDraftStore.getState().setDraft("conn-1:db:public:t", { tableNameLocal: "t" });
    useAlterTableDraftStore.getState().setDraft("conn-2:db:public:t", { tableNameLocal: "t" });

    await useConnectionStore.getState().removeConnection("conn-1");

    expect(api.disconnect).toHaveBeenCalledWith("conn-1");
    const st = useConnectionStore.getState();
    expect(st.connections.map((c) => c.id)).toEqual(["conn-2"]);
    expect(st.activeConnections.has("conn-1")).toBe(false);
    expect(useTabStore.getState().tabs.map((t) => t.id)).toEqual(["b"]);
    expect(useAlterTableDraftStore.getState().getDraft("conn-1:db:public:t")).toBeUndefined();
    expect(useAlterTableDraftStore.getState().getDraft("conn-2:db:public:t")).toBeDefined();
  });

  it("still removes the connection when the backend disconnect fails", async () => {
    vi.mocked(api.disconnect).mockRejectedValue(new Error("not connected"));
    useConnectionStore.setState({ connections: [baseConfig()] });
    await useConnectionStore.getState().removeConnection("conn-1");
    expect(useConnectionStore.getState().connections).toEqual([]);
  });

  it("keeps everything and rejects when deleting the saved config fails", async () => {
    vi.mocked(api.deleteConnection).mockRejectedValue(new Error("io"));
    useConnectionStore.setState({ connections: [baseConfig()], activeConnections: new Set(["conn-1"]) });
    await expect(useConnectionStore.getState().removeConnection("conn-1")).rejects.toThrow("io");
    expect(api.disconnect).not.toHaveBeenCalled();
    expect(useConnectionStore.getState().connections).toHaveLength(1);
    expect(useConnectionStore.getState().error).toContain("io");
  });
});

describe("connectionStore save / disconnect failures propagate", () => {
  beforeEach(() => resetStore());
  afterEach(() => vi.restoreAllMocks());

  it("addConnection rejects and does not add the connection when saving fails", async () => {
    vi.spyOn(api, "saveConnection").mockRejectedValue(new Error("disk full"));
    await expect(useConnectionStore.getState().addConnection(baseConfig())).rejects.toThrow("disk full");
    expect(useConnectionStore.getState().connections).toEqual([]);
  });

  it("updateConnection rejects and keeps the old config when saving fails", async () => {
    vi.spyOn(api, "saveConnection").mockRejectedValue(new Error("keychain locked"));
    useConnectionStore.setState({ connections: [baseConfig()] });
    await expect(
      useConnectionStore.getState().updateConnection(baseConfig({ name: "Renamed" })),
    ).rejects.toThrow("keychain locked");
    expect(useConnectionStore.getState().connections[0].name).toBe("Test DB");
  });

  it("disconnectFrom rejects and keeps the connection active when it fails", async () => {
    vi.spyOn(api, "disconnect").mockRejectedValue(new Error("busy"));
    useConnectionStore.setState({ activeConnections: new Set(["conn-1"]) });
    await expect(useConnectionStore.getState().disconnectFrom("conn-1")).rejects.toThrow("busy");
    expect(useConnectionStore.getState().activeConnections.has("conn-1")).toBe(true);
  });
});

describe("wasCancelledByUser", () => {
  it("recognises a cancelled passphrase prompt", () => {
    expect(wasCancelledByUser(new Error("Passphrase prompt cancelled"))).toBe(true);
    expect(wasCancelledByUser(new Error("connection refused"))).toBe(false);
  });
});

describe("connectionStore.loadConnections — first-load flag", () => {
  afterEach(() => {
    vi.restoreAllMocks();
    useConnectionStore.setState({ connections: [], connectionsLoaded: false, error: null });
  });

  it("is false until the first load finishes, then true", async () => {
    let resolve!: (v: ConnectionConfig[]) => void;
    vi.spyOn(api, "loadConnections").mockReturnValue(new Promise((r) => (resolve = r)));
    useConnectionStore.setState({ connections: [], connectionsLoaded: false });
    const p = useConnectionStore.getState().loadConnections();
    expect(useConnectionStore.getState().connectionsLoaded).toBe(false);
    expect(useConnectionStore.getState().loading).toBe(true);
    resolve([baseConfig()]);
    await p;
    expect(useConnectionStore.getState().connectionsLoaded).toBe(true);
    expect(useConnectionStore.getState().connections).toHaveLength(1);
  });

  it("is also set when loading fails, so the empty state can show", async () => {
    vi.spyOn(api, "loadConnections").mockRejectedValue(new Error("boom"));
    useConnectionStore.setState({ connections: [], connectionsLoaded: false });
    await useConnectionStore.getState().loadConnections();
    expect(useConnectionStore.getState().connectionsLoaded).toBe(true);
    expect(useConnectionStore.getState().error).toContain("boom");
  });
});
