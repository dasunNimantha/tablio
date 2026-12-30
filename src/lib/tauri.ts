import { invoke as tauriInvoke } from "@tauri-apps/api/core";
import * as mock from "./mockData";

const isTauri = !!(window as any).__TAURI_INTERNALS__;

async function invoke<T>(cmd: string, args?: Record<string, unknown> | Uint8Array): Promise<T> {
  // A Uint8Array is sent as a raw IPC body (the mock ignores it).
  if (isTauri) return tauriInvoke<T>(cmd, args as Parameters<typeof tauriInvoke>[1]);
  return mockInvoke<T>(cmd, args instanceof Uint8Array ? undefined : args);
}

/** Message the backend's cancelled console runs reject with. */
export const QUERY_CANCELLED_MESSAGE = "Query cancelled";

/**
 * Mock runs that are still "executing", keyed by request id, so the
 * mock `cancel_execution` can end them the way the backend does.
 */
const mockRunning = new Map<string, () => void>();
const mockEarlyCancels = new Set<string>();

/** A mock query that only ends when cancelled (or after 30 s). */
const MOCK_SLOW_QUERY = /\b(pg_sleep|sleep|waitfor)\b/i;

function mockSlowQuery<T>(requestId: string | undefined, result: T): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    if (requestId && mockEarlyCancels.delete(requestId)) {
      reject(QUERY_CANCELLED_MESSAGE);
      return;
    }
    const timer = setTimeout(() => {
      if (requestId) mockRunning.delete(requestId);
      resolve(result);
    }, 30_000);
    if (requestId) {
      mockRunning.set(requestId, () => {
        clearTimeout(timer);
        mockRunning.delete(requestId);
        // Tauri rejects with the command's error string.
        reject(QUERY_CANCELLED_MESSAGE);
      });
    }
  });
}

/**
 * E2E test hook (mock mode only): `window.__mockOverrides[cmd] = (args) => value`
 * replaces a mock command. Throwing, or returning a rejected promise, makes
 * the command fail the way the backend would (Tauri rejects with a string).
 */
type MockOverride = (args?: Record<string, unknown>) => unknown;

async function mockInvoke<T>(cmd: string, args?: Record<string, unknown>): Promise<T> {
  await new Promise((r) => setTimeout(r, Math.random() * 200 + 50));

  // E2E hooks (mock mode only): `__mockInvokeLog` records calls, and
  // `__mockOverride(cmd, args)` may answer (or delay / fail) a command
  // before the canned data; returning undefined falls through.
  const hooks = window as unknown as {
    __mockInvokeLog?: { cmd: string; args?: Record<string, unknown> }[];
    __mockOverride?: (cmd: string, args?: Record<string, unknown>) => unknown;
  };
  hooks.__mockInvokeLog?.push({ cmd, args });
  if (hooks.__mockOverride) {
    const overridden = await hooks.__mockOverride(cmd, args);
    if (overridden !== undefined) return overridden as T;
  }
  const override = (window as { __mockOverrides?: Record<string, MockOverride> }).__mockOverrides?.[cmd];
  if (override) return (await override(args)) as T;

  switch (cmd) {
    case "load_connections":
      return mock.mockConnections as T;
    case "save_connection":
      return undefined as T;
    case "delete_connection":
      return undefined as T;
    case "test_connection":
      return true as T;
    case "connect":
      return "connected" as T;
    case "disconnect":
      return undefined as T;
    case "list_databases":
      return mock.mockDatabases as T;
    case "list_schemas":
      return mock.mockSchemas as T;
    case "list_tables":
      return mock.mockTables as T;
    case "list_columns": {
      const table = (args?.table as string) || "users";
      return mock.getTableColumns(table) as T;
    }
    case "fetch_rows": {
      const req = args?.request as any;
      const table = req?.table || "users";
      const offset = req?.offset || 0;
      const limit = req?.limit || 100;
      const cols = mock.getTableColumns(table);
      const { rows, total } = mock.getTableRows(table, offset, limit);
      return { columns: cols, rows, total_rows: req?.count === false ? -1 : total, offset, limit } as T;
    }
    case "execute_query": {
      const req = args?.request as any;
      const result = mock.generateQueryResult(req?.sql || "SELECT 1") as T;
      if (MOCK_SLOW_QUERY.test(req?.sql || "")) return mockSlowQuery(req?.request_id, result);
      return result;
    }
    case "cancel_execution": {
      const id = args?.requestId as string;
      const stop = mockRunning.get(id);
      if (stop) {
        stop();
        return true as T;
      }
      mockEarlyCancels.add(id);
      return false as T;
    }
    case "explain_query":
      return mock.generateExplainResult() as T;
    case "validate_query":
      return null as T;
    case "get_ddl":
      return mock.mockDdl as T;
    case "apply_changes":
      return undefined as T;
    case "create_table":
      return undefined as T;
    case "list_indexes": {
      const table = (args?.table as string) || "users";
      return mock.getTableIndexes(table) as T;
    }
    case "list_foreign_keys": {
      const table = (args?.table as string) || "";
      return mock.getTableForeignKeys(table) as T;
    }
    case "get_schema_graph":
      return mock.mockTables
        .filter((t) => t.table_type === "BASE TABLE" || t.table_type === "TABLE")
        .map((t) => ({
          table: t,
          columns: mock.getTableColumns(t.name),
          foreign_keys: mock.getTableForeignKeys(t.name),
        })) as T;
    case "drop_object":
      return undefined as T;
    case "truncate_table":
      return undefined as T;
    case "get_server_activity":
      return mock.mockActivity as T;
    case "cancel_query":
      return undefined as T;
    case "export_table_data":
      return "id,email,username\n1,alice@example.com,alice\n2,bob@example.com,bob" as T;
    case "export_table_to_file":
      return null as T;
    case "export_query_result":
      return "id,name,value\n1,Item 1,42.50\n2,Item 2,99.99" as T;
    case "export_query_result_to_file":
      return null as T;
    case "export_query_to_file":
      return { rows: 0, warning: null } as T;
    case "alter_table":
      return undefined as T;
    case "list_functions":
      return mock.mockFunctions as T;
    case "list_schema_objects":
      return [] as T;
    case "list_triggers":
      return [] as T;
    case "list_referenced_by":
      return [] as T;
    case "get_table_stats":
      return mock.mockTableStats as T;
    case "import_data":
      return 10 as T;
    case "load_saved_queries":
      return mock.mockSavedQueries as T;
    case "save_query":
      return undefined as T;
    case "delete_saved_query":
      return undefined as T;
    case "list_roles":
      return mock.mockRoles as T;
    case "create_role":
      return undefined as T;
    case "drop_role":
      return undefined as T;
    case "alter_role":
      return undefined as T;
    case "backup_database":
      return "Backup completed successfully to /tmp/backup.sql" as T;
    case "restore_database":
      return "Restore completed successfully" as T;
    case "dump_and_restore":
      return "Successfully dumped source and restored to target" as T;
    case "get_database_stats":
      return {
        active_connections: 2, idle_connections: 5, idle_in_transaction: 0,
        total_connections: 7, xact_commit: 1000, xact_rollback: 5,
        tup_inserted: 500, tup_updated: 200, tup_deleted: 10,
        tup_fetched: 5000, blks_read: 100, blks_hit: 1000,
        timestamp_ms: Date.now(),
      } as T;
    case "get_locks":
      return [] as T;
    case "get_server_config":
      return [] as T;
    case "get_query_stats":
      return {
        available: false,
        kind: "pg_stat_statements_missing",
        message: "Mock mode",
        entries: [],
      } as T;
    case "get_app_resource_usage":
      return { memory_mb: 64.5, cpu_percent: 2.3 } as T;
    case "list_known_hosts":
      return mock.mockKnownHosts as T;
    case "forget_known_host": {
      const fp = (args?.fingerprint as string) || "";
      mock.removeMockKnownHost(
        (args?.host as string) || "",
        (args?.port as number) ?? 22,
        fp,
      );
      return undefined as T;
    }
    case "ssh_config_lookup": {
      const alias = (args?.alias as string)?.trim() ?? "";
      // Mock a single well-known alias so the connection dialog's
      // "Apply ~/.ssh/config" button can be exercised in mock mode and
      // E2E without a real config file.
      if (alias === "prod-bastion") {
        return {
          alias: "prod-bastion",
          hostName: "10.0.0.5",
          port: 2222,
          user: "admin",
          identityFile: "/home/u/.ssh/prod_ed25519",
          hasUnsupportedDirectives: false,
        } as T;
      }
      return null as T;
    }
    case "parse_xlsx_workbook":
      // Two synthetic sheets so the dialog's sheet picker has
      // something to render in mock mode + e2e.
      return {
        sheet_names: ["Sheet1", "Other"],
        default_sheet: "Sheet1",
        token: "mock-workbook",
        sheet: {
          name: "Sheet1",
          headers: ["id", "name", "active"],
          preview_rows: [
            [1, "Alice", true],
            [2, "Bob", false],
          ],
          total_data_rows: 2,
          inferred_types: ["number", "string", "bool"],
          error_cells: [],
          error_cell_count: 0,
        },
      } as T;
    case "parse_xlsx_sheet":
      return {
        name: (args?.sheetName as string) ?? "Sheet1",
        headers: ["id", "name", "active"],
        rows: [
          [1, "Alice", true],
          [2, "Bob", false],
        ],
        inferred_types: ["number", "string", "bool"],
        error_cells: [],
        error_cell_count: 0,
      } as T;
    default:
      throw new Error(`Unknown mock command: ${cmd}`);
  }
}

export interface ConnectionConfig {
  id: string;
  name: string;
  db_type: "postgres" | "mysql" | "sqlite" | "mariadb" | "cockroachdb" | "tidb" | "cassandra" | "mssql" | "oracle";
  host: string;
  port: number;
  user: string;
  password: string;
  database: string;
  color: string;
  ssl: boolean;
  trust_server_cert?: boolean;
  group?: string | null;
  ssh_enabled?: boolean;
  ssh_host?: string;
  ssh_port?: number;
  ssh_user?: string;
  ssh_password?: string;
  ssh_key_path?: string;
  ssh_auth_method?: SshAuthMethod;
  /**
   * When true and `ssh_auth_method === "identityfile"`, the UI prompts for
   * the key passphrase at connect time instead of persisting it. The stored
   * `ssh_password` stays empty and a transient one is injected for the call.
   */
  ssh_prompt_passphrase?: boolean;
}

export type SshAuthMethod = "password" | "identityfile" | "agent";

export interface DatabaseInfo {
  name: string;
}

export interface SchemaInfo {
  name: string;
}

export interface TableInfo {
  name: string;
  schema: string;
  table_type: string;
  row_count_estimate: number | null;
  /** Schema-qualified parent name when this row is a partition child. */
  parent_table?: string | null;
  /** "range" | "list" | "hash" — set on partitioned parents. */
  partition_strategy?: "range" | "list" | "hash" | null;
  /** Human-readable partition bound for partition children. */
  partition_bound?: string | null;
  /** True when this is the DEFAULT partition for its parent. */
  is_default_partition?: boolean | null;
  /** Size on disk including indexes/toast (pg_total_relation_size), bytes. */
  total_bytes?: number | null;
}

export interface ColumnInfo {
  name: string;
  data_type: string;
  is_nullable: boolean;
  is_primary_key: boolean;
  default_value: string | null;
  ordinal_position: number;
  is_auto_generated: boolean;
}

export interface TableData {
  columns: ColumnInfo[];
  rows: unknown[][];
  total_rows: number;
  offset: number;
  limit: number;
}

export interface QueryResult {
  /** Column names; present for a zero-row result too. */
  columns: string[];
  rows: unknown[][];
  rows_affected: number;
  execution_time_ms: number;
  /**
   * The statement produced a row set (any statement: SELECT, INSERT ...
   * RETURNING / OUTPUT, CALL, EXEC). A script returning several result
   * sets shows the last one, with a notice.
   */
  is_select: boolean;
  /**
   * Informational messages about the run (several result sets, session
   * settings that were discarded afterwards). Omitted when there are none.
   */
  notices?: string[];
  /**
   * Set when `rows` holds only the first rows of a larger result (the
   * console keeps at most 50,000): how many rows the query returned in
   * all. Exporting such a result runs the query again to write every row.
   */
  total_rows?: number;
}

export interface SortSpec {
  column: string;
  direction: "asc" | "desc";
}

export interface CellChange {
  row_index: number;
  column_name: string;
  old_value: unknown;
  new_value: unknown;
  primary_key_values: [string, unknown][];
}

export interface NewRow {
  values: [string, unknown][];
}

export interface DeleteRow {
  primary_key_values: [string, unknown][];
}

export interface DataChanges {
  connection_id: string;
  database: string;
  schema: string;
  table: string;
  updates: CellChange[];
  inserts: NewRow[];
  deletes: DeleteRow[];
}

export interface FetchRowsRequest {
  connection_id: string;
  database: string;
  schema: string;
  table: string;
  offset: number;
  limit: number;
  /**
   * Ordered list of sort specs (primary sort first). Empty means
   * "use the driver's default ordering" — typically the primary-
   * key columns so pagination stays stable. The data grid builds
   * this from ag-grid's multi-column sort model (Shift+click). See
   * issue #57.
   */
  sort: SortSpec[];
  filter: string | null;
  /**
   * Count the matching rows. Omitted / true by default; the grid sends
   * false when only the page changed, and `total_rows` is then -1.
   */
  count?: boolean;
}

export interface ExecuteQueryRequest {
  connection_id: string;
  database: string;
  sql: string;
  /** Lets `cancelExecution` stop this run while it is in flight. */
  request_id?: string;
}

export interface ValidationError {
  message: string;
  position: number | null;
}

export interface ExplainNode {
  node_type: string;
  relation: string | null;
  startup_cost: number;
  total_cost: number;
  actual_time_ms: number | null;
  rows_estimated: number;
  rows_actual: number | null;
  width: number;
  filter: string | null;
  children: ExplainNode[];
}

export interface ExplainResult {
  plan: ExplainNode;
  raw_text: string;
  execution_time_ms: number;
}

export interface GetDdlRequest {
  connection_id: string;
  database: string;
  schema: string;
  object_name: string;
  object_type: string;
}

export interface ColumnDefinition {
  name: string;
  data_type: string;
  is_nullable: boolean;
  is_primary_key: boolean;
  default_value: string | null;
}

export interface CreateTableRequest {
  connection_id: string;
  database: string;
  schema: string;
  table_name: string;
  columns: ColumnDefinition[];
}

export interface IndexInfo {
  name: string;
  columns: string[];
  is_unique: boolean;
  index_type: string;
}

export interface ForeignKeyInfo {
  name: string;
  column: string;
  referenced_table: string;
  referenced_column: string;
  on_delete: string;
  on_update: string;
}

/**
 * One base table of a schema with its columns and outgoing foreign keys
 * (the ERD). `columns` / `foreign_keys` equal what `listColumns` /
 * `listForeignKeys` return for the table.
 */
export interface TableGraph {
  table: TableInfo;
  columns: ColumnInfo[];
  foreign_keys: ForeignKeyInfo[];
}

export interface ReferencingTableInfo {
  constraint_name: string;
  referencing_schema: string;
  referencing_table: string;
  referencing_column: string;
  referenced_column: string;
  on_delete: string;
  on_update: string;
}

export interface ServerActivity {
  pid: string;
  user: string;
  database: string;
  state: string;
  query: string;
  duration_ms: number | null;
  client_addr: string;
}

export interface ExportRequest {
  connection_id: string;
  database: string;
  schema: string;
  table: string;
  format: string;
  filter: string | null;
}

export interface ExportResultRequest {
  columns: string[];
  rows: unknown[][];
  format: string;
  table_name: string | null;
}

/** Run a console query again and export all of its rows. */
export interface QueryExportRequest {
  connection_id: string;
  database: string;
  sql: string;
  format: string;
  table_name: string | null;
}

export interface QueryExportSummary {
  /** Rows written to the file. */
  rows: number;
  /** Shown when the export had to alter data (XLSX cells cut to Excel's limit). */
  warning: string | null;
}

export interface DropObjectRequest {
  connection_id: string;
  database: string;
  schema: string;
  object_name: string;
  object_type: string;
}

export interface TruncateTableRequest {
  connection_id: string;
  database: string;
  schema: string;
  table_name: string;
}

export interface ServerActivityRequest {
  connection_id: string;
}

export interface CancelQueryRequest {
  connection_id: string;
  pid: string;
}

export interface QueryStatsRequest {
  connection_id: string;
}

export interface QueryStatEntry {
  query: string;
  queryid: number | null;
  user: string;
  calls: number;
  total_exec_time_ms: number;
  mean_exec_time_ms: number;
  min_exec_time_ms: number;
  max_exec_time_ms: number;
  rows: number;
  shared_blks_hit: number;
  shared_blks_read: number;
  cache_hit_ratio: number;
  total_plan_time_ms: number | null;
  mean_plan_time_ms: number | null;
}

/**
 * Reason-keyed enum that lets the QueryStats UI pick the right "unavailable"
 * copy and CTA without sniffing message strings. Wire format is snake_case
 * to match the Rust `QueryStatsKind` enum (`#[serde(rename_all = "snake_case")]`).
 */
export type QueryStatsKind =
  | "available"
  | "pg_stat_statements_missing"
  | "mysql_perf_schema_disabled"
  | "mssql_missing_view_server_state"
  | "tidb_stmt_summary_disabled"
  | "engine_unsupported";

export interface QueryStatsResponse {
  available: boolean;
  kind: QueryStatsKind;
  message: string | null;
  entries: QueryStatEntry[];
}

export interface DatabaseStats {
  active_connections: number;
  idle_connections: number;
  idle_in_transaction: number;
  total_connections: number;
  xact_commit: number;
  xact_rollback: number;
  tup_inserted: number;
  tup_updated: number;
  tup_deleted: number;
  tup_fetched: number;
  blks_read: number;
  blks_hit: number;
  timestamp_ms: number;
}

export interface LockInfo {
  pid: number;
  locktype: string;
  database: string;
  relation: string;
  mode: string;
  granted: boolean;
  query: string;
  user: string;
  state: string;
  duration_ms: number | null;
}

export interface ServerConfigEntry {
  name: string;
  setting: string;
  unit: string | null;
  category: string;
  description: string;
  context: string;
  source: string;
  pending_restart: boolean;
}

export interface AlterTableOperation {
  op: string;
  column?: ColumnDefinition;
  column_name?: string;
  old_name?: string;
  new_name?: string;
  new_type?: string;
  nullable?: boolean;
  default_value?: string | null;
}

export interface AlterTableRequest {
  connection_id: string;
  database: string;
  schema: string;
  table_name: string;
  operations: AlterTableOperation[];
}

export interface FunctionInfo {
  name: string;
  schema: string;
  return_type: string;
  language: string;
  kind: string;
}

export interface TriggerInfo {
  name: string;
  table_name: string;
  event: string;
  timing: string;
}

export interface TableStats {
  table_name: string;
  row_count: number;
  total_size: string;
  index_size: string;
  data_size: string;
  last_vacuum: string | null;
  last_analyze: string | null;
  dead_tuples: number | null;
  live_tuples: number | null;
}

export interface ImportDataRequest {
  connection_id: string;
  database: string;
  schema: string;
  table: string;
  columns: string[];
  rows: unknown[][];
}

/**
 * Per-column type the backend inferred from the parsed sheet's data
 * rows. Used by the import dialog to display "this column looks like
 * a date / number / bool / mixed" hints next to the column mapping.
 * Wire format mirrors `Vec<&'static str>` from `xlsx_import.rs`.
 */
export type XlsxColumnType =
  | "number"
  | "date"
  | "bool"
  | "string"
  | "mixed";

export interface XlsxSheetPreview {
  name: string;
  headers: string[];
  preview_rows: unknown[][];
  total_data_rows: number;
  inferred_types: XlsxColumnType[];
  /** First few data cells holding an Excel error, as `"B5: #N/A"`. */
  error_cells: string[];
  /** Total number of error cells (imported as NULL). */
  error_cell_count: number;
}

export interface XlsxWorkbookPreview {
  sheet_names: string[];
  default_sheet: string;
  sheet: XlsxSheetPreview;
  /** Refers to the uploaded workbook in `parseXlsxSheet`. */
  token: string;
}

/**
 * Full payload for a single sheet returned by `parse_xlsx_sheet` once
 * the user has chosen which sheet to import. Mirrors the
 * `XlsxSheetPayload` Rust struct.
 */
export interface XlsxSheetPayload {
  name: string;
  headers: string[];
  rows: unknown[][];
  inferred_types: XlsxColumnType[];
  /** See {@link XlsxSheetPreview.error_cells}. */
  error_cells: string[];
  error_cell_count: number;
}

export interface SavedQuery {
  id: string;
  name: string;
  sql: string;
  connection_id: string | null;
  database: string | null;
  created_at: number;
  updated_at: number;
}

export interface RoleInfo {
  name: string;
  is_superuser: boolean;
  can_login: boolean;
  can_create_db: boolean;
  can_create_role: boolean;
  is_replication: boolean;
  connection_limit: number;
  valid_until: string | null;
  member_of: string[];
}

export interface CreateRoleRequest {
  connection_id: string;
  name: string;
  password: string | null;
  is_superuser: boolean;
  can_login: boolean;
  can_create_db: boolean;
  can_create_role: boolean;
  connection_limit: number;
  valid_until: string | null;
}

export interface DropRoleRequest {
  connection_id: string;
  name: string;
}

export interface AlterRoleRequest {
  connection_id: string;
  name: string;
  password?: string | null;
  is_superuser?: boolean | null;
  can_login?: boolean | null;
  can_create_db?: boolean | null;
  can_create_role?: boolean | null;
  connection_limit?: number | null;
  valid_until?: string | null;
}

export interface BackupRequest {
  connection_id: string;
  database: string;
  output_path: string;
  format: string;
  schema_only: boolean;
  data_only: boolean;
}

export interface RestoreRequest {
  connection_id: string;
  database: string;
  input_path: string;
  format: string;
}

export interface DumpRestoreRequest {
  source_connection_id: string;
  source_database: string;
  target_connection_id: string;
  target_database: string;
}

/**
 * One row in `~/.tablio/known_hosts` as surfaced to the UI. Field names
 * mirror the Rust `KnownHostEntry` struct (`keyType` is camelCased on
 * purpose to match the serde rename).
 */
export interface KnownHostEntry {
  host: string;
  port: number;
  keyType: string;
  fingerprint: string;
}

/**
 * Structured payload encoded inside the
 * `ssh_host_key_mismatch:{json}` error string returned by any backend
 * command that opens an SSH session. Matches the Rust
 * `SshHostKeyMismatch` struct verbatim (note the camelCased
 * `knownHostsPath`).
 */
export interface SshHostKeyMismatchInfo {
  host: string;
  port: number;
  fingerprint: string;
  knownHostsPath: string;
}

export const SSH_HOST_KEY_MISMATCH_PREFIX = "ssh_host_key_mismatch:";

/**
 * Detect and parse the host-key-mismatch payload that the Rust backend
 * emits via `commands::ssh_tunnel`. Returns `null` for any error that
 * isn't a mismatch so callers can fall through to generic handling.
 */
export function parseSshHostKeyMismatch(
  err: unknown,
): SshHostKeyMismatchInfo | null {
  const message =
    typeof err === "string"
      ? err
      : err instanceof Error
        ? err.message
        : err != null && typeof err === "object" && "message" in err
          ? String((err as { message: unknown }).message)
          : "";
  if (!message.startsWith(SSH_HOST_KEY_MISMATCH_PREFIX)) return null;
  const body = message.slice(SSH_HOST_KEY_MISMATCH_PREFIX.length);
  try {
    const parsed = JSON.parse(body) as SshHostKeyMismatchInfo;
    if (
      typeof parsed?.host === "string" &&
      typeof parsed?.port === "number" &&
      typeof parsed?.fingerprint === "string" &&
      typeof parsed?.knownHostsPath === "string"
    ) {
      return parsed;
    }
  } catch {
    // Fall through — malformed payload shouldn't crash the UI.
  }
  return null;
}

export const api = {
  testConnection: (config: ConnectionConfig): Promise<boolean> =>
    invoke("test_connection", { config }),

  connect: (config: ConnectionConfig): Promise<string> =>
    invoke("connect", { config }),

  disconnect: (connectionId: string): Promise<void> =>
    invoke("disconnect", { connectionId }),

  saveConnection: (config: ConnectionConfig): Promise<void> =>
    invoke("save_connection", { config }),

  deleteConnection: (connectionId: string): Promise<void> =>
    invoke("delete_connection", { connectionId }),

  loadConnections: (): Promise<ConnectionConfig[]> =>
    invoke("load_connections"),

  listDatabases: (connectionId: string): Promise<DatabaseInfo[]> =>
    invoke("list_databases", { connectionId }),

  listSchemas: (connectionId: string, database: string): Promise<SchemaInfo[]> =>
    invoke("list_schemas", { connectionId, database }),

  listTables: (
    connectionId: string,
    database: string,
    schema: string
  ): Promise<TableInfo[]> =>
    invoke("list_tables", { connectionId, database, schema }),

  listColumns: (
    connectionId: string,
    database: string,
    schema: string,
    table: string
  ): Promise<ColumnInfo[]> =>
    invoke("list_columns", { connectionId, database, schema, table }),

  fetchRows: (request: FetchRowsRequest): Promise<TableData> =>
    invoke("fetch_rows", { request }),

  executeQuery: (request: ExecuteQueryRequest): Promise<QueryResult> =>
    invoke("execute_query", { request }),

  /**
   * Cancel the console run started with `requestId`. Resolves to
   * whether it was still running; the `executeQuery` call then rejects
   * with {@link QUERY_CANCELLED_MESSAGE}.
   */
  cancelExecution: (requestId: string): Promise<boolean> =>
    invoke("cancel_execution", { requestId }),

  applyChanges: (changes: DataChanges): Promise<void> =>
    invoke("apply_changes", { changes }),

  explainQuery: (request: ExecuteQueryRequest): Promise<ExplainResult> =>
    invoke("explain_query", { request }),

  validateQuery: (request: ExecuteQueryRequest): Promise<ValidationError | null> =>
    invoke("validate_query", { request }),

  getDdl: (request: GetDdlRequest): Promise<string> =>
    invoke("get_ddl", { request }),

  createTable: (request: CreateTableRequest): Promise<void> =>
    invoke("create_table", { request }),

  listIndexes: (
    connectionId: string,
    database: string,
    schema: string,
    table: string
  ): Promise<IndexInfo[]> =>
    invoke("list_indexes", { connectionId, database, schema, table }),

  listForeignKeys: (
    connectionId: string,
    database: string,
    schema: string,
    table: string
  ): Promise<ForeignKeyInfo[]> =>
    invoke("list_foreign_keys", { connectionId, database, schema, table }),

  /**
   * Every base table of a schema with its columns and foreign keys, in
   * one call (instead of two calls per table).
   */
  getSchemaGraph: (
    connectionId: string,
    database: string,
    schema: string
  ): Promise<TableGraph[]> =>
    invoke("get_schema_graph", { connectionId, database, schema }),

  listReferencedBy: (
    connectionId: string,
    database: string,
    schema: string,
    table: string
  ): Promise<ReferencingTableInfo[]> =>
    invoke("list_referenced_by", { connectionId, database, schema, table }),

  dropObject: (request: DropObjectRequest): Promise<void> =>
    invoke("drop_object", { request }),

  truncateTable: (request: TruncateTableRequest): Promise<void> =>
    invoke("truncate_table", { request }),

  getServerActivity: (request: ServerActivityRequest): Promise<ServerActivity[]> =>
    invoke("get_server_activity", { request }),

  cancelQuery: (request: CancelQueryRequest): Promise<void> =>
    invoke("cancel_query", { request }),

  getDatabaseStats: (request: ServerActivityRequest): Promise<DatabaseStats> =>
    invoke("get_database_stats", { request }),

  getLocks: (request: ServerActivityRequest): Promise<LockInfo[]> =>
    invoke("get_locks", { request }),

  getServerConfig: (request: ServerActivityRequest): Promise<ServerConfigEntry[]> =>
    invoke("get_server_config", { request }),

  getQueryStats: (request: QueryStatsRequest): Promise<QueryStatsResponse> =>
    invoke("get_query_stats", { request }),

  exportTableData: (request: ExportRequest): Promise<string> =>
    invoke("export_table_data", { request }),

  /**
   * Resolves to a warning when the export had to alter data (XLSX cells
   * cut to Excel's 32,767-character limit), otherwise `null`.
   */
  exportTableToFile: (request: ExportRequest, filePath: string): Promise<string | null> =>
    invoke("export_table_to_file", { request, filePath }),

  exportQueryResult: (request: ExportResultRequest): Promise<string> =>
    invoke("export_query_result", { request }),

  /** Like `exportTableToFile`: resolves to a warning or `null`. */
  exportQueryResultToFile: (request: ExportResultRequest, filePath: string): Promise<string | null> =>
    invoke("export_query_result_to_file", { request, filePath }),

  /**
   * Runs a single-statement query again and streams every row it returns
   * to `filePath`, for results the console showed only partly.
   */
  exportQueryToFile: (request: QueryExportRequest, filePath: string): Promise<QueryExportSummary> =>
    invoke("export_query_to_file", { request, filePath }),

  alterTable: (request: AlterTableRequest): Promise<void> =>
    invoke("alter_table", { request }),

  listFunctions: (
    connectionId: string,
    database: string,
    schema: string
  ): Promise<FunctionInfo[]> =>
    invoke("list_functions", { connectionId, database, schema }),

  listSchemaObjects: (
    connectionId: string,
    database: string,
    schema: string,
    objectType: string
  ): Promise<string[]> =>
    invoke("list_schema_objects", { connectionId, database, schema, objectType }),

  listTriggers: (
    connectionId: string,
    database: string,
    schema: string,
    table: string
  ): Promise<TriggerInfo[]> =>
    invoke("list_triggers", { connectionId, database, schema, table }),

  getTableStats: (
    connectionId: string,
    database: string,
    schema: string,
    table: string
  ): Promise<TableStats> =>
    invoke("get_table_stats", { connectionId, database, schema, table }),

  importData: (request: ImportDataRequest): Promise<number> =>
    invoke("import_data", { request }),

  // The backend deserializes Vec<u8> from a JS Array<number>. Tauri's
  // IPC bridge does the array-of-bytes round-trip transparently —
  // there's no need for a separate Buffer / base64 step.
  // Sent as a raw IPC body: a JSON number array was ~3.5x the file size.
  parseXlsxWorkbook: (bytes: Uint8Array): Promise<XlsxWorkbookPreview> =>
    invoke("parse_xlsx_workbook", bytes),

  parseXlsxSheet: (token: string, sheetName: string): Promise<XlsxSheetPayload> =>
    invoke("parse_xlsx_sheet", { token, sheetName }),

  loadSavedQueries: (): Promise<SavedQuery[]> =>
    invoke("load_saved_queries"),

  saveQuery: (query: SavedQuery): Promise<void> =>
    invoke("save_query", { query }),

  deleteSavedQuery: (queryId: string): Promise<void> =>
    invoke("delete_saved_query", { queryId }),

  listRoles: (connectionId: string): Promise<RoleInfo[]> =>
    invoke("list_roles", { connectionId }),

  createRole: (request: CreateRoleRequest): Promise<void> =>
    invoke("create_role", { request }),

  dropRole: (request: DropRoleRequest): Promise<void> =>
    invoke("drop_role", { request }),

  alterRole: (request: AlterRoleRequest): Promise<void> =>
    invoke("alter_role", { request }),

  backupDatabase: (request: BackupRequest): Promise<string> =>
    invoke("backup_database", { request }),

  restoreDatabase: (request: RestoreRequest): Promise<string> =>
    invoke("restore_database", { request }),

  dumpAndRestore: (request: DumpRestoreRequest): Promise<string> =>
    invoke("dump_and_restore", { request }),

  getAppResourceUsage: (): Promise<{ memory_mb: number; cpu_percent: number }> =>
    invoke("get_app_resource_usage"),

  listKnownHosts: (): Promise<KnownHostEntry[]> => invoke("list_known_hosts"),

  forgetKnownHost: (
    host: string,
    port: number,
    fingerprint: string,
  ): Promise<void> =>
    invoke("forget_known_host", { host, port, fingerprint }),

  /**
   * Look up `alias` in the user's `~/.ssh/config` and return the
   * resolved HostName/Port/User/IdentityFile (each optional). Returns
   * `null` when the file doesn't exist or no Host block matches.
   *
   * Backed by `ssh_config_lookup` in `commands::ssh_config` — the
   * parser supports glob patterns and negated patterns but does *not*
   * follow ProxyJump / Match / Include directives. The resolved entry
   * carries `hasUnsupportedDirectives = true` when the matching block
   * referenced one of those, so the dialog can warn the user.
   */
  sshConfigLookup: (alias: string): Promise<ResolvedSshHost | null> =>
    invoke("ssh_config_lookup", { alias }),
};

/** Resolved subset of a `~/.ssh/config` entry returned by [`api.sshConfigLookup`]. */
export interface ResolvedSshHost {
  alias: string;
  hostName?: string | null;
  port?: number | null;
  user?: string | null;
  identityFile?: string | null;
  hasUnsupportedDirectives: boolean;
}
