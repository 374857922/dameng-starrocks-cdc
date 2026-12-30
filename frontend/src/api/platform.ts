import { apiDownload, apiRequest, apiStreamPost, apiUploadRaw } from './http';

export interface HealthInfo {
  status: string;
  edition: 'full' | 'core' | string;
  allowedDataSourceTypes?: string[];
  haEnabled?: boolean;
  controllerRole?: 'LEADER' | 'STANDBY' | 'STANDALONE' | string;
  controllerNodeId?: string;
  controllerEpoch?: number;
}

export interface CaptchaResponse {
  captchaId: string;
  image?: string;
  svg?: string;
}

export interface LoginResponse {
  token: string;
  username: string;
  displayName: string;
  role: string;
  expiresAt: number;
}

export interface UserProfile {
  username: string;
  displayName: string;
  role: string;
}

export interface DashboardSummary {
  engineVersion: string;
  totalDataSources: number;
  damengSources: number;
  starrocksSinks: number;
  totalTasks: number;
  runningTasks: number;
  currentUser: string;
}

export interface DataSourceItem {
  id?: string;
  name: string;
  type: string;
  captureEngine?: string;
  host?: string;
  port?: number;
  loadUrl?: string;
  uri?: string;
  databaseName?: string;
  serverTimeZone?: string;
  jdbcParameters?: Record<string, string>;
  username?: string;
  password?: string;
  description?: string;
  updatedAt?: number;
}

export interface SourceTableMeta {
  schema?: string;
  tableName?: string;
  fullName?: string;
  name?: string;
  rowCount?: number;
  primaryKeys?: string[];
  comment?: string;
}

export interface DiagnosticCheckItem {
  key: string;
  title: string;
  status: 'PASS' | 'WARN' | 'FAIL' | string;
  value?: string;
  detail?: string;
  fixSql?: string | null;
}

export interface DiagnosticReport {
  ok: boolean;
  type?: string;
  summary: string;
  jdbcUrl?: string;
  checks: DiagnosticCheckItem[];
}

export interface TaskRuntimeInfo {
  status?: string;
  errorMessage?: string;
  flinkJobId?: string;
  startedAt?: number;
  logs?: string[];
  hasRetainedCheckpoint?: boolean;
  resumeCheckpointId?: number;
  resumeCheckpointTime?: number;
  autoHealScheduled?: boolean;
  autoHealAttempt?: number;
  autoHealNextRetryAt?: number;
  timeline?: Record<string, any>;
}

export interface SyncTaskConfig {
  id?: string;
  name: string;
  sourceId: string;
  sinkId: string;
  tables: string[];
  targetDatabase?: string;
  tablePrefix?: string;
  lowerCaseTableName?: boolean;
  allowSharedTarget?: boolean;
  customMappings?: Record<string, string>;
  tableColumns?: Record<string, Record<string, string>>;
  tablePrimaryKeys?: Record<string, string[]>;
  tiDbTablePattern?: string;
  tiDbColumnPattern?: string;
  dlqEnabled?: boolean;
  postgresFencing?: boolean;
  starRocksFencing?: boolean;
  allowKeyless?: boolean;
  startupMode?: string;
  specificScn?: number;
  pollIntervalMs?: number;
  schemaChangeEnabled?: boolean;
  parallelism?: number;
  replicationNum?: number;
  starRocksBuckets?: number;
  flushIntervalMs?: number;
  snapshotChunkSize?: number;
  snapshotChunkSleepMs?: number;
  sinkBatchSize?: number;
  autoCreateTable?: boolean;
  ignoreDropColumn?: boolean;
  cityTagColumn?: string;
  cityTagValue?: string;
  cityNameColumn?: string;
  cityNameValue?: string;
  appendCityTagToPrimaryKey?: boolean;
  customProjection?: string;
  rowFilter?: string;
  remoteFlinkCluster?: string;
  workerNode?: string;
  autoResumeOnBoot?: boolean;
  desiredRunning?: boolean;
  groupContainer?: boolean;
  groupParentId?: string;
  generatedYaml?: string;
  updatedAt?: number;
  // Enriched view fields
  sourceName?: string;
  sinkName?: string;
  targetTables?: Record<string, string>;
  status?: string;
  runtime?: TaskRuntimeInfo;
}

export type SyncTaskSummary = SyncTaskConfig & { id: string };

export interface WorkerNodeItem {
  id: string;
  name?: string;
  url?: string;
  status: string;
  maintenance?: boolean;
  runningTasks?: number;
  lastHeartbeatAt?: number;
}

export interface SafeUserItem {
  username: string;
  displayName: string;
  role: string;
  createdAt?: number;
}

export interface AuditEntry {
  timestamp: number;
  username: string;
  method: string;
  resource: string;
  status: number;
  clientIp?: string;
  durationMs?: number;
  detail?: string;
}

export interface ParityCheckRequest {
  table: string;
  mode?: string;
  sampleLimit?: number;
  whereClause?: string;
}

export interface ParityResult {
  table?: string;
  targetTable?: string;
  status?: string;
  sourceCount?: number;
  targetCount?: number;
  matchedRows?: number;
  missingInTarget?: number;
  extraInTarget?: number;
  mismatchedRows?: number;
  previewId?: string;
  previewExpiresAt?: number;
  summary?: string;
  diffs?: Array<Record<string, any>>;
  [key: string]: any;
}

export const platformApi = {
  // Public
  health: () => apiRequest<HealthInfo>('/api/health', { auth: false }),
  captcha: () => apiRequest<CaptchaResponse>('/api/auth/captcha', { auth: false }),
  login: (payload: { username: string; password: string; captchaId: string; captchaAnswer: string }) =>
    apiRequest<LoginResponse>('/api/auth/login', { method: 'POST', body: payload, auth: false }),

  // Session & Users
  me: () => apiRequest<UserProfile>('/api/auth/me'),
  logout: () => apiRequest<{ ok: boolean }>('/api/auth/logout', { method: 'POST' }),
  changePassword: (payload: { oldPassword: string; newPassword: string }) =>
    apiRequest<{ ok: boolean; message: string }>('/api/auth/password', { method: 'POST', body: payload }),
  listUsers: () => apiRequest<SafeUserItem[]>('/api/users'),
  createUser: (payload: { username: string; displayName: string; role: string; password: string }) =>
    apiRequest<{ username: string; role: string }>('/api/users', { method: 'POST', body: payload }),
  deleteUser: (username: string) =>
    apiRequest<{ deleted: boolean }>(`/api/users/${encodeURIComponent(username)}`, { method: 'DELETE' }),

  // Dashboard & Workers & Global Logs
  dashboard: () => apiRequest<DashboardSummary>('/api/dashboard'),
  listWorkers: () => apiRequest<WorkerNodeItem[]>('/api/workers').catch(() => [] as WorkerNodeItem[]),
  reloadWorkers: () => apiRequest<{ configured: number }>('/api/workers/reload', { method: 'POST', body: {} }),
  setWorkerMaintenance: (id: string, enabled: boolean) =>
    apiRequest<{ id: string; maintenance: boolean }>(`/api/workers/${encodeURIComponent(id)}/maintenance`, {
      method: 'PUT',
      body: { enabled },
    }),
  recentLogs: () => apiRequest<{ logs: string[] }>('/api/logs/recent'),

  // DataSources
  listDataSources: () => apiRequest<DataSourceItem[]>('/api/datasources'),
  createDataSource: (payload: DataSourceItem) =>
    apiRequest<DataSourceItem>('/api/datasources', { method: 'POST', body: payload }),
  updateDataSource: (id: string, payload: DataSourceItem) =>
    apiRequest<DataSourceItem>(`/api/datasources/${encodeURIComponent(id)}`, { method: 'PUT', body: payload }),
  deleteDataSource: (id: string) =>
    apiRequest<{ deleted: boolean }>(`/api/datasources/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  testDataSource: (payload: DataSourceItem) =>
    apiRequest<DiagnosticReport>('/api/datasources/test', { method: 'POST', body: payload }),
  listSourceTables: (dsId: string) =>
    apiRequest<SourceTableMeta[]>(`/api/datasources/${encodeURIComponent(dsId)}/tables`),
  listSourceColumns: (dsId: string, table: string) =>
    apiRequest<any[]>(`/api/datasources/${encodeURIComponent(dsId)}/columns?table=${encodeURIComponent(table)}`),
  listTargetDatabases: (dsId: string) =>
    apiRequest<any>(`/api/datasources/${encodeURIComponent(dsId)}/databases`)
      .then((res) =>
        Array.isArray(res)
          ? res
          : Array.isArray(res?.databases)
            ? res.databases
            : Array.isArray(res?.namespaces)
              ? res.namespaces
              : []
      )
      .catch(() => [] as string[]),
  createTargetDatabase: (dsId: string, database: string) =>
    apiRequest<{ ok: boolean }>(`/api/datasources/${encodeURIComponent(dsId)}/databases`, {
      method: 'POST',
      body: { database },
    }),
  listPreviewTargetTables: (dsId: string, database: string) =>
    apiRequest<any>(
      `/api/datasources/${encodeURIComponent(dsId)}/preview-tables?database=${encodeURIComponent(database)}`
    ).then((res) => (Array.isArray(res) ? res : Array.isArray(res?.tables) ? res.tables : [])),
  previewTargetTable: (dsId: string, database: string, table: string) =>
    apiRequest<Record<string, any>>(
      `/api/datasources/${encodeURIComponent(dsId)}/preview?database=${encodeURIComponent(database)}&table=${encodeURIComponent(table)}`
    ),

  // Sync Tasks CRUD & Lifecycle
  listTasks: () => apiRequest<SyncTaskSummary[]>('/api/tasks'),
  createTask: (payload: SyncTaskConfig) =>
    apiRequest<SyncTaskSummary>('/api/tasks', { method: 'POST', body: payload }),
  updateTask: (id: string, payload: SyncTaskConfig) =>
    apiRequest<SyncTaskSummary>(`/api/tasks/${encodeURIComponent(id)}`, { method: 'PUT', body: payload }),
  deleteTask: (id: string) =>
    apiRequest<{ deleted: boolean }>(`/api/tasks/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  cloneTask: (id: string, overrides: Record<string, string>) =>
    apiRequest<SyncTaskSummary>(`/api/tasks/${encodeURIComponent(id)}/clone`, { method: 'POST', body: overrides }),
  checkTargetConflicts: (draft: SyncTaskConfig) =>
    apiRequest<Record<string, any>>('/api/tasks/target-conflicts', { method: 'POST', body: draft }),
  previewBatchTableConfig: (input: Record<string, any>) =>
    apiRequest<Record<string, any>>('/api/tasks/batch-table-configuration', { method: 'POST', body: input }),
  tiDbMappingAction: (action: 'preview' | 'export' | 'import', input: Record<string, any>) =>
    apiRequest<Record<string, any>>(`/api/tasks/tidb-mapping/${action}`, { method: 'POST', body: input }),
  tiDbHandoffPrepare: (taskId: string, payload: { tso: string; kafkaDataSourceId: string }) =>
    apiRequest<SyncTaskSummary>(`/api/tasks/${encodeURIComponent(taskId)}/tidb-handoff/prepare`, {
      method: 'POST',
      body: payload,
    }),
  tiDbHandoffConfirm: (taskId: string, payload: { tso: string }) =>
    apiRequest<SyncTaskSummary>(`/api/tasks/${encodeURIComponent(taskId)}/tidb-handoff/confirm`, {
      method: 'POST',
      body: payload,
    }),
  previewTaskYaml: (payload: SyncTaskConfig) =>
    apiRequest<{ yaml: string }>('/api/tasks/preview-yaml', { method: 'POST', body: payload }),
  startTask: (id: string) =>
    apiRequest<TaskRuntimeInfo>(`/api/tasks/${encodeURIComponent(id)}/start`, { method: 'POST', body: {} }),
  stopTask: (id: string) =>
    apiRequest<TaskRuntimeInfo>(`/api/tasks/${encodeURIComponent(id)}/stop`, { method: 'POST', body: {} }),
  batchStartTasks: (ids: string[]) =>
    apiRequest<Array<{ id: string; status: string; error?: string }>>('/api/tasks/batch-start', {
      method: 'POST',
      body: ids,
    }),
  batchStopTasks: (ids: string[]) =>
    apiRequest<Array<{ id: string; status: string; error?: string }>>('/api/tasks/batch-stop', {
      method: 'POST',
      body: ids,
    }),
  resetTaskPosition: (id: string) =>
    apiRequest<SyncTaskSummary>(`/api/tasks/${encodeURIComponent(id)}/reset-position`, { method: 'POST', body: {} }),
  taskPreflight: (id: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/preflight`),

  // Diagnostics, Trends, SLA, StarRocks Load Ops, Parity
  taskFlinkDiagnostics: (id: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/flink-diagnostics`),
  taskSyncTrends: (id: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/sync-trends`),
  taskTableSla: (id: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/table-sla`),
  inspectStarRocksLoads: (id: string, payload: { labelPrefix?: string; currentEpoch?: number } = {}) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/starrocks-loads/inspect`, {
      method: 'POST',
      body: payload,
    }),
  cancelStaleStarRocksLoads: (id: string, payload: { staleEpoch: number; confirmStopped: boolean }) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/starrocks-loads/cancel-stale`, {
      method: 'POST',
      body: payload,
    }),
  checkParity: (id: string, payload: Record<string, any>) =>
    apiRequest<ParityResult>(`/api/tasks/${encodeURIComponent(id)}/parity`, { method: 'POST', body: payload }),
  submitParityJob: (id: string, payload: Record<string, any>) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/parity-jobs`, {
      method: 'POST',
      body: payload,
    }),
  parityJobStatus: (id: string, jobId: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/parity-jobs/${encodeURIComponent(jobId)}`),
  cancelParityJob: (id: string, jobId: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/parity-jobs/${encodeURIComponent(jobId)}`, {
      method: 'DELETE',
    }),
  parityDetail: (id: string, payload: { previewId: string; key: string }) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/parity-detail`, {
      method: 'POST',
      body: payload,
    }),
  directHealParity: (id: string, payload: { previewId: string; keys: string[]; confirmQuiesced: boolean }) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/heal`, { method: 'POST', body: payload }),
  recheckParityRepair: (id: string, planId: string) =>
    apiRequest<ParityResult>(`/api/tasks/${encodeURIComponent(id)}/parity-recheck`, {
      method: 'POST',
      body: { planId },
    }),
  listRepairPlans: (id: string) =>
    apiRequest<any[]>(`/api/tasks/${encodeURIComponent(id)}/repair-plans`).catch(() => [] as any[]),
  createRepairPlan: (id: string, payload: { previewId: string; keys: string[] }) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/repair-plans`, {
      method: 'POST',
      body: payload,
    }),
  approveRepairPlan: (id: string, planId: string, approve: boolean) =>
    apiRequest<Record<string, any>>(
      `/api/tasks/${encodeURIComponent(id)}/repair-plans/${encodeURIComponent(planId)}/${approve ? 'approve' : 'reject'}`,
      { method: 'POST', body: {} }
    ),
  executeRepairPlan: (id: string, planId: string, confirmQuiesced: boolean) =>
    apiRequest<Record<string, any>>(
      `/api/tasks/${encodeURIComponent(id)}/repair-plans/${encodeURIComponent(planId)}/execute`,
      { method: 'POST', body: { confirmQuiesced } }
    ),
  getQualitySchedule: (id: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/quality-schedule`).catch(() => ({})),
  saveQualitySchedule: (id: string, payload: Record<string, any>) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/quality-schedule`, {
      method: 'PUT',
      body: payload,
    }),
  qualityReports: (id: string) =>
    apiRequest<any[]>(`/api/tasks/${encodeURIComponent(id)}/quality-reports`).catch(() => [] as any[]),
  taskIncidents: (id: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(id)}/incidents`).catch(() => ({ rows: [] })),
  replayIncidents: (taskId: string, payload: { ids: string[]; confirmQuiesced: boolean }) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/incidents/replay`, {
      method: 'POST',
      body: payload,
    }),
  verifyIncident: (taskId: string, incidentId: string) =>
    apiRequest<Record<string, any>>(
      `/api/tasks/${encodeURIComponent(taskId)}/incidents/${encodeURIComponent(incidentId)}/verified`,
      { method: 'POST', body: {} }
    ),
  resumeFromIncident: (taskId: string, incidentId: string) =>
    apiRequest<Record<string, any>>(
      `/api/tasks/${encodeURIComponent(taskId)}/incidents/${encodeURIComponent(incidentId)}/resume`,
      { method: 'POST', body: {} }
    ),

  // Task Migration, Governance, Inspection, Resync, SLA, Probe, Table Groups
  migrateTask: (taskId: string, destination: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/migrate`, {
      method: 'POST',
      body: { destination, confirm: 'YES' },
    }),
  confirmInitialComplete: (taskId: string) =>
    apiRequest<{ released: boolean }>(`/api/tasks/${encodeURIComponent(taskId)}/confirm-initial-complete`, {
      method: 'POST',
      body: {},
    }),
  confirmRemoteStopped: (taskId: string, confirmed: boolean) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/confirm-remote-stopped`, {
      method: 'POST',
      body: { confirmed },
    }),
  taskLaunchInspection: (taskId: string, offset = 0) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/launch-inspection?offset=${offset}`),
  taskChangePreview: (taskId: string, draft: SyncTaskConfig) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/change-preview`, {
      method: 'POST',
      body: draft,
    }),
  taskDiagnostics: (taskId: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/diagnostics`),
  taskTableProgress: (taskId: string) =>
    apiRequest<any>(`/api/tasks/${encodeURIComponent(taskId)}/table-progress`),
  taskLogRetentionRisk: (taskId: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/log-retention-risk`),
  taskWalSlots: (taskId: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/wal-slots`),
  getTaskSchemaHistory: (taskId: string) =>
    apiRequest<any>(`/api/tasks/${encodeURIComponent(taskId)}/schema-history`),
  sampleTaskSchemaHistory: (taskId: string, offset = 0) =>
    apiRequest<any>(`/api/tasks/${encodeURIComponent(taskId)}/schema-history?offset=${offset}`, {
      method: 'POST',
      body: {},
    }),
  getTaskTableSla: (taskId: string) =>
    apiRequest<any[]>(`/api/tasks/${encodeURIComponent(taskId)}/table-sla`),
  saveTaskTableSla: (
    taskId: string,
    policy: { table: string; enabled: boolean; freshnessMinutes: number; parityAgeMinutes: number; groupProbeLimitMs: number }
  ) =>
    apiRequest<any[]>(`/api/tasks/${encodeURIComponent(taskId)}/table-sla`, {
      method: 'PUT',
      body: policy,
    }),
  getTaskSyncProbe: (taskId: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/sync-probe`),
  saveTaskSyncProbe: (
    taskId: string,
    input: { enabled: boolean; table: string; intervalSeconds: number; alertAfterSeconds: number }
  ) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/sync-probe`, {
      method: 'PUT',
      body: input,
    }),
  listQualitySchedules: (taskId: string) =>
    apiRequest<any[]>(`/api/tasks/${encodeURIComponent(taskId)}/quality-schedules`),

  // Single Table Resync
  submitTableResync: (taskId: string, input: Record<string, any>) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/table-resync`, {
      method: 'POST',
      body: input,
    }),
  latestTableResync: (taskId: string) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/table-resync`),
  tableResyncStatus: (taskId: string, jobId: string) =>
    apiRequest<Record<string, any>>(
      `/api/tasks/${encodeURIComponent(taskId)}/table-resync/${encodeURIComponent(jobId)}`
    ),
  tableResyncHistory: (taskId: string) =>
    apiRequest<any[]>(`/api/tasks/${encodeURIComponent(taskId)}/table-resync/history`),
  cancelTableResync: (taskId: string, jobId: string) =>
    apiRequest<Record<string, any>>(
      `/api/tasks/${encodeURIComponent(taskId)}/table-resync/${encodeURIComponent(jobId)}`,
      { method: 'DELETE' }
    ),

  // Table Groups Split, Rebalance & Family Actions
  proposeTaskTableGroups: (taskId: string, threshold = 1000000) =>
    apiRequest<Record<string, any>>(
      `/api/tasks/${encodeURIComponent(taskId)}/table-groups?threshold=${threshold}`
    ),
  splitTaskTableGroups: (
    taskId: string,
    payload: { groups: Array<{ name: string; tables: string[] }>; confirmFreshSnapshots: boolean; revision: number }
  ) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/table-groups`, {
      method: 'POST',
      body: payload,
    }),
  previewTaskRebalance: (
    taskId: string,
    payload: { tables: string[]; name: string; revision: number; confirm: boolean }
  ) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/rebalance/preview`, {
      method: 'POST',
      body: payload,
    }),
  applyTaskRebalance: (
    taskId: string,
    payload: { tables: string[]; name: string; revision: number; confirm: boolean }
  ) =>
    apiRequest<Record<string, any>>(`/api/tasks/${encodeURIComponent(taskId)}/rebalance/apply`, {
      method: 'POST',
      body: payload,
    }),
  taskGroupAction: (familyId: string, action: 'start' | 'stop') =>
    apiRequest<Array<{ id: string; status: string; error?: string }>>(
      `/api/task-groups/${encodeURIComponent(familyId)}/${action}`,
      { method: 'POST', body: {} }
    ),

  // Platform Table Coverage & History Retention
  scanTableCoverage: (sourceId: string, schema?: string) => {
    const q = new URLSearchParams({ sourceId });
    if (schema) q.set('schema', schema);
    return apiRequest<Record<string, any>>(`/api/table-coverage?${q.toString()}`);
  },
  previewTableCoverage: (payload: {
    templateId: string;
    name: string;
    tables: string[];
    revision: number;
    confirm: boolean;
  }) => apiRequest<Record<string, any>>('/api/table-coverage/preview', { method: 'POST', body: payload }),
  applyTableCoverage: (payload: {
    templateId: string;
    name: string;
    tables: string[];
    revision: number;
    confirm: boolean;
  }) => apiRequest<SyncTaskSummary>('/api/table-coverage/apply', { method: 'POST', body: payload }),
  getHistoryRetention: () => apiRequest<Record<string, any>>('/api/history-retention'),
  saveHistoryRetention: (policy: {
    reportDays: number;
    handledIncidentDays: number;
    completedResyncDays: number;
    trendHours: number;
  }) => apiRequest<Record<string, any>>('/api/history-retention', { method: 'PUT', body: policy }),
  sweepHistoryRetention: () =>
    apiRequest<Record<string, any>>('/api/history-retention/sweep', {
      method: 'POST',
      body: { confirm: true },
    }),

  // Non-CDC Schedule Center, JDBC Batch, API Pull, Directory Watch
  nonCdcOverview: () => apiRequest<Record<string, any>>('/api/schedules/non-cdc'),

  // TiDB Same-Cluster SQL Incremental Mirror (mapped upserts + guarded reconciliation)
  listTiDbMirrorTasks: () => apiRequest<any[]>('/api/tidb-mirror/tasks'),
  inspectTiDbMirrorWorkbook: (workbook: string) =>
    apiRequest<{
      sourceDatabase: string;
      targetDatabase: string;
      tables: string[];
      mappings: Array<{ source: string; target: string }>;
    }>('/api/tidb-mirror/inspect-workbook', { method: 'POST', body: { workbook } }),
  updateTiDbMirrorTask: (
    id: string,
    payload: {
      intervalSeconds: number;
      pageSize: number;
      delaySeconds: number;
      lookbackSeconds: number;
      deleteMode: 'REPORT' | 'DELETE';
      constants?: Record<string, string>;
    }
  ) =>
    apiRequest<any>(`/api/tidb-mirror/tasks/${encodeURIComponent(id)}`, {
      method: 'PUT',
      body: payload,
    }),
  bulkTiDbMirrorAction: (ids: string[], action: 'resume' | 'pause' | 'audit' | 'run') =>
    apiRequest<Record<string, any>>('/api/tidb-mirror/bulk-action', {
      method: 'POST',
      body: { ids, action },
    }),

  // Alert Notification Center
  getAlertConfig: () => apiRequest<Record<string, any>>('/api/alerts/config'),
  updateAlertConfig: (payload: Record<string, any>) =>
    apiRequest<Record<string, any>>('/api/alerts/config', { method: 'PUT', body: payload }),
  testAlertChannel: (payload: { channelId?: string; channel?: Record<string, any> }) =>
    apiRequest<Record<string, any>>('/api/alerts/test', { method: 'POST', body: payload }),
  listAlertHistory: () => apiRequest<any[]>('/api/alerts/history'),

  // AI Assistant (OpenAI-compatible BYOM)
  getAiConfig: () => apiRequest<Record<string, any>>('/api/ai/config'),
  updateAiConfig: (payload: Record<string, any>) =>
    apiRequest<Record<string, any>>('/api/ai/config', { method: 'PUT', body: payload }),
  testAiConfig: (payload: Record<string, any>) =>
    apiRequest<Record<string, any>>('/api/ai/test', { method: 'POST', body: payload }),
  listAiModels: (payload: Record<string, any>) =>
    apiRequest<{ models: string[] }>('/api/ai/models', { method: 'POST', body: payload }),
  aiChat: (payload: {
    messages: Array<{ role: string; content: string }>;
    contextSourceId?: string;
    contextTaskId?: string;
    currentRoute?: string;
  }) => apiRequest<Record<string, any>>('/api/ai/chat', { method: 'POST', body: payload }),
  aiChatStream: (
    payload: {
      messages: Array<{ role: string; content: string }>;
      contextSourceId?: string;
      contextTaskId?: string;
      currentRoute?: string;
    },
    handlers: {
      onDelta?: (delta: string) => void;
      onDone?: (payload: any) => void;
      onError?: (errMsg: string) => void;
    }
  ) => apiStreamPost('/api/ai/chat/stream', payload, handlers),
  configureTiDbMirror: (
    action: 'ddl' | 'export' | 'preview' | 'tasks',
    payload: {
      sourceId: string;
      targetDatabase: string;
      tables: string[];
      intervalSeconds: number;
      pageSize: number;
      delaySeconds: number;
      lookbackSeconds: number;
      deleteMode: 'REPORT' | 'DELETE';
      workbook: string;
      constants: Record<string, Record<string, string>>;
    }
  ) => apiRequest<any>(`/api/tidb-mirror/${action}`, { method: 'POST', body: payload }),
  tiDbMirrorAction: (
    id: string,
    action: 'run' | 'resume' | 'pause' | 'delete' | 'audit' | 'repair'
  ) =>
    apiRequest<any>(`/api/tidb-mirror/tasks/${encodeURIComponent(id)}/${action}`, {
      method: 'POST',
      body: {},
    }),
  batchCreateNonCdcSchedules: (payload: Record<string, any>) =>
    apiRequest<Record<string, any>>('/api/schedules/non-cdc/batch-create', {
      method: 'POST',
      body: payload,
    }),
  previewCron: (expression: string, count = 5) =>
    apiRequest<Record<string, any>>('/api/schedules/cron-preview', {
      method: 'POST',
      body: { expression, count },
    }),
  nonCdcBulkAction: (action: 'pause-all' | 'resume-all') =>
    apiRequest<Record<string, any>>('/api/schedules/non-cdc/bulk-action', {
      method: 'POST',
      body: { action },
    }),

  listJdbcBatchTasks: () => apiRequest<any[]>('/api/jdbc-batch/tasks'),
  previewJdbcBatch: (payload: Record<string, any>) =>
    apiRequest<Record<string, any>>('/api/jdbc-batch/preview', { method: 'POST', body: payload }),
  createJdbcBatchTask: (payload: Record<string, any>) =>
    apiRequest<any>('/api/jdbc-batch/tasks', { method: 'POST', body: payload }),
  updateJdbcBatchTask: (id: string, payload: Record<string, any>) =>
    apiRequest<any>(`/api/jdbc-batch/tasks/${encodeURIComponent(id)}`, { method: 'PUT', body: payload }),
  resetJdbcBatchWatermark: (id: string, watermark = '') =>
    apiRequest<any>(`/api/jdbc-batch/tasks/${encodeURIComponent(id)}/reset-watermark`, {
      method: 'POST',
      body: { watermark },
    }),
  jdbcBatchAction: (id: string, action: 'run' | 'pause' | 'resume' | 'delete') =>
    apiRequest<any>(`/api/jdbc-batch/tasks/${encodeURIComponent(id)}/${action}`, { method: 'POST', body: {} }),

  listApiPullTasks: () => apiRequest<any[]>('/api/api-pull/tasks'),
  getApiPullSettings: () => apiRequest<Record<string, any>>('/api/api-pull/settings'),
  updateApiPullSettings: (payload: { poolSize: number; maxConcurrent: number }) =>
    apiRequest<Record<string, any>>('/api/api-pull/settings', { method: 'PUT', body: payload }),
  previewApiPull: (source: Record<string, any>) =>
    apiRequest<Record<string, any>>('/api/api-pull/preview', { method: 'POST', body: source }),
  apiPullDdl: (target: Record<string, any>) =>
    apiRequest<{ sql: string }>('/api/api-pull/ddl', { method: 'POST', body: target }),
  apiPullCreateTable: (target: Record<string, any>) =>
    apiRequest<{ ok: boolean }>('/api/api-pull/create-table', { method: 'POST', body: target }),
  createApiPullTask: (payload: Record<string, any>) =>
    apiRequest<any>('/api/api-pull/tasks', { method: 'POST', body: payload }),
  getApiPullEditView: (id: string) => apiRequest<Record<string, any>>(`/api/api-pull/edit/${encodeURIComponent(id)}`),
  updateApiPullTask: (id: string, payload: { task: Record<string, any>; resetProgress: boolean }) =>
    apiRequest<any>(`/api/api-pull/tasks/${encodeURIComponent(id)}`, { method: 'PUT', body: payload }),
  rotateApiPullCredentials: (
    id: string,
    payload: { username?: string; secret?: string; headers?: Record<string, string> }
  ) => apiRequest<any>(`/api/api-pull/credentials/${encodeURIComponent(id)}`, { method: 'PUT', body: payload }),
  backfillApiPullTask: (id: string, payload: { from: string; to: string }) =>
    apiRequest<{ queued: boolean }>(`/api/api-pull/backfill/${encodeURIComponent(id)}`, {
      method: 'POST',
      body: payload,
    }),
  runApiPullTask: (id: string) =>
    apiRequest<any>(`/api/api-pull/run/${encodeURIComponent(id)}`, { method: 'POST', body: {} }),
  pauseApiPullTask: (id: string, pause: boolean) =>
    apiRequest<any>(`/api/api-pull/${pause ? 'pause' : 'resume'}/${encodeURIComponent(id)}`, {
      method: 'POST',
      body: {},
    }),
  deleteApiPullTask: (id: string) =>
    apiRequest<any>(`/api/api-pull/tasks/${encodeURIComponent(id)}`, { method: 'DELETE' }),

  // Manual CSV / Excel Upload Import
  listCsvImportHistory: () => apiRequest<any[]>('/api/csv-import/history'),
  previewCsvImport: (
    params: { sink: string; database: string; table: string; format: 'csv' | 'xlsx' | 'xls'; sheet?: string },
    file: File
  ) => {
    const q = new URLSearchParams({
      sink: params.sink,
      database: params.database,
      table: params.table,
      format: params.format,
    });
    if (params.sheet) q.set('sheet', params.sheet);
    const ct = params.format === 'csv' ? 'text/csv' : 'application/octet-stream';
    return apiUploadRaw<Record<string, any>>(`/api/csv-import/preview?${q.toString()}`, file, ct);
  },
  startCsvImport: (payload: { token: string; mapping: string[]; mode: string }) =>
    apiRequest<Record<string, any>>('/api/csv-import/start', { method: 'POST', body: payload }),
  downloadCsvRetry: (id: string) =>
    apiDownload(`/api/csv-import/${encodeURIComponent(id)}/retry`, `retry-${id}.csv`),
  discardCsvImport: (id: string) =>
    apiRequest<{ ok: boolean }>(`/api/csv-import/${encodeURIComponent(id)}`, { method: 'DELETE' }),

  listInboxTasks: () => apiRequest<any[]>('/api/schedules/inbox/tasks'),
  createInboxTask: (payload: Record<string, any>) =>
    apiRequest<any>('/api/schedules/inbox/tasks', { method: 'POST', body: payload }),
  inboxAction: (id: string, action: 'scan' | 'pause' | 'resume' | 'delete') =>
    apiRequest<any>(`/api/schedules/inbox/tasks/${encodeURIComponent(id)}/${action}`, { method: 'POST', body: {} }),

  // Audit & Config Backup
  queryAudit: (params: { username?: string; from?: number; to?: number }) => {
    const q = new URLSearchParams();
    if (params.username) q.set('username', params.username);
    if (params.from !== undefined) q.set('from', String(params.from));
    if (params.to !== undefined) q.set('to', String(params.to));
    const qs = q.toString();
    return apiRequest<AuditEntry[]>(`/api/audit${qs ? `?${qs}` : ''}`);
  },
  exportAudit: (params: { username?: string; from?: number; to?: number }) => {
    const q = new URLSearchParams({ export: 'true' });
    if (params.username) q.set('username', params.username);
    if (params.from !== undefined) q.set('from', String(params.from));
    if (params.to !== undefined) q.set('to', String(params.to));
    return apiDownload(`/api/audit?${q.toString()}`, 'datasyncpilot-audit.json');
  },
  exportConfigBackup: () => apiDownload('/api/config/backup', 'datasyncpilot-config-backup.json'),
  previewConfigBackup: (backup: unknown) =>
    apiRequest<Record<string, unknown>>('/api/config/backup/preview', { method: 'POST', body: backup }),
  importConfigBackup: (backup: unknown) =>
    apiRequest<Record<string, unknown>>('/api/config/backup', { method: 'POST', body: backup }),
};
