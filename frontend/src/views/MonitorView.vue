<template>
  <div>
    <div class="dsp-page-header">
      <div>
        <h1 class="dsp-page-title">日志与数据核验</h1>
        <p class="dsp-page-subtitle tabular-nums">运行日志 · 质量对账报告 · 死信回放 · 告警通知</p>
      </div>
      <div class="dsp-toolbar-right">
        <el-switch v-model="autoPoll" active-text="实时轮询" size="small" />
        <el-button :loading="loading" @click="refreshActive">
          <el-icon style="margin-right: 4px"><Refresh /></el-icon>
          刷新
        </el-button>
      </div>
    </div>

    <div class="dsp-card monitor-card">
      <el-tabs v-model="activeTab">
        <!-- 1. Global Live Logs -->
        <el-tab-pane label="实时运行日志" name="logs">
          <div class="dsp-toolbar">
            <div class="dsp-toolbar-left">
              <el-select v-model="levelFilter" size="small" style="width: 120px">
                <el-option label="全部级别" value="ALL" />
                <el-option label="仅 ERROR" value="ERROR" />
                <el-option label="WARN 及以上" value="WARN" />
                <el-option label="仅 INFO" value="INFO" />
              </el-select>
              <el-input
                v-model="logKeyword"
                size="small"
                clearable
                placeholder="关键词过滤日志..."
                style="width: 240px"
                :prefix-icon="Search"
              />
              <el-checkbox v-model="autoScroll" size="small">自动滚至底部</el-checkbox>
            </div>
            <div class="dsp-toolbar-right">
              <span class="muted-meta tabular-nums">匹配 {{ filteredLogs.length }} / {{ rawLogs.length }} 行</span>
              <el-button size="small" type="primary" plain @click="askAiAnalyzeLogs">
                <el-icon style="margin-right: 4px"><MagicStick /></el-icon>
                AI 分析异常日志
              </el-button>
              <el-button size="small" @click="copyLogs">复制</el-button>
              <el-button size="small" @click="downloadLogs">下载 .log</el-button>
            </div>
          </div>

          <div ref="logBoxRef" class="terminal-box mono">
            <div v-if="filteredLogs.length === 0" class="terminal-empty">暂无匹配的日志行</div>
            <div
              v-for="(line, idx) in filteredLogs"
              :key="idx"
              class="terminal-line"
              :class="lineLevelClass(line)"
            >
              <span class="line-num tabular-nums">{{ idx + 1 }}</span>
              <span class="line-text">{{ line }}</span>
            </div>
          </div>
        </el-tab-pane>

        <!-- 2. Quality Center Reports -->
        <el-tab-pane label="质量对账报告" name="quality">
          <div class="dsp-toolbar">
            <div class="dsp-toolbar-left">
              <el-select
                v-model="selectedTaskId"
                filterable
                placeholder="选择同步任务查看对账历史"
                style="width: 280px"
                @change="loadQualityReports"
              >
                <el-option v-for="t in tasks" :key="t.id" :label="t.name" :value="t.id" />
              </el-select>
              <el-button type="primary" plain :loading="reportsLoading" :disabled="!selectedTaskId" @click="loadQualityReports">
                查询报告
              </el-button>
            </div>
          </div>

          <el-table :data="pagedReports" stripe style="width: 100%" empty-text="暂无对账历史记录">
            <el-table-column label="时间" width="175">
              <template #default="{ row }">
                <span class="mono tabular-nums">{{ formatTime(row.finishedAt || row.startedAt || row.checkedAt || row.createdAt) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="源表" min-width="180" show-overflow-tooltip>
              <template #default="{ row }">
                <span class="mono">{{ row.table || row.sourceTable || '-' }}</span>
              </template>
            </el-table-column>
            <el-table-column label="结果" width="120">
              <template #default="{ row }">
                <el-tag size="small" :type="reportTagType(row)" effect="plain">
                  {{ row.status || (row.matched ? 'MATCH' : 'DIFFERENCES') }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column label="源/目标行数" width="160" align="right">
              <template #default="{ row }">
                <span class="tabular-nums">{{ row.sourceRows ?? row.sourceCount ?? '-' }} / {{ row.targetRows ?? row.targetCount ?? '-' }}</span>
              </template>
            </el-table-column>
            <el-table-column label="差异摘要" min-width="220" show-overflow-tooltip>
              <template #default="{ row }">
                {{ row.error || row.summary || `缺失 ${row.missing ?? 0} / 多余 ${row.extra ?? 0} / 字段差异 ${row.changed ?? 0}` }}
              </template>
            </el-table-column>
            <el-table-column label="详情" width="90" align="right">
              <template #default="{ row }">
                <el-button link type="primary" size="small" @click="openDetail(row)">查看</el-button>
              </template>
            </el-table-column>
          </el-table>

          <div class="dsp-pagination-bar">
            <span class="muted-meta tabular-nums">共 {{ reports.length }} 条报告</span>
            <el-pagination
              v-model:current-page="reportPage"
              v-model:page-size="reportPageSize"
              :page-sizes="[10, 20, 50]"
              :total="reports.length"
              layout="sizes, prev, pager, next"
              small
              background
            />
          </div>
        </el-tab-pane>

        <!-- 3. Incidents / DLQ -->
        <el-tab-pane label="死信与异常事件" name="incidents">
          <div class="dsp-toolbar">
            <div class="dsp-toolbar-left">
              <el-select
                v-model="selectedTaskId"
                filterable
                placeholder="选择任务查看死信记录"
                style="width: 280px"
                @change="loadIncidents"
              >
                <el-option v-for="t in tasks" :key="t.id" :label="t.name" :value="t.id" />
              </el-select>
              <el-button type="primary" plain :loading="incidentsLoading" :disabled="!selectedTaskId" @click="loadIncidents">
                查询死信
              </el-button>
              <el-checkbox v-if="auth.isAdmin" v-model="replayQuiesced" size="small">确认目标已静默可回放</el-checkbox>
            </div>
            <div v-if="auth.isAdmin" class="dsp-toolbar-right">
              <el-button
                type="warning"
                size="small"
                :loading="replayingIncidents"
                :disabled="!incidentMeta.replayAvailable || selectedIncidentIds.length === 0 || !replayQuiesced || auth.isStandby"
                @click="replaySelectedIncidents"
              >
                批量回放已选 ({{ selectedIncidentIds.length }})
              </el-button>
            </div>
          </div>

          <el-table
            :data="pagedIncidents"
            stripe
            style="width: 100%"
            empty-text="暂无死信或异常事件"
            @selection-change="onIncidentSelectionChange"
          >
            <el-table-column v-if="auth.isAdmin" type="selection" width="44" />
            <el-table-column label="目标表" min-width="160" show-overflow-tooltip>
              <template #default="{ row }">
                <span class="mono">{{ row.incident?.table || '-' }}</span>
              </template>
            </el-table-column>
            <el-table-column label="操作类型" width="95">
              <template #default="{ row }">
                <el-tag size="small" effect="plain">{{ row.incident?.operation || '-' }}</el-tag>
              </template>
            </el-table-column>
            <el-table-column label="处理状态" width="140">
              <template #default="{ row }">
                <el-tag size="small" :type="row.handling ? 'success' : 'warning'" effect="plain">
                  {{ row.handling ? `已核验 (${row.handling.actor || 'admin'})` : '待处理' }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column label="失败原因" min-width="230" show-overflow-tooltip>
              <template #default="{ row }">
                {{ row.incident?.errorMessage || '-' }}
              </template>
            </el-table-column>
            <el-table-column label="操作" width="210" align="right">
              <template #default="{ row }">
                <el-button link type="primary" size="small" @click="openDetail(row)">详情</el-button>
                <el-button
                  v-if="auth.isAdmin && row.incident?.id"
                  link
                  type="success"
                  size="small"
                  :disabled="auth.isStandby"
                  @click="verifyIncidentRow(row.incident.id)"
                >
                  标记已核验
                </el-button>
                <el-button
                  v-if="auth.isAdmin && incidentMeta.resumeAvailable && row.incident?.id"
                  link
                  type="warning"
                  size="small"
                  :disabled="auth.isStandby"
                  @click="resumeIncidentRow(row.incident.id)"
                >
                  从此恢复
                </el-button>
              </template>
            </el-table-column>
          </el-table>

          <div class="dsp-pagination-bar">
            <span class="muted-meta tabular-nums">共 {{ incidents.length }} 条记录</span>
            <el-pagination
              v-model:current-page="incidentPage"
              v-model:page-size="incidentPageSize"
              :page-sizes="[10, 20, 50]"
              :total="incidents.length"
              layout="sizes, prev, pager, next"
              small
              background
            />
          </div>
        </el-tab-pane>
        <!-- 4. Target Database Preview & Create DB -->
        <el-tab-pane label="目标库数据预览与建库" name="preview">
          <div class="dsp-toolbar">
            <div class="dsp-toolbar-left">
              <el-select
                v-model="previewSinkId"
                filterable
                placeholder="选择目标数据源"
                style="width: 220px"
                @change="loadPreviewDbs"
              >
                <el-option
                  v-for="d in dataSources"
                  :key="d.id"
                  :label="`[${d.type.toUpperCase()}] ${d.name}`"
                  :value="d.id!"
                />
              </el-select>
              <el-select
                v-model="previewDb"
                filterable
                placeholder="选择目标库 / Schema"
                style="width: 180px"
                @change="loadPreviewTables"
              >
                <el-option v-for="db in previewDbs" :key="db" :label="db" :value="db" />
              </el-select>
              <el-select v-model="previewTable" filterable placeholder="选择目标表" style="width: 210px">
                <el-option v-for="tbl in previewTables" :key="tbl" :label="tbl" :value="tbl" />
              </el-select>
              <el-button
                type="primary"
                :loading="previewLoading"
                :disabled="!previewSinkId || !previewDb || !previewTable"
                @click="runTargetPreview"
              >
                查询前 N 行
              </el-button>
            </div>
            <div class="dsp-toolbar-right">
              <el-button
                v-if="auth.isAdmin"
                size="small"
                :disabled="!previewSinkId || auth.isStandby"
                @click="createDbOpen = true"
              >
                新建目标库
              </el-button>
            </div>
          </div>

          <el-table
            v-if="previewColumns.length > 0"
            :data="previewRows"
            stripe
            border
            size="small"
            max-height="480"
            style="width: 100%"
          >
            <el-table-column
              v-for="col in previewColumns"
              :key="col"
              :prop="col"
              :label="col"
              min-width="140"
              show-overflow-tooltip
            />
          </el-table>
          <el-empty v-else description="选择目标数据源、库与表后点击「查询前 N 行」实时抽样核验落库数据" />
        </el-tab-pane>

        <!-- 5. Alert Notification Center -->
        <el-tab-pane label="告警通知中心" name="alerts">
          <AlertCenterPanel v-if="activeTab === 'alerts'" />
        </el-tab-pane>
      </el-tabs>
    </div>

    <el-dialog v-model="createDbOpen" title="在目标数据源新建数据库 / Schema" width="400px" destroy-on-close>
      <el-input v-model="newDbName" placeholder="输入新数据库名（字母/数字/下划线）" />
      <template #footer>
        <el-button @click="createDbOpen = false">取消</el-button>
        <el-button type="primary" :loading="creatingDb" @click="submitCreateDb">确认创建</el-button>
      </template>
    </el-dialog>

    <el-drawer v-model="detailOpen" title="记录详情" size="600px">
      <pre class="detail-json mono">{{ detailJson }}</pre>
    </el-drawer>
  </div>
</template>

<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, reactive, ref, watch } from 'vue';
import { ElMessage } from 'element-plus';
import { MagicStick, Refresh, Search } from '@element-plus/icons-vue';
import { DataSourceItem, platformApi, SyncTaskSummary } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';
import { useAiCopilotStore } from '@/stores/aiCopilot';
import AlertCenterPanel from '@/components/AlertCenterPanel.vue';

const auth = useAuthStore();
const copilot = useAiCopilotStore();

function askAiAnalyzeLogs() {
  copilot.openDrawer({
    taskId: selectedTaskId.value || undefined,
    prompt: '请帮我分析最近平台运行日志里的 ERROR/WARN 异常，定位根因并给出具体排查与修复步骤。',
  });
}

const activeTab = ref('logs');
const loading = ref(false);
const autoPoll = ref(true);

// Logs
const rawLogs = ref<string[]>([]);
const levelFilter = ref('ALL');
const logKeyword = ref('');
const autoScroll = ref(true);
const logBoxRef = ref<HTMLElement | null>(null);

const filteredLogs = computed(() => {
  const kw = logKeyword.value.trim().toLowerCase();
  return rawLogs.value.filter((line) => {
    const upper = line.toUpperCase();
    if (levelFilter.value === 'ERROR' && !upper.includes('ERROR') && !upper.includes('EXCEPTION')) return false;
    if (levelFilter.value === 'WARN' && !upper.includes('WARN') && !upper.includes('ERROR') && !upper.includes('EXCEPTION')) return false;
    if (levelFilter.value === 'INFO' && !upper.includes('INFO')) return false;
    if (kw && !line.toLowerCase().includes(kw)) return false;
    return true;
  });
});

function lineLevelClass(line: string): string {
  const upper = line.toUpperCase();
  if (upper.includes('[ERROR]') || upper.includes(' ERROR ') || upper.includes('EXCEPTION')) return 'lv-error';
  if (upper.includes('[WARN]') || upper.includes(' WARN ')) return 'lv-warn';
  return 'lv-info';
}

async function loadLogs(silent = false) {
  if (!silent) loading.value = true;
  try {
    const res = await platformApi.recentLogs();
    rawLogs.value = Array.isArray(res.logs) ? res.logs : [];
    if (autoScroll.value) {
      await nextTick();
      if (logBoxRef.value) {
        logBoxRef.value.scrollTop = logBoxRef.value.scrollHeight;
      }
    }
  } catch (e: any) {
    if (!silent) ElMessage.error(e.message || '加载日志失败');
  } finally {
    if (!silent) loading.value = false;
  }
}

async function copyLogs() {
  try {
    await navigator.clipboard.writeText(filteredLogs.value.join('\n'));
    ElMessage.success('已复制日志');
  } catch {
    ElMessage.warning('复制失败');
  }
}

function downloadLogs() {
  const blob = new Blob([filteredLogs.value.join('\n')], { type: 'text/plain;charset=utf-8' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = `datasyncpilot-logs-${Date.now()}.log`;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

// Quality Reports & Incidents
const tasks = ref<SyncTaskSummary[]>([]);
const dataSources = ref<DataSourceItem[]>([]);
const selectedTaskId = ref('');

// Target DB Preview & Create DB
const previewSinkId = ref('');
const previewDbs = ref<string[]>([]);
const previewDb = ref('');
const previewTables = ref<string[]>([]);
const previewTable = ref('');
const previewLoading = ref(false);
const previewColumns = ref<string[]>([]);
const previewRows = ref<Record<string, any>[]>([]);
const createDbOpen = ref(false);
const newDbName = ref('');
const creatingDb = ref(false);

async function loadPreviewDbs() {
  previewDb.value = '';
  previewTable.value = '';
  previewTables.value = [];
  if (!previewSinkId.value) return;
  previewDbs.value = await platformApi.listTargetDatabases(previewSinkId.value);
}

async function loadPreviewTables() {
  previewTable.value = '';
  if (!previewSinkId.value || !previewDb.value) return;
  try {
    previewTables.value = await platformApi.listPreviewTargetTables(previewSinkId.value, previewDb.value);
  } catch (e: any) {
    ElMessage.error(e.message || '获取目标表列表失败');
  }
}

async function runTargetPreview() {
  if (!previewSinkId.value || !previewDb.value || !previewTable.value) return;
  previewLoading.value = true;
  try {
    const res = await platformApi.previewTargetTable(previewSinkId.value, previewDb.value, previewTable.value);
    const cols: string[] = Array.isArray(res?.columns) ? res.columns : [];
    const rawRows: any[] = Array.isArray(res?.rows) ? res.rows : [];
    previewColumns.value = cols;
    previewRows.value = rawRows.map((r) => {
      if (Array.isArray(r)) {
        const obj: Record<string, any> = {};
        cols.forEach((c, i) => {
          obj[c] = r[i];
        });
        return obj;
      }
      return r;
    });
    ElMessage.success(`已拉取 ${previewRows.value.length} 行实时数据`);
  } catch (e: any) {
    ElMessage.error(e.message || '预览目标数据失败');
  } finally {
    previewLoading.value = false;
  }
}

async function submitCreateDb() {
  if (!previewSinkId.value || !newDbName.value.trim()) return;
  creatingDb.value = true;
  try {
    await platformApi.createTargetDatabase(previewSinkId.value, newDbName.value.trim());
    ElMessage.success(`目标库 ${newDbName.value.trim()} 创建成功`);
    createDbOpen.value = false;
    newDbName.value = '';
    await loadPreviewDbs();
  } catch (e: any) {
    ElMessage.error(e.message || '建库失败');
  } finally {
    creatingDb.value = false;
  }
}
const reportsLoading = ref(false);
const reports = ref<any[]>([]);
const reportPage = ref(1);
const reportPageSize = ref(10);

const incidentsLoading = ref(false);
const incidents = ref<any[]>([]);
const incidentPage = ref(1);
const incidentPageSize = ref(10);

const pagedReports = computed(() => {
  const start = (reportPage.value - 1) * reportPageSize.value;
  return reports.value.slice(start, start + reportPageSize.value);
});

const pagedIncidents = computed(() => {
  const start = (incidentPage.value - 1) * incidentPageSize.value;
  return incidents.value.slice(start, start + incidentPageSize.value);
});

async function loadTasks() {
  try {
    const [taskList, dsList] = await Promise.all([platformApi.listTasks(), platformApi.listDataSources()]);
    tasks.value = taskList;
    dataSources.value = dsList;
    if (!selectedTaskId.value && tasks.value.length > 0) {
      selectedTaskId.value = tasks.value[0].id;
    }
  } catch {
    // Ignore
  }
}

async function loadQualityReports() {
  if (!selectedTaskId.value) return;
  reportsLoading.value = true;
  try {
    const res = await platformApi.qualityReports(selectedTaskId.value);
    reports.value = Array.isArray(res) ? res : [];
    reportPage.value = 1;
  } finally {
    reportsLoading.value = false;
  }
}

const incidentMeta = reactive({ replayAvailable: false, resumeAvailable: false });
const selectedIncidentIds = ref<string[]>([]);
const replayQuiesced = ref(false);
const replayingIncidents = ref(false);

function onIncidentSelectionChange(rows: any[]) {
  selectedIncidentIds.value = rows.map((r) => r.incident?.id).filter(Boolean);
}

async function loadIncidents() {
  if (!selectedTaskId.value) return;
  incidentsLoading.value = true;
  try {
    const res: any = await platformApi.taskIncidents(selectedTaskId.value);
    incidents.value = Array.isArray(res?.rows) ? res.rows : [];
    incidentMeta.replayAvailable = Boolean(res?.replayAvailable);
    incidentMeta.resumeAvailable = Boolean(res?.resumeAvailable);
    selectedIncidentIds.value = [];
    incidentPage.value = 1;
  } finally {
    incidentsLoading.value = false;
  }
}

async function replaySelectedIncidents() {
  if (!selectedTaskId.value || selectedIncidentIds.value.length === 0) return;
  replayingIncidents.value = true;
  try {
    const res = await platformApi.replayIncidents(selectedTaskId.value, {
      ids: selectedIncidentIds.value,
      confirmQuiesced: replayQuiesced.value,
    });
    ElMessage.success(`死信回放完成：成功 ${res?.verified ?? 0} 条，失败 ${res?.failed ?? 0} 条`);
    await loadIncidents();
  } catch (e: any) {
    ElMessage.error(e.message || '回放死信失败');
  } finally {
    replayingIncidents.value = false;
  }
}

async function verifyIncidentRow(incidentId: string) {
  if (!selectedTaskId.value) return;
  try {
    await platformApi.verifyIncident(selectedTaskId.value, incidentId);
    ElMessage.success('已标记为人工核验');
    await loadIncidents();
  } catch (e: any) {
    ElMessage.error(e.message || '操作失败');
  }
}

async function resumeIncidentRow(incidentId: string) {
  if (!selectedTaskId.value) return;
  try {
    await platformApi.resumeFromIncident(selectedTaskId.value, incidentId);
    ElMessage.success('已从此死信点恢复任务');
    await loadIncidents();
  } catch (e: any) {
    ElMessage.error(e.message || '恢复失败');
  }
}

function reportTagType(row: any): 'success' | 'warning' | 'danger' | 'info' {
  const s = String(row.status || '').toUpperCase();
  if (s === 'MATCH' || s === 'MATCHED' || s === 'PASS' || s === 'OK') return 'success';
  if (s === 'FAILED' || s === 'ERROR') return 'danger';
  return 'warning';
}

function formatTime(ts: number): string {
  if (!ts) return '-';
  const d = new Date(ts);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

const detailOpen = ref(false);
const detailJson = ref('');

function openDetail(row: unknown) {
  detailJson.value = JSON.stringify(row, null, 2);
  detailOpen.value = true;
}

function refreshActive() {
  if (activeTab.value === 'logs') loadLogs();
  else if (activeTab.value === 'quality') loadQualityReports();
  else loadIncidents();
}

watch(activeTab, (tab) => {
  if (tab === 'quality' && selectedTaskId.value) loadQualityReports();
  if (tab === 'incidents' && selectedTaskId.value) loadIncidents();
});

let pollTimer: number | undefined;

onMounted(async () => {
  await Promise.all([loadLogs(), loadTasks()]);
  pollTimer = window.setInterval(() => {
    if (autoPoll.value && activeTab.value === 'logs') {
      loadLogs(true);
    }
  }, 4_000);
});

onUnmounted(() => {
  if (pollTimer) window.clearInterval(pollTimer);
});
</script>

<style scoped>
.monitor-card {
  padding: 18px 20px;
}

.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.terminal-box {
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  border-radius: 8px;
  padding: 10px 0;
  height: 520px;
  overflow: auto;
  font-size: 12px;
  line-height: 1.65;
}

.terminal-empty {
  padding: 40px;
  text-align: center;
  color: var(--dsp-text-muted);
}

.terminal-line {
  display: flex;
  gap: 12px;
  padding: 1px 14px;
}

.terminal-line:hover {
  background: rgba(255, 255, 255, 0.03);
}

.line-num {
  width: 38px;
  flex-shrink: 0;
  text-align: right;
  color: var(--dsp-text-muted);
  user-select: none;
}

.line-text {
  white-space: pre-wrap;
  word-break: break-all;
}

.lv-info .line-text {
  color: var(--dsp-text-secondary);
}

.lv-warn .line-text {
  color: var(--dsp-warning);
}

.lv-error .line-text {
  color: var(--dsp-danger);
}

.detail-json {
  margin: 0;
  padding: 14px;
  border-radius: 8px;
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  font-size: 12px;
  max-height: calc(100vh - 120px);
  overflow: auto;
  color: var(--dsp-text-secondary);
}
</style>
