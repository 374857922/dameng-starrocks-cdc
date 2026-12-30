<template>
  <div>
    <div class="dsp-page-header">
      <div>
        <h1 class="dsp-page-title">实时同步任务</h1>
        <p class="dsp-page-subtitle tabular-nums">共 {{ tasks.length }} 个任务</p>
      </div>
      <div class="dsp-toolbar-right">
        <el-switch v-model="autoRefresh" active-text="自动刷新" size="small" />
        <el-button :loading="loading" @click="loadAll">
          <el-icon style="margin-right: 4px"><Refresh /></el-icon>
          刷新
        </el-button>
        <el-button type="primary" :disabled="auth.isStandby" @click="openCreate">
          <el-icon style="margin-right: 4px"><Plus /></el-icon>
          新建同步任务
        </el-button>
      </div>
    </div>

    <div class="dsp-card tasks-panel">
      <div class="dsp-toolbar">
        <div class="dsp-toolbar-left">
          <el-input
            v-model="keyword"
            clearable
            placeholder="搜索任务名 / 源库 / 目标库 / 表名"
            style="width: 260px"
            :prefix-icon="Search"
          />
          <el-select v-model="statusFilter" style="width: 140px">
            <el-option label="全部状态" value="ALL" />
            <el-option label="运行中" value="RUNNING" />
            <el-option label="异常 / 退避" value="FAILED" />
            <el-option label="已停止" value="STOPPED" />
          </el-select>
        </div>

        <div class="dsp-toolbar-right">
          <template v-if="selectedIds.length > 0">
            <span class="selected-hint tabular-nums">已选 {{ selectedIds.length }} 项</span>
            <el-button size="small" type="success" plain :disabled="auth.isStandby" @click="batchAction('start')">
              批量启动
            </el-button>
            <el-button size="small" type="warning" plain :disabled="auth.isStandby" @click="batchAction('stop')">
              批量停止
            </el-button>
          </template>
        </div>
      </div>

      <el-table
        :data="pagedTasks"
        stripe
        style="width: 100%"
        empty-text="暂无同步任务，点击右上角「新建同步任务」创建"
        @selection-change="onSelectionChange"
      >
        <el-table-column type="selection" width="46" />
        <el-table-column label="任务名称" min-width="200" show-overflow-tooltip>
          <template #default="{ row }">
            <div class="task-name-cell">
              <strong>{{ row.name }}</strong>
              <span v-if="row.workerNode" class="mono worker-tag">Worker: {{ row.workerNode }}</span>
            </div>
          </template>
        </el-table-column>

        <el-table-column label="同步链路" min-width="220" show-overflow-tooltip>
          <template #default="{ row }">
            <span>{{ row.sourceName || row.sourceId }}</span>
            <span class="route-arrow">→</span>
            <span>{{ row.sinkName || row.sinkId }}</span>
          </template>
        </el-table-column>

        <el-table-column label="表 / 并行度" width="110" align="right">
          <template #default="{ row }">
            <span class="tabular-nums">{{ row.tables?.length || 0 }} 表 · P{{ row.parallelism || 1 }}</span>
          </template>
        </el-table-column>

        <el-table-column label="运行状态" width="140">
          <template #default="{ row }">
            <span class="status-inline">
              <span class="dsp-dot" :class="statusDotClass(taskStatus(row))" aria-hidden="true" />
              <span>{{ statusLabel(row) }}</span>
            </span>
          </template>
        </el-table-column>

        <el-table-column label="位点 / 异常信息" min-width="220" show-overflow-tooltip>
          <template #default="{ row }">
            <span v-if="row.runtime?.errorMessage" class="err-text">{{ row.runtime.errorMessage }}</span>
            <span v-else-if="row.runtime?.hasRetainedCheckpoint" class="muted-meta mono">
              chk-{{ row.runtime.resumeCheckpointId ?? '?' }} 可续传
            </span>
            <span v-else class="muted-meta">{{ row.startupMode || 'initial' }}</span>
          </template>
        </el-table-column>

        <el-table-column label="操作" width="280" fixed="right">
          <template #default="{ row }">
            <div class="dsp-action-row">
              <el-button
                v-if="!isTaskActive(row)"
                link
                size="small"
                class="dsp-action-btn-start"
                :disabled="auth.isStandby || row.groupContainer"
                @click="handleStart(row)"
              >
                启动
              </el-button>
              <el-button
                v-else
                link
                size="small"
                class="dsp-action-btn-stop"
                :disabled="auth.isStandby"
                @click="handleStop(row)"
              >
                停止
              </el-button>
              <el-button link size="small" class="dsp-action-btn-secondary" @click="openOps(row, 'logs')">运维</el-button>
              <el-button link size="small" class="dsp-action-btn-secondary" @click="openOps(row, 'parity')">对账</el-button>
              <el-button
                link
                size="small"
                class="dsp-action-btn-secondary"
                :disabled="auth.isStandby || isTaskActive(row)"
                @click="openEdit(row)"
              >
                编辑
              </el-button>
              <el-dropdown trigger="click" @command="handleMore(row, $event)">
                <el-button link size="small" class="dsp-action-btn-secondary">
                  更多<el-icon style="margin-left: 2px; font-size: 11px"><ArrowDown /></el-icon>
                </el-button>
                <template #dropdown>
                  <el-dropdown-menu>
                    <el-dropdown-item command="gov">体检 · 重同步 · 治理</el-dropdown-item>
                    <el-dropdown-item command="flink">Flink 算子诊断</el-dropdown-item>
                    <el-dropdown-item command="sr">StarRocks 导入运维</el-dropdown-item>
                    <el-dropdown-item command="yaml">查看 Pipeline YAML</el-dropdown-item>
                    <el-dropdown-item command="clone" :disabled="auth.isStandby">克隆 / 地市复制任务</el-dropdown-item>
                    <el-dropdown-item
                      v-if="auth.isAdmin"
                      command="migrate"
                      :disabled="auth.isStandby"
                    >
                      迁移到其他 Worker 节点
                    </el-dropdown-item>
                    <el-dropdown-item
                      v-if="auth.isAdmin"
                      command="tidb-handoff"
                      :disabled="auth.isStandby"
                    >
                      TiDB TiCDC 交接
                    </el-dropdown-item>
                    <el-dropdown-item
                      v-if="auth.isAdmin"
                      divided
                      command="reset"
                      class="dsp-dropdown-danger"
                      :disabled="auth.isStandby || isTaskActive(row)"
                    >
                      重置同步位点
                    </el-dropdown-item>
                    <el-dropdown-item
                      v-if="auth.isAdmin"
                      command="delete"
                      class="dsp-dropdown-danger"
                      :disabled="auth.isStandby || isTaskActive(row)"
                    >
                      删除任务
                    </el-dropdown-item>
                  </el-dropdown-menu>
                </template>
              </el-dropdown>
            </div>
          </template>
        </el-table-column>
      </el-table>

      <div class="dsp-pagination-bar">
        <span class="muted-meta tabular-nums">共 {{ filteredTasks.length }} 个任务</span>
        <el-pagination
          v-model:current-page="page"
          v-model:page-size="pageSize"
          :page-sizes="[10, 20, 50]"
          :total="filteredTasks.length"
          layout="sizes, prev, pager, next"
          small
          background
        />
      </div>
    </div>

    <TaskEditorDrawer
      v-model="editorOpen"
      :data-sources="dataSources"
      :editing-task="editingTask"
      @saved="loadAll"
    />

    <TaskOpsDrawer v-model="opsOpen" :task="opsTask" :initial-tab="opsTab" @changed="loadAll" />

    <!-- Clone Task Dialog -->
    <el-dialog v-model="cloneOpen" title="克隆 / 地市复制同步任务" width="480px" destroy-on-close>
      <el-form :model="cloneForm" label-position="top">
        <el-form-item label="新任务名称（留空自动追加后缀）">
          <el-input v-model="cloneForm.name" placeholder="例如：深圳-业务库同步" />
        </el-form-item>
        <div class="clone-grid-2">
          <el-form-item label="覆盖源库（可选）">
            <el-select v-model="cloneForm.sourceId" clearable filterable style="width: 100%" placeholder="默认沿用模板源库">
              <el-option v-for="d in dataSources" :key="d.id" :label="`[${d.type.toUpperCase()}] ${d.name}`" :value="d.id!" />
            </el-select>
          </el-form-item>
          <el-form-item label="覆盖目标库（可选）">
            <el-select v-model="cloneForm.sinkId" clearable filterable style="width: 100%" placeholder="默认沿用模板目标">
              <el-option v-for="d in dataSources" :key="d.id" :label="`[${d.type.toUpperCase()}] ${d.name}`" :value="d.id!" />
            </el-select>
          </el-form-item>
        </div>
        <div class="clone-grid-2">
          <el-form-item label="地市编码覆盖值（如 440300）">
            <el-input v-model="cloneForm.cityTagValue" placeholder="可选" />
          </el-form-item>
          <el-form-item label="地市名称覆盖值（如 深圳市）">
            <el-input v-model="cloneForm.cityNameValue" placeholder="可选" />
          </el-form-item>
        </div>
        <div class="clone-grid-2">
          <el-form-item label="目标库名覆盖（可选）">
            <el-input v-model="cloneForm.targetDatabase" placeholder="留空沿用模板" />
          </el-form-item>
          <el-form-item label="表前缀覆盖（可选）">
            <el-input v-model="cloneForm.tablePrefix" placeholder="留空沿用模板" />
          </el-form-item>
        </div>
        <el-checkbox v-model="cloneForm.allowSharedTarget">允许多任务写入共享目标表</el-checkbox>
      </el-form>
      <template #footer>
        <el-button @click="cloneOpen = false">取消</el-button>
        <el-button type="primary" :loading="cloning" @click="submitClone">确认克隆</el-button>
      </template>
    </el-dialog>

    <!-- TiDB TiCDC -> Kafka Handoff Dialog -->
    <el-dialog v-model="handoffOpen" title="TiDB TiCDC → Kafka 全量交接" width="500px" destroy-on-close>
      <el-form :model="handoffForm" label-position="top">
        <el-form-item label="Kafka 数据源" required>
          <el-select v-model="handoffForm.kafkaDataSourceId" filterable style="width: 100%">
            <el-option
              v-for="d in dataSources.filter((x) => (x.type || '').toLowerCase() === 'kafka')"
              :key="d.id"
              :label="`${d.name} (${d.host}:${d.port}/${d.databaseName})`"
              :value="d.id!"
            />
          </el-select>
        </el-form-item>
        <el-form-item label="一致性快照 TSO（19 位整数）" required>
          <el-input v-model="handoffForm.tso" placeholder="例如：451234567890123456" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="handoffOpen = false">关闭</el-button>
        <el-button :loading="handoffBusy" @click="submitHandoff('prepare')">1. 准备交接</el-button>
        <el-button type="primary" :loading="handoffBusy" @click="submitHandoff('confirm')">2. 确认交接</el-button>
      </template>
    </el-dialog>

    <!-- Migrate Task Worker Dialog -->
    <el-dialog v-model="migrateOpen" title="迁移任务到指定 Worker / 主控节点" width="440px" destroy-on-close>
      <el-form label-position="top">
        <el-form-item label="目标执行节点">
          <el-select v-model="migrateDestination" filterable allow-create placeholder="留空表示迁回主控节点" style="width: 100%">
            <el-option label="主控节点（本地运行）" value="" />
            <el-option
              v-for="w in workers"
              :key="w.id"
              :label="`${w.name || w.id} (${w.status}${w.maintenance ? ' · 维护中' : ''})`"
              :value="w.id"
            />
          </el-select>
        </el-form-item>
        <el-alert
          type="warning"
          :closable="false"
          show-icon
          title="迁移前请确保原节点位点已安全停止；系统将校验并转移执行归属。"
        />
      </el-form>
      <template #footer>
        <el-button @click="migrateOpen = false">取消</el-button>
        <el-button type="primary" :loading="migrating" @click="submitMigrate">确认迁移</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted, reactive, ref, watch } from 'vue';
import { ElMessage, ElMessageBox } from 'element-plus';
import { ArrowDown, Plus, Refresh, Search } from '@element-plus/icons-vue';
import { DataSourceItem, platformApi, SyncTaskConfig, SyncTaskSummary, WorkerNodeItem } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';
import { useAiCopilotStore } from '@/stores/aiCopilot';
import TaskEditorDrawer from '@/components/TaskEditorDrawer.vue';
import TaskOpsDrawer from '@/components/TaskOpsDrawer.vue';

const auth = useAuthStore();
const copilot = useAiCopilotStore();

const loading = ref(false);
const autoRefresh = ref(true);
const tasks = ref<SyncTaskSummary[]>([]);
const dataSources = ref<DataSourceItem[]>([]);
const workers = ref<WorkerNodeItem[]>([]);

const keyword = ref('');
const statusFilter = ref('ALL');
const page = ref(1);
const pageSize = ref(10);
const selectedIds = ref<string[]>([]);

const editorOpen = ref(false);
const editingTask = ref<SyncTaskConfig | null>(null);

const opsOpen = ref(false);
const opsTaskId = ref<string | null>(null);
const opsTab = ref('logs');

const cloneOpen = ref(false);
const cloneSourceId = ref('');
const cloning = ref(false);
const cloneForm = reactive({
  name: '',
  sourceId: '',
  sinkId: '',
  cityTagValue: '',
  cityNameValue: '',
  targetDatabase: '',
  tablePrefix: '',
  allowSharedTarget: false,
});

const handoffOpen = ref(false);
const handoffTaskId = ref('');
const handoffBusy = ref(false);
const handoffForm = reactive({
  kafkaDataSourceId: '',
  tso: '',
});

const migrateOpen = ref(false);
const migrateTaskId = ref('');
const migrateDestination = ref('');
const migrating = ref(false);

const opsTask = computed(() => tasks.value.find((t) => t.id === opsTaskId.value) || null);

function taskStatus(t: SyncTaskSummary): string {
  return (t.runtime?.status || t.status || 'STOPPED').toUpperCase();
}

function isTaskActive(t: SyncTaskSummary): boolean {
  return ['RUNNING', 'STARTING', 'RESTARTING', 'QUEUED', 'STOPPING'].includes(taskStatus(t));
}

function statusDotClass(status: string): string {
  if (status === 'RUNNING') return 'dsp-dot-ok';
  if (status === 'FAILED') return 'dsp-dot-err';
  if (['STARTING', 'RESTARTING', 'QUEUED', 'STOPPING'].includes(status)) return 'dsp-dot-warn';
  return '';
}

function statusLabel(t: SyncTaskSummary): string {
  const s = taskStatus(t);
  if (s === 'FAILED' && t.runtime?.autoHealScheduled) {
    return `退避自愈 #${t.runtime.autoHealAttempt || 1}`;
  }
  const map: Record<string, string> = {
    RUNNING: '运行中',
    STARTING: '启动中',
    RESTARTING: '重启中',
    STOPPING: '停止中',
    STOPPED: '已停止',
    FAILED: '异常',
    QUEUED: '排队中',
    FINISHED: '已完成',
  };
  return map[s] || s;
}

const filteredTasks = computed(() => {
  const kw = keyword.value.trim().toLowerCase();
  return tasks.value.filter((t) => {
    const s = taskStatus(t);
    if (statusFilter.value === 'RUNNING' && s !== 'RUNNING') return false;
    if (statusFilter.value === 'FAILED' && s !== 'FAILED' && !t.runtime?.autoHealScheduled) return false;
    if (statusFilter.value === 'STOPPED' && s !== 'STOPPED' && s !== 'FINISHED') return false;
    if (kw) {
      const hay = `${t.name} ${t.sourceName || ''} ${t.sinkName || ''} ${(t.tables || []).join(' ')}`.toLowerCase();
      return hay.includes(kw);
    }
    return true;
  });
});

const pagedTasks = computed(() => {
  const start = (page.value - 1) * pageSize.value;
  return filteredTasks.value.slice(start, start + pageSize.value);
});

watch([keyword, statusFilter], () => {
  page.value = 1;
});

function onSelectionChange(rows: SyncTaskSummary[]) {
  selectedIds.value = rows.map((r) => r.id);
}

function openCreate() {
  editingTask.value = null;
  editorOpen.value = true;
}

function openEdit(row: SyncTaskSummary) {
  editingTask.value = row;
  editorOpen.value = true;
}

function openOps(row: SyncTaskSummary, tab: string) {
  opsTaskId.value = row.id;
  opsTab.value = tab;
  opsOpen.value = true;
}

async function handleStart(row: SyncTaskSummary) {
  try {
    await platformApi.startTask(row.id);
    ElMessage.success(`已发送启动指令：${row.name}`);
    await loadAll();
  } catch (e: any) {
    ElMessage.error(e.message || '启动失败');
  }
}

async function handleStop(row: SyncTaskSummary) {
  try {
    await platformApi.stopTask(row.id);
    ElMessage.success(`已发送停止指令：${row.name}`);
    await loadAll();
  } catch (e: any) {
    ElMessage.error(e.message || '停止失败');
  }
}

async function batchAction(action: 'start' | 'stop') {
  if (selectedIds.value.length === 0) return;
  try {
    const rows =
      action === 'start'
        ? await platformApi.batchStartTasks(selectedIds.value)
        : await platformApi.batchStopTasks(selectedIds.value);
    const rejected = rows.filter((r) => r.status === 'REJECTED');
    if (rejected.length > 0) {
      ElMessage.warning(`已处理 ${rows.length} 个任务，其中 ${rejected.length} 个被拒绝`);
    } else {
      ElMessage.success(`批量${action === 'start' ? '启动' : '停止'}已受理`);
    }
    await loadAll();
  } catch (e: any) {
    ElMessage.error(e.message || '批量操作失败');
  }
}

async function handleMore(row: SyncTaskSummary, cmd: string) {
  if (cmd === 'gov' || cmd === 'flink' || cmd === 'sr' || cmd === 'yaml') {
    openOps(row, cmd);
    return;
  }
  if (cmd === 'migrate') {
    migrateTaskId.value = row.id;
    migrateDestination.value = row.workerNode || '';
    workers.value = await platformApi.listWorkers();
    migrateOpen.value = true;
    return;
  }
  if (cmd === 'clone') {
    cloneSourceId.value = row.id;
    Object.assign(cloneForm, {
      name: '',
      sourceId: '',
      sinkId: '',
      cityTagValue: '',
      cityNameValue: '',
      targetDatabase: '',
      tablePrefix: '',
      allowSharedTarget: false,
    });
    cloneOpen.value = true;
    return;
  }
  if (cmd === 'tidb-handoff') {
    handoffTaskId.value = row.id;
    handoffForm.kafkaDataSourceId = '';
    handoffForm.tso = '';
    handoffOpen.value = true;
    return;
  }
  if (cmd === 'reset') {
    try {
      await ElMessageBox.confirm(
        `确认清空任务「${row.name}」的保留检查点？下次启动将按启动模式重新全量/增量。`,
        '重置位点确认',
        { type: 'warning', confirmButtonText: '确认重置', cancelButtonText: '取消' }
      );
      await platformApi.resetTaskPosition(row.id);
      ElMessage.success('同步位点已重置');
      await loadAll();
    } catch (e: any) {
      if (e !== 'cancel') ElMessage.error(e.message || '重置位点失败');
    }
    return;
  }
  if (cmd === 'delete') {
    try {
      await ElMessageBox.confirm(`确认永久删除同步任务「${row.name}」？`, '删除确认', {
        type: 'warning',
        confirmButtonText: '删除',
        cancelButtonText: '取消',
      });
      await platformApi.deleteTask(row.id);
      ElMessage.success('任务已删除');
      await loadAll();
    } catch (e: any) {
      if (e !== 'cancel') ElMessage.error(e.message || '删除任务失败');
    }
  }
}

async function submitClone() {
  cloning.value = true;
  try {
    await platformApi.cloneTask(cloneSourceId.value, {
      name: cloneForm.name,
      sourceId: cloneForm.sourceId,
      sinkId: cloneForm.sinkId,
      cityTagValue: cloneForm.cityTagValue,
      cityNameValue: cloneForm.cityNameValue,
      targetDatabase: cloneForm.targetDatabase,
      tablePrefix: cloneForm.tablePrefix,
      allowSharedTarget: String(cloneForm.allowSharedTarget),
    });
    ElMessage.success('任务克隆成功');
    cloneOpen.value = false;
    await loadAll();
  } catch (e: any) {
    ElMessage.error(e.message || '克隆失败');
  } finally {
    cloning.value = false;
  }
}

async function submitMigrate() {
  migrating.value = true;
  try {
    await platformApi.migrateTask(migrateTaskId.value, migrateDestination.value);
    ElMessage.success('任务节点迁移已完成');
    migrateOpen.value = false;
    await loadAll();
  } catch (e: any) {
    ElMessage.error(e.message || '任务迁移失败');
  } finally {
    migrating.value = false;
  }
}

async function submitHandoff(phase: 'prepare' | 'confirm') {
  if (!handoffForm.tso.trim()) {
    ElMessage.warning('请填写 TSO');
    return;
  }
  handoffBusy.value = true;
  try {
    if (phase === 'prepare') {
      if (!handoffForm.kafkaDataSourceId) {
        ElMessage.warning('请选择 Kafka 数据源');
        return;
      }
      await platformApi.tiDbHandoffPrepare(handoffTaskId.value, {
        tso: handoffForm.tso.trim(),
        kafkaDataSourceId: handoffForm.kafkaDataSourceId,
      });
      ElMessage.success('已准备 TiDB 全量交接，请在全量导入完成后点击确认');
    } else {
      await platformApi.tiDbHandoffConfirm(handoffTaskId.value, { tso: handoffForm.tso.trim() });
      ElMessage.success('已确认 TiDB 全量交接，可以启动增量同步任务');
      handoffOpen.value = false;
    }
    await loadAll();
  } catch (e: any) {
    ElMessage.error(e.message || '交接操作失败');
  } finally {
    handoffBusy.value = false;
  }
}

async function loadAll(silent = false) {
  if (!silent) loading.value = true;
  try {
    const [taskList, dsList] = await Promise.all([platformApi.listTasks(), platformApi.listDataSources()]);
    tasks.value = Array.isArray(taskList) ? taskList : [];
    dataSources.value = Array.isArray(dsList) ? dsList : [];
  } catch (e: any) {
    if (!silent) ElMessage.error(e.message || '加载任务失败');
  } finally {
    if (!silent) loading.value = false;
  }
}

function applyAiDraft() {
  const cdcDraft = copilot.consumeDraft('CREATE_CDC_TASK');
  if (cdcDraft) {
    editingTask.value = {
      ...(cdcDraft as SyncTaskConfig),
      id: undefined,
    };
    editorOpen.value = true;
    ElMessage.success('已将 AI 生成的同步配置填入新建向导，请核对后保存');
    return;
  }
  const parityDraft = copilot.consumeDraft('RUN_PARITY_CHECK');
  if (parityDraft) {
    const target = tasks.value.find((t) => t.id === parityDraft.taskId);
    if (target) {
      openOps(target, 'parity');
      ElMessage.success(`已为任务「${target.name}」打开数据对账面板`);
    } else if (parityDraft.taskId) {
      ElMessage.warning(`未找到任务 ${parityDraft.taskId}，请刷新列表后手动打开对账`);
    }
  }
}

watch(
  () => copilot.pendingDraft,
  () => {
    if (copilot.pendingDraft) applyAiDraft();
  }
);

let timer: number | undefined;

onMounted(async () => {
  await loadAll();
  applyAiDraft();
  timer = window.setInterval(() => {
    if (autoRefresh.value && !editorOpen.value) {
      loadAll(true);
    }
  }, 5_000);
});

onUnmounted(() => {
  if (timer) window.clearInterval(timer);
});
</script>

<style scoped>
.tasks-panel {
  padding: 18px 20px;
}

.task-name-cell {
  display: flex;
  flex-direction: column;
  gap: 2px;
}

.worker-tag {
  font-size: 11px;
  color: var(--dsp-text-muted);
}

.route-arrow {
  margin: 0 6px;
  color: var(--dsp-text-muted);
}

.status-inline {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 12.5px;
  color: var(--dsp-text-secondary);
}

.err-text {
  font-size: 12px;
  color: var(--dsp-danger);
}

.muted-meta,
.selected-hint {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.clone-grid-2 {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 12px;
}
</style>
