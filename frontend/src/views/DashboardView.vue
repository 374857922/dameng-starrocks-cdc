<template>
  <div>
    <div class="dsp-page-header">
      <div>
        <h1 class="dsp-page-title">平台概览</h1>
        <p class="dsp-page-subtitle tabular-nums">
          {{ auth.health?.haEnabled ? `HA ${auth.health.controllerRole}` : '单机控制' }}
          · {{ summary?.runningTasks ?? 0 }}/{{ summary?.totalTasks ?? 0 }} 运行中
          · {{ onlineWorkerCount }}/{{ workers.length }} Worker 在线
        </p>
      </div>
      <div class="dsp-toolbar-right">
        <el-button :loading="loading" @click="loadAll">
          <el-icon style="margin-right: 4px"><Refresh /></el-icon>
          刷新
        </el-button>
        <el-button type="primary" @click="router.push('/datasources')">
          <el-icon style="margin-right: 4px"><Plus /></el-icon>
          新增数据源
        </el-button>
      </div>
    </div>

    <!-- Unified macOS Instrument Telemetry Strip (replaces 4 generic AI KPI boxes) -->
    <el-skeleton :loading="loading && !summary" animated :rows="2">
      <section class="dsp-telemetry-strip" aria-label="核心指标">
        <div
          class="dsp-telemetry-cell"
          role="button"
          tabindex="0"
          @click="router.push('/datasources')"
          @keydown.enter="router.push('/datasources')"
        >
          <span class="dsp-telemetry-label">
            <span class="dsp-dot" aria-hidden="true" />
            数据源
          </span>
          <strong class="dsp-telemetry-value tabular-nums">{{ summary?.totalDataSources ?? 0 }}</strong>
          <span class="dsp-telemetry-meta">源端与目标端连接</span>
        </div>

        <div
          class="dsp-telemetry-cell"
          role="button"
          tabindex="0"
          @click="router.push('/tasks')"
          @keydown.enter="router.push('/tasks')"
        >
          <span class="dsp-telemetry-label">
            <span class="dsp-dot dsp-dot-accent" aria-hidden="true" />
            同步任务
          </span>
          <strong class="dsp-telemetry-value tabular-nums">{{ summary?.totalTasks ?? 0 }}</strong>
          <span class="dsp-telemetry-meta">已配置实时管道</span>
        </div>

        <div
          class="dsp-telemetry-cell"
          role="button"
          tabindex="0"
          @click="router.push('/tasks')"
          @keydown.enter="router.push('/tasks')"
        >
          <span class="dsp-telemetry-label">
            <span class="dsp-dot dsp-dot-ok" aria-hidden="true" />
            运行中
          </span>
          <strong class="dsp-telemetry-value tabular-nums">{{ summary?.runningTasks ?? 0 }}</strong>
          <span class="dsp-telemetry-meta">增量实时流转</span>
        </div>

        <div
          class="dsp-telemetry-cell"
          role="button"
          tabindex="0"
          @click="router.push('/monitor')"
          @keydown.enter="router.push('/monitor')"
        >
          <span class="dsp-telemetry-label">
            <span class="dsp-dot" :class="failedOrHealingCount > 0 ? 'dsp-dot-err' : ''" aria-hidden="true" />
            异常 / 退避
          </span>
          <strong class="dsp-telemetry-value tabular-nums" :class="{ 'val-err': failedOrHealingCount > 0 }">
            {{ failedOrHealingCount }}
          </strong>
          <span class="dsp-telemetry-meta">
            {{ failedOrHealingCount > 0 ? '需关注异常日志' : '当前无异常作业' }}
          </span>
        </div>
      </section>
    </el-skeleton>

    <div class="dash-main-grid">
      <div class="dsp-card dash-panel">
        <div class="panel-head">
          <div class="panel-head-title">
            <h2>实时同步任务</h2>
            <span class="panel-count tabular-nums">{{ filteredTasks.length }}</span>
          </div>
          <div class="dsp-toolbar-right">
            <el-select v-model="statusFilter" size="small" style="width: 118px">
              <el-option label="全部状态" value="ALL" />
              <el-option label="运行中" value="RUNNING" />
              <el-option label="异常 / 退避" value="FAILED" />
              <el-option label="已停止" value="STOPPED" />
            </el-select>
            <el-input
              v-model="keyword"
              size="small"
              clearable
              placeholder="搜索任务或数据源"
              style="width: 196px"
            />
          </div>
        </div>

        <el-table :data="pagedTasks" style="width: 100%" empty-text="暂无同步任务">
          <el-table-column prop="name" label="任务名称" min-width="170" show-overflow-tooltip>
            <template #default="{ row }">
              <span class="row-title">{{ row.name }}</span>
            </template>
          </el-table-column>
          <el-table-column label="同步链路" min-width="210" show-overflow-tooltip>
            <template #default="{ row }">
              <span>{{ row.sourceName || row.sourceId }}</span>
              <span class="route-arrow">→</span>
              <span>{{ row.sinkName || row.sinkId }}</span>
            </template>
          </el-table-column>
          <el-table-column label="表数" width="76" align="right">
            <template #default="{ row }">
              <span class="tabular-nums muted-val">{{ row.tables?.length || 0 }}</span>
            </template>
          </el-table-column>
          <el-table-column label="状态" width="124">
            <template #default="{ row }">
              <span class="status-inline">
                <span class="dsp-dot" :class="statusDotClass(taskStatus(row))" aria-hidden="true" />
                <span>{{ statusLabel(row) }}</span>
              </span>
            </template>
          </el-table-column>
          <el-table-column label="异常信息" min-width="180" show-overflow-tooltip>
            <template #default="{ row }">
              <span :class="row.runtime?.errorMessage ? 'error-hint' : 'muted-val'">
                {{ row.runtime?.errorMessage || '—' }}
              </span>
            </template>
          </el-table-column>
        </el-table>

        <div class="dsp-pagination-bar">
          <span class="page-meta tabular-nums">
            第 {{ page }} / {{ Math.max(1, Math.ceil(filteredTasks.length / pageSize)) }} 页
          </span>
          <el-pagination
            v-model:current-page="page"
            v-model:page-size="pageSize"
            :page-sizes="[8, 15, 30]"
            :total="filteredTasks.length"
            layout="sizes, prev, pager, next"
            small
            background
          />
        </div>
      </div>

      <div class="dash-side-stack">
        <div class="dsp-card dash-panel">
          <div class="panel-head">
            <h2>运行态分布</h2>
          </div>
          <DonutStatusChart :items="taskDonutItems" center-label="任务总数" />
        </div>

        <div class="dsp-card dash-panel">
          <div class="panel-head">
            <h2>控制器状态</h2>
            <span class="status-inline">
              <span class="dsp-dot dsp-dot-ok" aria-hidden="true" />
              <span class="muted-val">{{ auth.health?.status || 'UP' }}</span>
            </span>
          </div>
          <dl class="apple-kv-list">
            <div class="apple-kv-row">
              <dt>运行版本</dt>
              <dd>{{ auth.health?.edition === 'core' ? 'Core 精简版' : 'Full 完整版' }}</dd>
            </div>
            <div class="apple-kv-row">
              <dt>控制器角色</dt>
              <dd>{{ auth.health?.controllerRole || 'STANDALONE' }}</dd>
            </div>
            <div class="apple-kv-row">
              <dt>节点标识</dt>
              <dd class="mono">{{ auth.health?.controllerNodeId || 'local' }}</dd>
            </div>
            <div class="apple-kv-row">
              <dt>在线 Worker</dt>
              <dd class="tabular-nums">{{ onlineWorkerCount }} / {{ workers.length }}</dd>
            </div>
          </dl>
        </div>

        <div class="dsp-card quick-links-card">
          <div class="quick-links-head">快捷前往</div>
          <div class="quick-links">
            <button type="button" class="quick-link" @click="router.push('/datasources')">
              <span>数据源与 CDC 体检</span>
              <el-icon><ArrowRight /></el-icon>
            </button>
            <button type="button" class="quick-link" @click="router.push('/tasks')">
              <span>实时 CDC 同步任务</span>
              <el-icon><ArrowRight /></el-icon>
            </button>
            <button type="button" class="quick-link" @click="router.push('/non-cdc')">
              <span>无日志 JDBC 定时批同步</span>
              <el-icon><ArrowRight /></el-icon>
            </button>
            <button type="button" class="quick-link" @click="router.push('/tidb-mirror')">
              <span>TiDB 跨库增量同步</span>
              <el-icon><ArrowRight /></el-icon>
            </button>
            <button type="button" class="quick-link" @click="router.push('/monitor')">
              <span>实时日志与告警通知</span>
              <el-icon><ArrowRight /></el-icon>
            </button>
            <button type="button" class="quick-link" @click="router.push('/security')">
              <span>安全审计与 AI 模型设置</span>
              <el-icon><ArrowRight /></el-icon>
            </button>
          </div>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref, watch } from 'vue';
import { useRouter } from 'vue-router';
import { ElMessage } from 'element-plus';
import { ArrowRight, Plus, Refresh } from '@element-plus/icons-vue';
import {
  DashboardSummary,
  platformApi,
  SyncTaskSummary,
  WorkerNodeItem,
} from '@/api/platform';
import { useAuthStore } from '@/stores/auth';
import DonutStatusChart, { DonutItem } from '@/components/DonutStatusChart.vue';

const router = useRouter();
const auth = useAuthStore();

const loading = ref(false);
const summary = ref<DashboardSummary | null>(null);
const tasks = ref<SyncTaskSummary[]>([]);
const workers = ref<WorkerNodeItem[]>([]);

const statusFilter = ref('ALL');
const keyword = ref('');
const page = ref(1);
const pageSize = ref(8);

function taskStatus(t: SyncTaskSummary): string {
  return (t.runtime?.status || t.status || 'STOPPED').toUpperCase();
}

function statusDotClass(status: string): string {
  if (status === 'RUNNING') return 'dsp-dot-ok';
  if (status === 'FAILED') return 'dsp-dot-err';
  if (status === 'STARTING' || status === 'RESTARTING' || status === 'QUEUED') return 'dsp-dot-warn';
  return '';
}

function statusLabel(t: SyncTaskSummary): string {
  const s = taskStatus(t);
  if (s === 'FAILED' && t.runtime?.autoHealScheduled) {
    return `退避 #${t.runtime.autoHealAttempt || 1}`;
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

const failedOrHealingCount = computed(() =>
  tasks.value.filter((t) => taskStatus(t) === 'FAILED' || Boolean(t.runtime?.autoHealScheduled)).length
);

const taskDonutItems = computed<DonutItem[]>(() => {
  let running = 0;
  let failed = 0;
  let stopped = 0;
  let other = 0;
  for (const t of tasks.value) {
    const s = taskStatus(t);
    if (s === 'RUNNING') running++;
    else if (s === 'FAILED' || t.runtime?.autoHealScheduled) failed++;
    else if (s === 'STOPPED' || s === 'FINISHED') stopped++;
    else other++;
  }
  return [
    { label: '运行中', value: running, color: 'var(--dsp-success-dot)' },
    { label: '已停止', value: stopped, color: 'var(--dsp-text-muted)' },
    { label: '异常/退避', value: failed, color: 'var(--dsp-danger-dot)' },
    { label: '启动/其他', value: other, color: 'var(--dsp-warning-dot)' },
  ];
});

const onlineWorkerCount = computed(() =>
  workers.value.filter((w) => (w.status || '').toUpperCase() === 'ONLINE').length
);

const filteredTasks = computed(() => {
  const kw = keyword.value.trim().toLowerCase();
  return tasks.value.filter((t) => {
    const s = taskStatus(t);
    if (statusFilter.value === 'RUNNING' && s !== 'RUNNING') return false;
    if (statusFilter.value === 'FAILED' && s !== 'FAILED' && !t.runtime?.autoHealScheduled) return false;
    if (statusFilter.value === 'STOPPED' && s !== 'STOPPED' && s !== 'FINISHED') return false;
    if (kw) {
      const hay = `${t.name} ${t.sourceName || ''} ${t.sinkName || ''}`.toLowerCase();
      return hay.includes(kw);
    }
    return true;
  });
});

const pagedTasks = computed(() => {
  const start = (page.value - 1) * pageSize.value;
  return filteredTasks.value.slice(start, start + pageSize.value);
});

watch([statusFilter, keyword], () => {
  page.value = 1;
});

async function loadAll() {
  loading.value = true;
  try {
    const [dash, taskList, workerList] = await Promise.all([
      platformApi.dashboard(),
      platformApi.listTasks(),
      platformApi.listWorkers(),
    ]);
    summary.value = dash;
    tasks.value = Array.isArray(taskList) ? taskList : [];
    workers.value = Array.isArray(workerList) ? workerList : [];
  } catch (e: any) {
    ElMessage.error(e.message || '加载概览数据失败');
  } finally {
    loading.value = false;
  }
}

onMounted(() => {
  loadAll();
});
</script>

<style scoped>
.val-err {
  color: var(--dsp-danger);
}

.dash-main-grid {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 316px;
  gap: 18px;
  align-items: start;
}

@media (max-width: 1180px) {
  .dash-main-grid {
    grid-template-columns: minmax(0, 1fr);
  }
}

.dash-panel {
  padding: 18px 22px;
  min-width: 0;
  overflow: hidden;
}

.dash-side-stack {
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.panel-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 14px;
  flex-wrap: wrap;
}

.panel-head-title {
  display: flex;
  align-items: baseline;
  gap: 8px;
}

.panel-head h2 {
  margin: 0;
  font-size: 14.5px;
  font-weight: 600;
  letter-spacing: -0.015em;
  color: var(--dsp-text);
}

.panel-count {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.row-title {
  font-weight: 500;
  color: var(--dsp-text);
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

.muted-val {
  color: var(--dsp-text-muted);
  font-size: 12.5px;
}

.error-hint {
  font-size: 12px;
  color: var(--dsp-danger);
}

.page-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

/* Native Apple Settings Hairline Key-Value List */
.apple-kv-list {
  margin: 0;
  padding: 0;
}

.apple-kv-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 9px 0;
  font-size: 12.5px;
}

.apple-kv-row + .apple-kv-row {
  border-top: 0.5px solid var(--dsp-separator);
}

.apple-kv-row dt {
  color: var(--dsp-text-muted);
}

.apple-kv-row dd {
  margin: 0;
  color: var(--dsp-text);
  font-weight: 500;
  text-align: right;
}

/* Single-layer Apple Grouped List (NO card-inside-card) */
.quick-links-card {
  overflow: hidden;
}

.quick-links-head {
  padding: 14px 20px 8px;
  font-size: 12px;
  font-weight: 600;
  color: var(--dsp-text-muted);
}

.quick-links {
  display: flex;
  flex-direction: column;
}

.quick-link {
  width: 100%;
  border: none;
  background: transparent;
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 11px 20px;
  color: var(--dsp-text);
  font-size: 13px;
  font-weight: 450;
  cursor: pointer;
  position: relative;
  text-align: left;
  transition: background-color 0.14s var(--dsp-ease-fast);
}

.quick-link + .quick-link::before {
  content: '';
  position: absolute;
  top: 0;
  left: 20px;
  right: 0;
  height: 0.5px;
  background: var(--dsp-separator);
}

.quick-link .el-icon {
  font-size: 13px;
  color: var(--dsp-text-muted);
  transition: transform 0.14s var(--dsp-ease-fast), color 0.14s var(--dsp-ease-fast);
}

.quick-link:hover {
  background: var(--dsp-hover);
}

.quick-link:hover .el-icon {
  color: var(--dsp-text);
  transform: translateX(2px);
}
</style>
