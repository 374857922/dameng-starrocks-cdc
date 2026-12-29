<template>
  <div>
    <div class="dsp-page-header">
      <div>
        <h1 class="dsp-page-title">平台概览</h1>
        <p class="dsp-page-subtitle">实时掌握数据源连通、同步作业健康度与控制器高可用状态</p>
      </div>
      <div class="dsp-toolbar-right">
        <el-button :loading="loading" @click="loadAll">
          <el-icon style="margin-right: 4px"><Refresh /></el-icon>
          刷新数据
        </el-button>
        <el-button type="primary" @click="router.push('/datasources')">
          <el-icon style="margin-right: 4px"><Plus /></el-icon>
          管理数据源
        </el-button>
      </div>
    </div>

    <el-skeleton :loading="loading && !summary" animated :rows="3">
      <div class="kpi-grid">
        <div class="dsp-card dsp-card-interactive kpi-card" @click="router.push('/datasources')">
          <div class="kpi-top">
            <span class="kpi-label">数据源总数</span>
            <el-icon class="kpi-icon"><Coin /></el-icon>
          </div>
          <div class="kpi-value tabular-nums">{{ summary?.totalDataSources ?? 0 }}</div>
          <div class="kpi-sub">源端 / 目标端统一托管</div>
        </div>

        <div class="dsp-card dsp-card-interactive kpi-card" @click="router.push('/tasks')">
          <div class="kpi-top">
            <span class="kpi-label">同步任务总数</span>
            <el-icon class="kpi-icon"><Connection /></el-icon>
          </div>
          <div class="kpi-value tabular-nums">{{ summary?.totalTasks ?? 0 }}</div>
          <div class="kpi-sub">含实时 CDC 作业</div>
        </div>

        <div class="dsp-card dsp-card-interactive kpi-card" @click="router.push('/tasks')">
          <div class="kpi-top">
            <span class="kpi-label">运行中任务</span>
            <el-icon class="kpi-icon kpi-icon-ok"><CircleCheck /></el-icon>
          </div>
          <div class="kpi-value tabular-nums">{{ summary?.runningTasks ?? 0 }}</div>
          <div class="kpi-sub">实时增量流转中</div>
        </div>

        <div class="dsp-card dsp-card-interactive kpi-card" @click="router.push('/monitor')">
          <div class="kpi-top">
            <span class="kpi-label">异常 / 退避恢复</span>
            <el-icon class="kpi-icon" :class="{ 'kpi-icon-warn': failedOrHealingCount > 0 }">
              <Warning />
            </el-icon>
          </div>
          <div class="kpi-value tabular-nums">{{ failedOrHealingCount }}</div>
          <div class="kpi-sub">
            {{ auth.health?.haEnabled ? `HA ${auth.health.controllerRole}` : '单机控制模式' }}
          </div>
        </div>
      </div>
    </el-skeleton>

    <div class="dash-main-grid">
      <div class="dsp-card dash-panel">
        <div class="panel-head">
          <div>
            <h2>实时同步任务状态</h2>
            <span class="panel-sub">共 {{ filteredTasks.length }} 个任务</span>
          </div>
          <div class="dsp-toolbar-right">
            <el-select v-model="statusFilter" size="small" style="width: 128px">
              <el-option label="全部状态" value="ALL" />
              <el-option label="运行中" value="RUNNING" />
              <el-option label="异常 / 退避" value="FAILED" />
              <el-option label="已停止" value="STOPPED" />
            </el-select>
            <el-input
              v-model="keyword"
              size="small"
              clearable
              placeholder="搜索任务名 / 数据源"
              style="width: 200px"
            />
          </div>
        </div>

        <el-table :data="pagedTasks" stripe style="width: 100%" empty-text="暂无同步任务">
          <el-table-column prop="name" label="任务名称" min-width="180" show-overflow-tooltip />
          <el-table-column label="同步链路" min-width="220" show-overflow-tooltip>
            <template #default="{ row }">
              <span>{{ row.sourceName || row.sourceId }}</span>
              <span class="route-arrow">→</span>
              <span>{{ row.sinkName || row.sinkId }}</span>
            </template>
          </el-table-column>
          <el-table-column label="表数量" width="90" align="right">
            <template #default="{ row }">
              <span class="tabular-nums">{{ row.tables?.length || 0 }}</span>
            </template>
          </el-table-column>
          <el-table-column label="状态" width="130">
            <template #default="{ row }">
              <el-tag size="small" :type="statusTagType(taskStatus(row))" effect="plain">
                {{ statusLabel(row) }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column label="异常 / 退避提示" min-width="200" show-overflow-tooltip>
            <template #default="{ row }">
              <span class="error-hint">{{ row.runtime?.errorMessage || '-' }}</span>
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
            <h2>任务运行态分布</h2>
          </div>
          <DonutStatusChart :items="taskDonutItems" center-label="同步任务" />
        </div>

        <div class="dsp-card dash-panel">
          <div class="panel-head">
            <h2>控制器与节点</h2>
            <el-tag size="small" type="success" effect="plain">
              {{ auth.health?.status || 'UP' }}
            </el-tag>
          </div>
          <el-descriptions :column="1" size="small" border>
            <el-descriptions-item label="运行版本">
              {{ auth.health?.edition === 'core' ? 'Core 精简镜像' : 'Full 完整镜像' }}
            </el-descriptions-item>
            <el-descriptions-item label="控制器角色">
              {{ auth.health?.controllerRole || 'STANDALONE' }}
            </el-descriptions-item>
            <el-descriptions-item label="节点标识">
              <span class="mono">{{ auth.health?.controllerNodeId || 'local' }}</span>
            </el-descriptions-item>
            <el-descriptions-item label="在线 Worker">
              <span class="tabular-nums">{{ onlineWorkerCount }} / {{ workers.length }}</span>
            </el-descriptions-item>
          </el-descriptions>
        </div>

        <div class="dsp-card dash-panel">
          <div class="panel-head">
            <h2>快捷入口</h2>
          </div>
          <div class="quick-links">
            <div class="quick-link" @click="router.push('/datasources')">
              <span>新增数据源与 CDC 体检</span>
              <el-icon><ArrowRight /></el-icon>
            </div>
            <div class="quick-link" @click="router.push('/tasks')">
              <span>配置实时 CDC 同步任务</span>
              <el-icon><ArrowRight /></el-icon>
            </div>
            <div class="quick-link" @click="router.push('/non-cdc')">
              <span>JDBC 定时批同步与 API 拉取</span>
              <el-icon><ArrowRight /></el-icon>
            </div>
            <div class="quick-link" @click="router.push('/tidb-mirror')">
              <span>TiDB 同集群跨库增量同步</span>
              <el-icon><ArrowRight /></el-icon>
            </div>
            <div class="quick-link" @click="router.push('/monitor')">
              <span>告警通知中心与数据核验</span>
              <el-icon><ArrowRight /></el-icon>
            </div>
            <div class="quick-link" @click="router.push('/security')">
              <span>审计日志查询与配置备份</span>
              <el-icon><ArrowRight /></el-icon>
            </div>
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
import {
  ArrowRight,
  CircleCheck,
  Coin,
  Connection,
  Plus,
  Refresh,
  Warning,
} from '@element-plus/icons-vue';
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

function statusTagType(status: string): 'success' | 'danger' | 'warning' | 'info' {
  if (status === 'RUNNING') return 'success';
  if (status === 'FAILED') return 'danger';
  if (status === 'STARTING' || status === 'RESTARTING' || status === 'QUEUED') return 'warning';
  return 'info';
}

function statusLabel(t: SyncTaskSummary): string {
  const s = taskStatus(t);
  if (s === 'FAILED' && t.runtime?.autoHealScheduled) {
    return `退避重连 #${t.runtime.autoHealAttempt || 1}`;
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
    { label: '运行中', value: running, color: 'var(--el-color-success)' },
    { label: '已停止', value: stopped, color: 'var(--dsp-text-muted)' },
    { label: '异常/退避', value: failed, color: 'var(--el-color-danger)' },
    { label: '启动/其他', value: other, color: 'var(--el-color-warning)' },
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
.kpi-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 16px;
  margin-bottom: 20px;
}

@media (max-width: 1100px) {
  .kpi-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

.kpi-card {
  padding: 18px 20px;
  cursor: pointer;
}

.kpi-top {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 10px;
}

.kpi-label {
  font-size: 13px;
  color: var(--dsp-text-secondary);
}

.kpi-icon {
  font-size: 18px;
  color: var(--dsp-text-muted);
}

.kpi-icon-ok {
  color: var(--dsp-success);
}

.kpi-icon-warn {
  color: var(--dsp-danger);
}

.kpi-value {
  font-size: 28px;
  font-weight: 600;
  color: var(--dsp-text);
  line-height: 1.2;
}

.kpi-sub {
  margin-top: 6px;
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.dash-main-grid {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 320px;
  gap: 16px;
  align-items: start;
}

@media (max-width: 1180px) {
  .dash-main-grid {
    grid-template-columns: minmax(0, 1fr);
  }
}

.dash-panel {
  padding: 18px 20px;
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

.panel-head h2 {
  margin: 0;
  font-size: 15px;
  font-weight: 600;
  color: var(--dsp-text);
}

.panel-sub {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.route-arrow {
  margin: 0 6px;
  color: var(--dsp-text-muted);
}

.error-hint {
  font-size: 12px;
  color: var(--dsp-text-secondary);
}

.page-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.quick-links {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.quick-link {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 10px 12px;
  border-radius: 6px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
  color: var(--dsp-text);
  font-size: 13px;
  cursor: pointer;
  transition: border-color 0.16s var(--dsp-ease), transform 0.16s var(--dsp-ease);
}

.quick-link:hover {
  border-color: var(--dsp-border-hover);
  transform: translateX(2px);
}
</style>
