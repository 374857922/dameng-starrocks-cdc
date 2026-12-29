<template>
  <div>
    <!-- 1. Workers Management -->
    <div v-if="mode === 'workers'">
      <div class="dsp-toolbar">
        <div class="dsp-toolbar-left">
          <span class="muted-meta">管理分布式 Worker 执行节点、维护模式切换与热重载集群配置</span>
        </div>
        <div class="dsp-toolbar-right">
          <el-button size="small" :loading="workersLoading" @click="loadWorkers">刷新节点</el-button>
          <el-button
            v-if="auth.isAdmin"
            type="primary"
            size="small"
            :loading="workersReloading"
            :disabled="auth.isStandby"
            @click="reloadWorkers"
          >
            热重载 Worker 配置
          </el-button>
        </div>
      </div>

      <el-table :data="workers" stripe style="width: 100%" empty-text="当前为单机主控模式，未配置远程 Worker 节点">
        <el-table-column prop="id" label="节点 ID" width="160">
          <template #default="{ row }"><span class="mono">{{ row.id }}</span></template>
        </el-table-column>
        <el-table-column prop="name" label="名称" min-width="140" />
        <el-table-column prop="url" label="服务地址" min-width="200">
          <template #default="{ row }"><span class="mono">{{ row.url || '-' }}</span></template>
        </el-table-column>
        <el-table-column label="状态" width="110">
          <template #default="{ row }">
            <el-tag size="small" :type="row.status === 'ONLINE' ? 'success' : 'danger'" effect="plain">
              {{ row.status }}
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column label="运行任务数" width="110" align="right">
          <template #default="{ row }"><span class="tabular-nums">{{ row.runningTasks ?? 0 }}</span></template>
        </el-table-column>
        <el-table-column label="维护模式" width="130" align="center">
          <template #default="{ row }">
            <el-switch
              :model-value="Boolean(row.maintenance)"
              :disabled="!auth.isAdmin || auth.isStandby"
              @change="toggleMaintenance(row.id, Boolean($event))"
            />
          </template>
        </el-table-column>
      </el-table>
    </div>

    <!-- 2. Source Table Coverage Audit & Onboarding -->
    <div v-else-if="mode === 'coverage'">
      <div class="dsp-toolbar">
        <div class="dsp-toolbar-left">
          <el-select v-model="covSourceId" filterable placeholder="选择源数据源" style="width: 240px">
            <el-option v-for="d in dataSources" :key="d.id" :label="`[${d.type.toUpperCase()}] ${d.name}`" :value="d.id!" />
          </el-select>
          <el-input v-model="covSchema" clearable placeholder="Schema（可选）" style="width: 160px" />
          <el-button type="primary" :loading="covLoading" :disabled="!covSourceId" @click="scanCoverage">
            扫描覆盖率
          </el-button>
        </div>
      </div>

      <template v-if="covRows.length > 0">
        <div class="cov-summary">
          <div class="cov-pill"><span>源库总表</span><strong class="tabular-nums">{{ covRows.length }}</strong></div>
          <div class="cov-pill"><span>已覆盖 (COVERED)</span><strong class="tabular-nums">{{ covCoveredCount }}</strong></div>
          <div class="cov-pill"><span>未覆盖新表 (UNMANAGED)</span><strong class="tabular-nums">{{ covUncovered.length }}</strong></div>
        </div>

        <div v-if="auth.isAdmin && covUncovered.length" class="onboard-box">
          <div class="grid-3">
            <el-select v-model="onboardForm.templateId" filterable placeholder="选择参考模板任务" style="width: 100%">
              <el-option v-for="t in tasks" :key="t.id" :label="t.name" :value="t.id" />
            </el-select>
            <el-input v-model="onboardForm.name" placeholder="新接入子任务名称" />
            <div style="display: flex; gap: 8px">
              <el-button :loading="onboardBusy" :disabled="!onboardForm.templateId || !selectedCovTables.length" @click="previewOnboard">
                新表预检 ({{ selectedCovTables.length }})
              </el-button>
              <el-button
                type="primary"
                :loading="onboardBusy"
                :disabled="!onboardPreview || auth.isStandby"
                @click="applyOnboard"
              >
                一键生成覆盖任务组
              </el-button>
            </div>
          </div>
          <pre v-if="onboardPreview" class="code-box mono">{{ JSON.stringify(onboardPreview, null, 2) }}</pre>
        </div>

        <el-table
          :data="covRows"
          size="small"
          stripe
          max-height="360"
          style="width: 100%; margin-top: 12px"
          @selection-change="onCovSelect"
        >
          <el-table-column type="selection" width="44" :selectable="(r: any) => r.state === 'UNMANAGED'" />
          <el-table-column prop="table" label="源表" min-width="200">
            <template #default="{ row }"><span class="mono">{{ row.table }}</span></template>
          </el-table-column>
          <el-table-column label="覆盖状态" width="130">
            <template #default="{ row }">
              <el-tag
                size="small"
                :type="row.state === 'COVERED' ? 'success' : row.state === 'UNMANAGED' ? 'warning' : 'danger'"
                effect="plain"
              >
                {{ row.state }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column label="关联任务" min-width="200" show-overflow-tooltip>
            <template #default="{ row }">{{ (row.tasks || []).join(', ') || '-' }}</template>
          </el-table-column>
          <el-table-column label="主键" width="140" show-overflow-tooltip>
            <template #default="{ row }"><span class="mono">{{ (row.keys || []).join(', ') || '-' }}</span></template>
          </el-table-column>
        </el-table>
      </template>
      <el-empty v-else description="选择源数据源并点击「扫描覆盖率」，自动发现尚未纳入同步的新增表" />
    </div>

    <!-- 3. History Retention Policy & Sweep -->
    <div v-else>
      <div class="dsp-toolbar">
        <div class="dsp-toolbar-left">
          <span class="muted-meta">配置对账报告、已处理死信、单表重同步记录及同步趋势的本地保留周期，并支持立即按策略清理</span>
        </div>
        <div class="dsp-toolbar-right">
          <el-button size="small" :loading="retLoading" @click="loadRetention">刷新</el-button>
          <el-popconfirm title="确认立即按当前保留策略清理过期历史数据？" @confirm="sweepRetention">
            <template #reference>
              <el-button type="warning" size="small" :loading="retSweeping" :disabled="!auth.isAdmin || auth.isStandby">
                立即按策略清理
              </el-button>
            </template>
          </el-popconfirm>
        </div>
      </div>

      <div v-if="retView" class="cov-summary" style="margin-bottom: 14px">
        <div class="cov-pill"><span>对账报告数</span><strong class="tabular-nums">{{ retView.reportCount ?? 0 }}</strong></div>
        <div class="cov-pill"><span>死信磁盘占用</span><strong class="tabular-nums">{{ formatBytes(retView.dlqBytes) }}</strong></div>
        <div class="cov-pill"><span>趋势磁盘占用</span><strong class="tabular-nums">{{ formatBytes(retView.trendBytes) }}</strong></div>
        <div class="cov-pill"><span>重同步占用</span><strong class="tabular-nums">{{ formatBytes(retView.resyncBytes) }}</strong></div>
      </div>

      <el-form :model="retPolicy" label-position="top" style="max-width: 720px">
        <div class="grid-4">
          <el-form-item label="对账报告保留 (天)">
            <el-input-number v-model="retPolicy.reportDays" :min="1" :max="3650" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="已处理死信保留 (天)">
            <el-input-number v-model="retPolicy.handledIncidentDays" :min="1" :max="3650" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="已完成重同步保留 (天)">
            <el-input-number v-model="retPolicy.completedResyncDays" :min="1" :max="3650" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="同步趋势保留 (小时)">
            <el-input-number v-model="retPolicy.trendHours" :min="1" :max="8760" style="width: 100%" controls-position="right" />
          </el-form-item>
        </div>
        <el-button
          v-if="auth.isAdmin"
          type="primary"
          :loading="retSaving"
          :disabled="auth.isStandby"
          @click="saveRetention"
        >
          保存保留策略
        </el-button>
      </el-form>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue';
import { ElMessage } from 'element-plus';
import { DataSourceItem, platformApi, SyncTaskSummary, WorkerNodeItem } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';

const props = defineProps<{ mode: 'workers' | 'coverage' | 'retention' }>();
const auth = useAuthStore();

// Workers
const workersLoading = ref(false);
const workersReloading = ref(false);
const workers = ref<WorkerNodeItem[]>([]);

async function loadWorkers() {
  workersLoading.value = true;
  try {
    workers.value = await platformApi.listWorkers();
  } finally {
    workersLoading.value = false;
  }
}

async function reloadWorkers() {
  workersReloading.value = true;
  try {
    const res = await platformApi.reloadWorkers();
    ElMessage.success(`Worker 配置已重载，当前已配置 ${res?.configured ?? 0} 个节点`);
    await loadWorkers();
  } catch (e: any) {
    ElMessage.error(e.message || '重载 Worker 失败');
  } finally {
    workersReloading.value = false;
  }
}

async function toggleMaintenance(id: string, enabled: boolean) {
  try {
    await platformApi.setWorkerMaintenance(id, enabled);
    ElMessage.success(enabled ? `节点 ${id} 已进入维护模式` : `节点 ${id} 已恢复调度`);
    await loadWorkers();
  } catch (e: any) {
    ElMessage.error(e.message || '切换维护模式失败');
  }
}

// Coverage
const dataSources = ref<DataSourceItem[]>([]);
const tasks = ref<SyncTaskSummary[]>([]);
const covSourceId = ref('');
const covSchema = ref('');
const covLoading = ref(false);
const covReport = ref<Record<string, any> | null>(null);
const selectedCovTables = ref<string[]>([]);
const onboardBusy = ref(false);
const onboardPreview = ref<Record<string, any> | null>(null);
const onboardForm = reactive({ templateId: '', name: '' });

const covRows = computed<any[]>(() => {
  const r = covReport.value;
  if (!r) return [];
  if (Array.isArray(r)) return r;
  if (Array.isArray(r.rows)) return r.rows;
  return [];
});

const covCoveredCount = computed(() => covRows.value.filter((x) => x.state === 'COVERED').length);
const covUncovered = computed<string[]>(() =>
  covRows.value.filter((x) => x.state === 'UNMANAGED').map((x) => x.table)
);

function onCovSelect(rows: Array<{ table: string }>) {
  selectedCovTables.value = rows.map((r) => r.table);
}

function selectedTemplateRevision(): number {
  const tpl: any = tasks.value.find((t) => t.id === onboardForm.templateId);
  return Number(tpl?.updatedAt ?? 0);
}

async function loadCoverageMeta() {
  const [ds, ts] = await Promise.all([
    platformApi.listDataSources().catch(() => [] as DataSourceItem[]),
    platformApi.listTasks().catch(() => [] as SyncTaskSummary[]),
  ]);
  dataSources.value = ds;
  tasks.value = ts;
}

async function scanCoverage() {
  covLoading.value = true;
  onboardPreview.value = null;
  try {
    covReport.value = await platformApi.scanTableCoverage(covSourceId.value, covSchema.value.trim() || undefined);
  } catch (e: any) {
    ElMessage.error(e.message || '扫描覆盖率失败');
  } finally {
    covLoading.value = false;
  }
}

async function previewOnboard() {
  onboardBusy.value = true;
  try {
    onboardPreview.value = await platformApi.previewTableCoverage({
      templateId: onboardForm.templateId,
      name: onboardForm.name.trim() || 'coverage-onboard',
      tables: selectedCovTables.value,
      revision: selectedTemplateRevision(),
      confirm: false,
    });
  } catch (e: any) {
    ElMessage.error(e.message || '新表预检失败');
  } finally {
    onboardBusy.value = false;
  }
}

async function applyOnboard() {
  onboardBusy.value = true;
  try {
    const child = await platformApi.applyTableCoverage({
      templateId: onboardForm.templateId,
      name: onboardForm.name.trim() || 'coverage-onboard',
      tables: selectedCovTables.value,
      revision: selectedTemplateRevision(),
      confirm: true,
    });
    ElMessage.success(`已生成覆盖子任务：${child.name || child.id}`);
    onboardPreview.value = null;
    await scanCoverage();
  } catch (e: any) {
    ElMessage.error(e.message || '生成覆盖任务失败');
  } finally {
    onboardBusy.value = false;
  }
}

// History Retention
const retLoading = ref(false);
const retSaving = ref(false);
const retSweeping = ref(false);
const retView = ref<Record<string, any> | null>(null);
const retPolicy = reactive({
  reportDays: 30,
  handledIncidentDays: 30,
  completedResyncDays: 30,
  trendHours: 168,
});

function formatBytes(v?: number): string {
  if (!v) return '0 B';
  if (v < 1024) return `${v} B`;
  if (v < 1024 * 1024) return `${(v / 1024).toFixed(1)} KB`;
  return `${(v / (1024 * 1024)).toFixed(2)} MB`;
}

async function loadRetention() {
  if (!auth.isAdmin) return;
  retLoading.value = true;
  try {
    const v = await platformApi.getHistoryRetention();
    retView.value = v;
    if (v?.policy) Object.assign(retPolicy, v.policy);
  } catch (e: any) {
    ElMessage.error(e.message || '读取保留策略失败');
  } finally {
    retLoading.value = false;
  }
}

async function saveRetention() {
  retSaving.value = true;
  try {
    retView.value = await platformApi.saveHistoryRetention({ ...retPolicy });
    ElMessage.success('历史保留策略已更新');
  } catch (e: any) {
    ElMessage.error(e.message || '保存失败');
  } finally {
    retSaving.value = false;
  }
}

async function sweepRetention() {
  retSweeping.value = true;
  try {
    const res = await platformApi.sweepHistoryRetention();
    ElMessage.success(
      `清理完成：报告 ${res?.reports ?? 0}、死信 ${res?.incidents ?? 0}、重同步 ${res?.resync ?? 0}`
    );
    await loadRetention();
  } catch (e: any) {
    ElMessage.error(e.message || '清理失败');
  } finally {
    retSweeping.value = false;
  }
}

function initByMode() {
  if (props.mode === 'workers') loadWorkers();
  else if (props.mode === 'coverage') loadCoverageMeta();
  else if (props.mode === 'retention') loadRetention();
}

watch(() => props.mode, initByMode);
onMounted(initByMode);
</script>

<style scoped>
.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}
.cov-summary {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(140px, 1fr));
  gap: 10px;
}
.cov-pill {
  padding: 10px 14px;
  border-radius: var(--dsp-radius-sm);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
  display: flex;
  flex-direction: column;
  gap: 4px;
}
.cov-pill span {
  font-size: 12px;
  color: var(--dsp-text-muted);
}
.cov-pill strong {
  font-size: 16px;
}
.onboard-box {
  margin-top: 12px;
  padding: 12px;
  border-radius: var(--dsp-radius-sm);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}
.grid-3 {
  display: grid;
  grid-template-columns: repeat(3, 1fr);
  gap: 10px;
}
.grid-4 {
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: 10px;
}
.code-box {
  margin: 10px 0 0;
  padding: 10px;
  border-radius: var(--dsp-radius-sm);
  background: var(--dsp-bg);
  border: 1px solid var(--dsp-border);
  max-height: 220px;
  overflow: auto;
  font-size: 12px;
}
</style>
