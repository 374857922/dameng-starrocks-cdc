<template>
  <div>
    <div class="dsp-page-header">
      <div>
        <h1 class="dsp-page-title">离线与定时同步</h1>
        <p class="dsp-page-subtitle tabular-nums">
          {{ jdbcTasks.length }} 个 JDBC 批任务 · {{ apiTasks.length }} 个 API 拉取 · {{ inboxTasks.length }} 个目录监听
        </p>
      </div>
      <div class="dsp-toolbar-right">
        <el-button :loading="loading" @click="loadAll">
          <el-icon style="margin-right: 4px"><Refresh /></el-icon>
          刷新全部
        </el-button>
      </div>
    </div>

    <div class="dsp-card noncdc-card">
      <el-tabs v-model="activeTab">
        <!-- 1. Unified Schedule Center -->
        <el-tab-pane label="统一调度总览" name="schedule">
          <div class="dsp-toolbar">
            <div class="dsp-toolbar-left">
              <el-input
                v-model="cronExpr"
                size="small"
                placeholder="输入 5 段 Cron 校验（例如 0 2 * * *）"
                style="width: 260px"
              />
              <el-button size="small" type="primary" plain :loading="cronLoading" @click="checkCron">
                预览执行时间
              </el-button>
            </div>
            <div class="dsp-toolbar-right">
              <el-button size="small" type="warning" plain :disabled="auth.isStandby" @click="bulkSchedule('pause-all')">
                全部暂停
              </el-button>
              <el-button size="small" type="success" plain :disabled="auth.isStandby" @click="bulkSchedule('resume-all')">
                全部恢复
              </el-button>
            </div>
          </div>

          <div v-if="cronPreviewRuns.length > 0" class="cron-preview-box">
            <span class="cron-label">未来 5 次触发（Asia/Shanghai）：</span>
            <el-tag v-for="t in cronPreviewRuns" :key="t" size="small" effect="plain" class="mono">
              {{ t }}
            </el-tag>
          </div>

          <el-table :data="pagedScheduleItems" stripe style="width: 100%" empty-text="暂无定时调度任务">
            <el-table-column prop="name" label="任务名称" min-width="180" show-overflow-tooltip />
            <el-table-column label="类型" width="120">
              <template #default="{ row }">
                <el-tag size="small" effect="plain">{{ row.kind || row.type || 'BATCH' }}</el-tag>
              </template>
            </el-table-column>
            <el-table-column label="路由" min-width="190" show-overflow-tooltip>
              <template #default="{ row }">
                <span class="mono">{{ row.route || '-' }}</span>
              </template>
            </el-table-column>
            <el-table-column label="调度规则" min-width="140">
              <template #default="{ row }">
                <span class="mono">{{ row.schedule || row.cron || (row.intervalMinutes ? `每 ${row.intervalMinutes} 分钟` : '-') }}</span>
              </template>
            </el-table-column>
            <el-table-column label="状态" width="110">
              <template #default="{ row }">
                <el-tag
                  size="small"
                  :type="row.enabled === false || row.paused ? 'info' : row.status === 'FAILED' ? 'danger' : 'success'"
                  effect="plain"
                >
                  {{ row.enabled === false || row.paused ? '已暂停' : row.status || 'ACTIVE' }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column label="下次执行" width="165">
              <template #default="{ row }">
                <span class="mono tabular-nums">{{ formatTime(row.nextRunAt || row.nextAt) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="最近结果" min-width="180" show-overflow-tooltip>
              <template #default="{ row }">
                {{ row.error || row.lastError || (row.lastRows != null ? `最近同步 ${row.lastRows} 行` : '-') }}
              </template>
            </el-table-column>
          </el-table>

          <div class="dsp-pagination-bar">
            <span class="muted-meta tabular-nums">共 {{ scheduleItems.length }} 个定时任务</span>
            <el-pagination
              v-model:current-page="schedPage"
              v-model:page-size="schedPageSize"
              :page-sizes="[10, 20, 50]"
              :total="scheduleItems.length"
              layout="sizes, prev, pager, next"
              small
              background
            />
          </div>
        </el-tab-pane>

        <!-- 2. JDBC Batch Sync (Full Enhanced Panel) -->
        <el-tab-pane label="JDBC 无日志批同步" name="jdbc">
          <JdbcBatchPanel ref="jdbcPanelRef" :tasks="jdbcTasks" :data-sources="dataSources" @reload="loadAll" />
        </el-tab-pane>

        <!-- 3. External API Pull (Full Panel) -->
        <el-tab-pane label="外部 API 定时拉取" name="api">
          <ApiPullPanel :tasks="apiTasks" :data-sources="dataSources" @reload="loadAll" />
        </el-tab-pane>

        <!-- 4. Manual CSV / Excel Upload Import -->
        <el-tab-pane label="文件上传导入 (CSV/Excel)" name="csv-upload">
          <CsvUploadPanel :data-sources="dataSources" />
        </el-tab-pane>

        <!-- 5. Docker Directory Watch Import -->
        <el-tab-pane label="目录监听自动入库" name="inbox">
          <div class="dsp-toolbar">
            <div class="dsp-toolbar-left">
              <span class="muted-meta">定时扫描容器挂载目录（CDC_INBOX_ROOT）下的 CSV / XLSX 文件并按 SHA-256 去重归档</span>
            </div>
            <div class="dsp-toolbar-right">
              <el-button type="primary" size="small" :disabled="auth.isStandby" @click="inboxDrawerOpen = true">
                <el-icon style="margin-right: 4px"><Plus /></el-icon>
                新建目录监听
              </el-button>
            </div>
          </div>

          <el-table :data="pagedInboxTasks" stripe style="width: 100%" empty-text="暂无目录监听任务">
            <el-table-column label="任务名称" min-width="160">
              <template #default="{ row }">{{ row.config?.name || '-' }}</template>
            </el-table-column>
            <el-table-column label="监听子目录" min-width="150">
              <template #default="{ row }">
                <span class="mono">{{ row.config?.subDirectory || '/' }}</span>
              </template>
            </el-table-column>
            <el-table-column label="目标库表" min-width="180">
              <template #default="{ row }">
                <span class="mono">{{ row.config?.database }}.{{ row.config?.table }}</span>
              </template>
            </el-table-column>
            <el-table-column label="已处理 / 失败" width="120" align="right">
              <template #default="{ row }">
                <span class="tabular-nums">{{ row.processedCount ?? 0 }} / {{ row.failedCount ?? 0 }}</span>
              </template>
            </el-table-column>
            <el-table-column label="状态" width="100">
              <template #default="{ row }">
                <el-tag size="small" :type="row.enabled ? 'success' : 'info'" effect="plain">
                  {{ row.enabled ? '运行中' : '已暂停' }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column label="操作" width="220" fixed="right">
              <template #default="{ row }">
                <el-button link type="primary" size="small" :disabled="auth.isStandby" @click="runInboxAction(row.id, 'scan')">
                  立即扫描
                </el-button>
                <el-button
                  link
                  type="warning"
                  size="small"
                  :disabled="auth.isStandby"
                  @click="runInboxAction(row.id, row.enabled ? 'pause' : 'resume')"
                >
                  {{ row.enabled ? '暂停' : '恢复' }}
                </el-button>
                <el-popconfirm title="确认删除该目录监听任务？" @confirm="runInboxAction(row.id, 'delete')">
                  <template #reference>
                    <el-button link type="danger" size="small" :disabled="auth.isStandby">删除</el-button>
                  </template>
                </el-popconfirm>
              </template>
            </el-table-column>
          </el-table>

          <div class="dsp-pagination-bar">
            <span class="muted-meta tabular-nums">共 {{ inboxTasks.length }} 项</span>
            <el-pagination
              v-model:current-page="inboxPage"
              v-model:page-size="inboxPageSize"
              :page-sizes="[10, 20]"
              :total="inboxTasks.length"
              layout="sizes, prev, pager, next"
              small
              background
            />
          </div>
        </el-tab-pane>
      </el-tabs>
    </div>

    <!-- Directory Watch Create Drawer -->
    <el-drawer v-model="inboxDrawerOpen" title="新建目录监听自动入库" size="540px" destroy-on-close>
      <el-form :model="inboxForm" label-position="top">
        <el-form-item label="任务名称" required>
          <el-input v-model="inboxForm.name" placeholder="例如：每日报送 Excel 自动入库" />
        </el-form-item>
        <el-form-item label="监听子目录（位于 CDC_INBOX_ROOT 下）" required>
          <el-input v-model="inboxForm.subDirectory" placeholder="例如：daily-reports" />
        </el-form-item>
        <el-form-item label="目标数据源" required>
          <el-select v-model="inboxForm.sinkId" filterable style="width: 100%">
            <el-option v-for="d in dataSources" :key="d.id" :label="`[${d.type.toUpperCase()}] ${d.name}`" :value="d.id!" />
          </el-select>
        </el-form-item>
        <div class="grid-2">
          <el-form-item label="目标库 / Schema" required>
            <el-input v-model="inboxForm.database" placeholder="ods" />
          </el-form-item>
          <el-form-item label="目标表" required>
            <el-input v-model="inboxForm.table" placeholder="daily_report" />
          </el-form-item>
        </div>
        <div class="grid-2">
          <el-form-item label="扫描间隔（分钟）">
            <el-input-number v-model="inboxForm.intervalMinutes" :min="1" :max="1440" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="或 5 段 Cron（可选）">
            <el-input v-model="inboxForm.cron" placeholder="例如：*/15 * * * *" />
          </el-form-item>
        </div>
      </el-form>
      <template #footer>
        <el-button @click="inboxDrawerOpen = false">取消</el-button>
        <el-button type="primary" :loading="inboxSaving" @click="saveInboxTask">创建监听</el-button>
      </template>
    </el-drawer>
  </div>
</template>

<script setup lang="ts">
import { computed, nextTick, onMounted, reactive, ref, watch } from 'vue';
import { ElMessage } from 'element-plus';
import { Plus, Refresh } from '@element-plus/icons-vue';
import { DataSourceItem, platformApi } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';
import { useAiCopilotStore } from '@/stores/aiCopilot';
import ApiPullPanel from '@/components/ApiPullPanel.vue';
import CsvUploadPanel from '@/components/CsvUploadPanel.vue';
import JdbcBatchPanel from '@/components/JdbcBatchPanel.vue';

const auth = useAuthStore();
const copilot = useAiCopilotStore();
const activeTab = ref('schedule');
const loading = ref(false);
const dataSources = ref<DataSourceItem[]>([]);
const jdbcPanelRef = ref<InstanceType<typeof JdbcBatchPanel> | null>(null);

// Schedule overview
const scheduleItems = ref<any[]>([]);
const schedPage = ref(1);
const schedPageSize = ref(10);
const cronExpr = ref('0 2 * * *');
const cronLoading = ref(false);
const cronPreviewRuns = ref<string[]>([]);

const pagedScheduleItems = computed(() => {
  const start = (schedPage.value - 1) * schedPageSize.value;
  return scheduleItems.value.slice(start, start + schedPageSize.value);
});

async function checkCron() {
  if (!cronExpr.value.trim()) return;
  cronLoading.value = true;
  try {
    const res = await platformApi.previewCron(cronExpr.value.trim(), 5);
    cronPreviewRuns.value = Array.isArray(res?.nextRuns) ? res.nextRuns : [];
    if (cronPreviewRuns.value.length === 0) ElMessage.info('Cron 校验通过');
  } catch (e: any) {
    cronPreviewRuns.value = [];
    ElMessage.error(e.message || 'Cron 表达式无效');
  } finally {
    cronLoading.value = false;
  }
}

async function bulkSchedule(action: 'pause-all' | 'resume-all') {
  try {
    await platformApi.nonCdcBulkAction(action);
    ElMessage.success(action === 'pause-all' ? '已批量暂停非 CDC 定时任务' : '已批量恢复非 CDC 定时任务');
    await loadAll();
  } catch (e: any) {
    ElMessage.error(e.message || '操作失败');
  }
}

// JDBC Batch (delegated to JdbcBatchPanel)
const jdbcTasks = ref<any[]>([]);

// API Pull (delegated to ApiPullPanel)
const apiTasks = ref<any[]>([]);

// Directory Watch
const inboxTasks = ref<any[]>([]);
const inboxPage = ref(1);
const inboxPageSize = ref(10);
const inboxDrawerOpen = ref(false);
const inboxSaving = ref(false);

const inboxForm = reactive({
  name: '',
  subDirectory: '',
  sinkId: '',
  database: '',
  table: '',
  writeMode: 'INSERT',
  intervalMinutes: 10,
  cron: '',
});

const pagedInboxTasks = computed(() => {
  const start = (inboxPage.value - 1) * inboxPageSize.value;
  return inboxTasks.value.slice(start, start + inboxPageSize.value);
});

async function saveInboxTask() {
  inboxSaving.value = true;
  try {
    await platformApi.createInboxTask({
      ...inboxForm,
      mapping: [],
      cron: inboxForm.cron.trim() || null,
    });
    ElMessage.success('目录监听任务已创建');
    inboxDrawerOpen.value = false;
    await loadAll();
  } catch (e: any) {
    ElMessage.error(e.message || '创建失败');
  } finally {
    inboxSaving.value = false;
  }
}

async function runInboxAction(id: string, action: 'scan' | 'pause' | 'resume' | 'delete') {
  try {
    await platformApi.inboxAction(id, action);
    ElMessage.success('操作已执行');
    await loadAll();
  } catch (e: any) {
    ElMessage.error(e.message || '操作失败');
  }
}

function formatTime(ts: number): string {
  if (!ts) return '-';
  const d = new Date(ts);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

async function loadAll() {
  loading.value = true;
  try {
    const [ds, overview, jdbc, api, inbox] = await Promise.all([
      platformApi.listDataSources().catch(() => [] as DataSourceItem[]),
      platformApi.nonCdcOverview().catch(() => ({ jobs: [] }) as Record<string, any>),
      platformApi.listJdbcBatchTasks().catch(() => [] as any[]),
      platformApi.listApiPullTasks().catch(() => [] as any[]),
      platformApi.listInboxTasks().catch(() => [] as any[]),
    ]);
    dataSources.value = ds;
    scheduleItems.value = Array.isArray(overview?.jobs) ? overview.jobs : Array.isArray(overview?.items) ? overview.items : [];
    jdbcTasks.value = Array.isArray(jdbc) ? jdbc : [];
    apiTasks.value = Array.isArray(api) ? api : [];
    inboxTasks.value = Array.isArray(inbox) ? inbox : [];
  } finally {
    loading.value = false;
  }
}

async function applyAiDraft() {
  const d = copilot.consumeDraft('CREATE_JDBC_BATCH');
  if (!d) return;
  activeTab.value = 'jdbc';
  await nextTick();
  jdbcPanelRef.value?.openWithAiDraft(d);
}

watch(
  () => copilot.pendingDraft,
  () => {
    if (copilot.pendingDraft) applyAiDraft();
  }
);

onMounted(async () => {
  await loadAll();
  applyAiDraft();
});
</script>

<style scoped>
.noncdc-card {
  padding: 18px 20px;
}

.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.cron-preview-box {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  padding: 10px 12px;
  margin-bottom: 14px;
  border-radius: 6px;
  background: var(--dsp-surface-2);
  border: 1px solid var(--dsp-border);
}

.cron-label {
  font-size: 12px;
  color: var(--dsp-text-secondary);
}

.grid-2 {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 12px;
}

.grid-3 {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 12px;
}

.check-row {
  display: flex;
  flex-wrap: wrap;
  gap: 16px;
  margin-top: 4px;
}

.preview-code {
  margin-top: 14px;
  padding: 12px;
  border-radius: 8px;
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  font-size: 12px;
  max-height: 240px;
  overflow: auto;
  color: var(--dsp-text-secondary);
}

.drawer-footer-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
}
</style>
