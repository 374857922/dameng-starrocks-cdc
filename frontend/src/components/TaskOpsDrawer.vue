<template>
  <el-drawer
    :model-value="modelValue"
    :title="task ? `任务运维中心 · ${task.name}` : '任务运维中心'"
    size="880px"
    destroy-on-close
    @update:model-value="emit('update:modelValue', $event)"
  >
    <el-tabs v-if="task" v-model="activeTab">
      <!-- 1. Runtime & Logs -->
      <el-tab-pane label="运行态与日志" name="logs">
        <el-descriptions :column="2" size="small" border style="margin-bottom: 14px">
          <el-descriptions-item label="任务状态">{{ task.runtime?.status || task.status || 'STOPPED' }}</el-descriptions-item>
          <el-descriptions-item label="Flink JobID">
            <span class="mono">{{ task.runtime?.flinkJobId || '-' }}</span>
          </el-descriptions-item>
          <el-descriptions-item label="保留检查点">
            <span class="tabular-nums">
              {{ task.runtime?.hasRetainedCheckpoint ? `chk-${task.runtime.resumeCheckpointId ?? '?'}` : '无' }}
            </span>
          </el-descriptions-item>
          <el-descriptions-item label="自动退避自愈">
            <span v-if="task.runtime?.autoHealScheduled" class="warn-text">
              第 {{ task.runtime.autoHealAttempt }} 次待重试
            </span>
            <span v-else>空闲</span>
          </el-descriptions-item>
        </el-descriptions>

        <div v-if="task.runtime?.errorMessage" class="err-diag-bar">
          <el-alert
            type="error"
            :title="task.runtime.errorMessage"
            :closable="false"
            show-icon
            style="flex: 1"
          />
          <el-button type="primary" plain size="small" @click="askAiDiagnose">
            <el-icon style="margin-right: 4px"><MagicStick /></el-icon>
            AI 诊断异常
          </el-button>
        </div>
        <div v-else class="log-ops-bar">
          <span class="muted-meta">实时运行日志（最近 {{ task.runtime?.logs?.length || 0 }} 行）</span>
          <el-button size="small" plain @click="askAiDiagnose">
            <el-icon style="margin-right: 4px"><MagicStick /></el-icon>
            AI 分析日志
          </el-button>
        </div>

        <div class="log-terminal mono">
          <div v-if="!task.runtime?.logs?.length" class="log-empty">暂无运行日志</div>
          <div v-for="(line, idx) in task.runtime?.logs || []" :key="idx" class="log-line">
            {{ line }}
          </div>
        </div>
      </el-tab-pane>

      <!-- 2. Full Data Parity Closure (Check + Async Job + Field Diff + Direct Heal + Repair Plans + Schedule) -->
      <el-tab-pane label="数据对账与补数" name="parity">
        <div class="parity-controls">
          <div class="grid-3">
            <el-select v-model="parityForm.table" placeholder="选择对账源表" style="width: 100%">
              <el-option v-for="t in task.tables || []" :key="t" :label="t" :value="t" />
            </el-select>
            <el-input v-model="parityForm.timeColumn" placeholder="时间列（可选，如 UPDATED_AT）" />
            <el-input v-model="parityForm.keyFrom" placeholder="起始主键（可选）" />
          </div>
          <div class="grid-3" style="margin-top: 8px">
            <el-input v-model="parityForm.from" placeholder="起始时间（YYYY-MM-DD HH:mm:ss）" />
            <el-input v-model="parityForm.to" placeholder="结束时间（YYYY-MM-DD HH:mm:ss）" />
            <el-input v-model="parityForm.keyTo" placeholder="结束主键（可选）" />
          </div>
          <div class="dsp-toolbar" style="margin-top: 10px; margin-bottom: 0">
            <div class="dsp-toolbar-left">
              <el-button type="primary" :loading="parityLoading" :disabled="!parityForm.table" @click="runParity">
                即时对账
              </el-button>
              <el-button :loading="asyncJobPolling" :disabled="!parityForm.table" @click="runAsyncParityJob">
                后台异步大表对账
              </el-button>
              <el-button v-if="asyncJobId" type="warning" plain size="small" @click="cancelAsyncJob">
                取消后台任务
              </el-button>
            </div>
            <div class="dsp-toolbar-right">
              <el-button size="small" @click="openScheduleDialog">定时对账策略</el-button>
              <el-button size="small" @click="loadRepairPlans">刷新补数计划 ({{ repairPlans.length }})</el-button>
            </div>
          </div>
        </div>

        <el-alert
          v-if="asyncJobStatus"
          type="info"
          :title="`异步对账任务 ${asyncJobId} 状态：${asyncJobStatus}`"
          :closable="false"
          show-icon
          style="margin-bottom: 12px"
        />

        <template v-if="parityResult">
          <div class="parity-metrics">
            <div class="metric-pill">
              <span>源表行数</span>
              <strong class="tabular-nums">{{ parityResult.sourceRows ?? parityResult.sourceCount ?? '-' }}</strong>
            </div>
            <div class="metric-pill">
              <span>目标表行数</span>
              <strong class="tabular-nums">{{ parityResult.targetRows ?? parityResult.targetCount ?? '-' }}</strong>
            </div>
            <div class="metric-pill">
              <span>缺失 / 多余</span>
              <strong class="tabular-nums">
                {{ parityResult.missingTarget ?? parityResult.missing ?? parityResult.missingInTarget ?? 0 }} /
                {{ parityResult.targetOnly ?? parityResult.extra ?? parityResult.extraInTarget ?? 0 }}
              </strong>
            </div>
            <div class="metric-pill">
              <span>字段差异</span>
              <strong class="tabular-nums">{{ parityResult.changed ?? parityResult.mismatchedRows ?? 0 }}</strong>
            </div>
          </div>

          <div v-if="diffRows.length > 0" class="diff-section">
            <div class="dsp-toolbar">
              <div class="dsp-toolbar-left">
                <span class="muted-meta tabular-nums">
                  共 {{ diffRows.length }} 条差异，已选 {{ selectedDiffKeys.length }} 条
                </span>
                <el-checkbox v-model="confirmQuiesced" size="small">确认源/目标已静默或允许覆写</el-checkbox>
              </div>
              <div class="dsp-toolbar-right">
                <el-button
                  size="small"
                  type="warning"
                  plain
                  :disabled="!parityResult.previewId || selectedDiffKeys.length === 0"
                  @click="submitRepairPlan"
                >
                  生成审批计划
                </el-button>
                <el-button
                  v-if="auth.isAdmin"
                  size="small"
                  type="danger"
                  :loading="healing"
                  :disabled="!parityResult.previewId || selectedDiffKeys.length === 0"
                  @click="runDirectHeal"
                >
                  一键直接补数修复
                </el-button>
              </div>
            </div>

            <el-table
              :data="pagedDiffRows"
              size="small"
              border
              style="width: 100%"
              @selection-change="onDiffSelection"
            >
              <el-table-column type="selection" width="44" />
              <el-table-column prop="key" label="主键值" min-width="180" show-overflow-tooltip>
                <template #default="{ row }"><span class="mono">{{ row.key }}</span></template>
              </el-table-column>
              <el-table-column label="差异类型" width="120">
                <template #default="{ row }">
                  <el-tag size="small" :type="row.state === 'MISSING' ? 'danger' : 'warning'" effect="plain">
                    {{ row.state }}
                  </el-tag>
                </template>
              </el-table-column>
              <el-table-column label="操作" width="120" align="right">
                <template #default="{ row }">
                  <el-button
                    link
                    type="primary"
                    size="small"
                    :disabled="!parityResult?.previewId"
                    @click="inspectDiffFields(row.key)"
                  >
                    逐字段对比
                  </el-button>
                </template>
              </el-table-column>
            </el-table>

            <div class="dsp-pagination-bar">
              <span class="muted-meta tabular-nums">第 {{ diffPage }} 页</span>
              <el-pagination
                v-model:current-page="diffPage"
                :page-size="10"
                :total="diffRows.length"
                layout="prev, pager, next"
                small
                background
              />
            </div>
          </div>

          <el-alert
            v-else
            type="success"
            title="当前对账窗口内数据 100% 一致，无差异行。"
            :closable="false"
            show-icon
          />
        </template>

        <!-- Repair Plans Table -->
        <div v-if="repairPlans.length > 0" style="margin-top: 16px">
          <h4 class="section-subtitle">补数修复计划列表</h4>
          <el-table :data="repairPlans" size="small" border style="width: 100%">
            <el-table-column prop="id" label="计划 ID" width="110" show-overflow-tooltip>
              <template #default="{ row }"><span class="mono">{{ row.id }}</span></template>
            </el-table-column>
            <el-table-column prop="table" label="表" min-width="140" show-overflow-tooltip />
            <el-table-column prop="state" label="状态" width="110">
              <template #default="{ row }">
                <el-tag
                  size="small"
                  :type="row.state === 'COMPLETED' ? 'success' : ['FAILED', 'REJECTED'].includes(row.state) ? 'danger' : 'warning'"
                  effect="plain"
                >
                  {{ row.state }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column label="执行摘要" min-width="150" show-overflow-tooltip>
              <template #default="{ row }">
                <span v-if="row.result" class="tabular-nums muted-meta">
                  插 {{ row.result.inserted ?? 0 }} / 更 {{ row.result.updated ?? 0 }} / 核 {{ row.result.verified ?? 0 }}
                </span>
                <span v-else class="muted-meta">{{ (row.keys || []).length }} 行待处理</span>
              </template>
            </el-table-column>
            <el-table-column label="操作" width="220" align="right">
              <template #default="{ row }">
                <div class="dsp-action-row">
                  <el-tooltip
                    v-if="auth.isAdmin && row.state === 'PENDING'"
                    :disabled="row.requester !== auth.user?.username"
                    content="四眼审批原则：由您发起的计划默认需另一管理员审批（单人可直接点上方「一键直接补数修复」）"
                    placement="top"
                  >
                    <el-button
                      link
                      size="small"
                      class="dsp-action-btn-start"
                      @click="approvePlan(row.id, true)"
                    >
                      审批通过
                    </el-button>
                  </el-tooltip>
                  <el-button
                    v-if="auth.isAdmin && row.state === 'PENDING'"
                    link
                    type="danger"
                    size="small"
                    @click="approvePlan(row.id, false)"
                  >
                    驳回
                  </el-button>
                  <el-button
                    v-if="auth.isAdmin && row.state === 'APPROVED'"
                    link
                    size="small"
                    class="dsp-action-btn-stop"
                    @click="execPlan(row.id)"
                  >
                    执行补数
                  </el-button>
                  <el-button
                    v-if="auth.isAdmin && ['PARTIAL', 'FAILED', 'UNKNOWN'].includes(row.state)"
                    link
                    type="primary"
                    size="small"
                    @click="recheckPlan(row.id)"
                  >
                    复核结果
                  </el-button>
                </div>
              </template>
            </el-table-column>
          </el-table>
        </div>
      </el-tab-pane>

      <!-- 3. Flink Diagnostics -->
      <el-tab-pane label="Flink 算子诊断" name="flink">
        <div class="dsp-toolbar">
          <el-button size="small" :loading="flinkLoading" @click="loadFlinkDiag">刷新 Flink 诊断</el-button>
        </div>
        <pre v-if="flinkDiag" class="json-viewer mono">{{ JSON.stringify(flinkDiag, null, 2) }}</pre>
        <el-empty v-else description="点击刷新获取运行中作业的算子反压与 Checkpoint 指标" />
      </el-tab-pane>

      <!-- 4. StarRocks Load Ops -->
      <el-tab-pane label="StarRocks 导入运维" name="sr">
        <div class="dsp-toolbar">
          <div class="dsp-toolbar-left">
            <el-button type="primary" plain :loading="srLoading" @click="inspectSrLoads">
              核对 SHOW LOAD 回执
            </el-button>
            <el-input-number v-model="staleEpoch" :min="1" size="small" placeholder="过期 Epoch" />
            <el-button type="danger" plain :loading="srCancelling" @click="cancelStaleEpoch">
              清理过期 Epoch
            </el-button>
          </div>
        </div>
        <pre v-if="srReport" class="json-viewer mono">{{ JSON.stringify(srReport, null, 2) }}</pre>
        <el-empty v-else description="适用于目标库为 StarRocks 的任务，核对并清理过期 Epoch 的导入标签" />
      </el-tab-pane>

      <!-- 5. Governance: Inspection, Resync, SLA, Probe, Table Groups -->
      <el-tab-pane label="体检 · 重同步 · 治理" name="gov">
        <TaskGovernancePanel :task="task" @changed="emit('changed')" />
      </el-tab-pane>

      <!-- 6. Generated YAML -->
      <el-tab-pane label="Pipeline YAML" name="yaml">
        <div class="dsp-toolbar">
          <el-button size="small" @click="copyYaml">复制 YAML</el-button>
        </div>
        <pre class="json-viewer mono">{{ task.generatedYaml || '暂无生成记录' }}</pre>
      </el-tab-pane>
    </el-tabs>

    <!-- Field-by-field Diff Dialog -->
    <el-dialog v-model="fieldDiffOpen" :title="`逐字段差异对比 · 主键 ${fieldDiffKey}`" width="760px" append-to-body>
      <el-skeleton :loading="fieldDiffLoading" animated :rows="5">
        <el-table v-if="fieldDiffRows.length > 0" :data="fieldDiffRows" size="small" border max-height="420">
          <el-table-column label="字段名" width="180" show-overflow-tooltip>
            <template #default="{ row }">
              <span class="mono">
                {{ row.sourceColumn || row.column || row.name }}
                <template v-if="row.targetColumn && row.targetColumn !== row.sourceColumn">
                  → {{ row.targetColumn }}
                </template>
              </span>
            </template>
          </el-table-column>
          <el-table-column label="源库值" min-width="200" show-overflow-tooltip>
            <template #default="{ row }"><span class="mono">{{ formatFieldVal(row.source ?? row.sourceValue) }}</span></template>
          </el-table-column>
          <el-table-column label="目标库值" min-width="200" show-overflow-tooltip>
            <template #default="{ row }"><span class="mono">{{ formatFieldVal(row.target ?? row.targetValue) }}</span></template>
          </el-table-column>
          <el-table-column label="状态" width="90" align="center">
            <template #default="{ row }">
              <el-tag size="small" :type="isFieldDifferent(row) ? 'danger' : 'success'" effect="plain">
                {{ isFieldDifferent(row) ? '差异' : '一致' }}
              </el-tag>
            </template>
          </el-table-column>
        </el-table>
        <pre v-else class="json-viewer mono">{{ JSON.stringify(fieldDiffRaw, null, 2) }}</pre>
      </el-skeleton>
    </el-dialog>

    <!-- Quality Schedule Dialog -->
    <el-dialog v-model="schedDialogOpen" title="定时对账巡检策略" width="480px" append-to-body>
      <el-form :model="schedForm" label-position="top">
        <el-form-item label="对账源表" required>
          <el-select v-model="schedForm.table" style="width: 100%">
            <el-option v-for="t in task?.tables || []" :key="t" :label="t" :value="t" />
          </el-select>
        </el-form-item>
        <el-form-item label="时间列（如 UPDATED_AT）" required>
          <el-input v-model="schedForm.timeColumn" />
        </el-form-item>
        <div class="grid-3">
          <el-form-item label="巡检间隔(分)">
            <el-input-number v-model="schedForm.intervalMinutes" :min="5" :max="1440" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="回看窗口(分)">
            <el-input-number v-model="schedForm.lookbackMinutes" :min="1" :max="1440" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="容忍延迟(分)">
            <el-input-number v-model="schedForm.lagMinutes" :min="0" :max="120" style="width: 100%" controls-position="right" />
          </el-form-item>
        </div>
        <el-checkbox v-model="schedForm.enabled">启用该表定时对账巡检</el-checkbox>
      </el-form>
      <template #footer>
        <el-button @click="schedDialogOpen = false">取消</el-button>
        <el-button type="primary" :loading="schedSaving" @click="saveSchedule">保存策略</el-button>
      </template>
    </el-dialog>
  </el-drawer>
</template>

<script setup lang="ts">
import { computed, reactive, ref, watch } from 'vue';
import { ElMessage, ElMessageBox } from 'element-plus';
import { MagicStick } from '@element-plus/icons-vue';
import { ParityResult, platformApi, SyncTaskSummary } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';
import { useAiCopilotStore } from '@/stores/aiCopilot';
import TaskGovernancePanel from '@/components/TaskGovernancePanel.vue';

const auth = useAuthStore();
const copilot = useAiCopilotStore();

function askAiDiagnose() {
  if (!props.task) return;
  const prompt = props.task.runtime?.errorMessage
    ? `请分析任务「${props.task.name}」的最近异常报错（${props.task.runtime.errorMessage.slice(0, 120)}）与运行日志，指出根因并给出具体排查修复步骤。`
    : `请帮我检查任务「${props.task.name}」的运行状态和最近日志，看看是否有潜在风险或需要调优的参数。`;
  copilot.openDrawer({
    taskId: props.task.id,
    sourceId: props.task.sourceId,
    prompt,
  });
}

const props = defineProps<{
  modelValue: boolean;
  task: SyncTaskSummary | null;
  initialTab?: string;
}>();

const emit = defineEmits<{
  (e: 'update:modelValue', v: boolean): void;
  (e: 'changed'): void;
}>();

const activeTab = ref('logs');

// Parity & Heal
const parityForm = reactive({
  table: '',
  timeColumn: '',
  from: '',
  to: '',
  keyFrom: '',
  keyTo: '',
});
const parityLoading = ref(false);
const parityResult = ref<ParityResult | null>(null);
const diffPage = ref(1);
const selectedDiffKeys = ref<string[]>([]);
const confirmQuiesced = ref(false);
const healing = ref(false);

const asyncJobId = ref('');
const asyncJobStatus = ref('');
const asyncJobPolling = ref(false);

const repairPlans = ref<any[]>([]);

// Field Diff Dialog
const fieldDiffOpen = ref(false);
const fieldDiffKey = ref('');
const fieldDiffLoading = ref(false);
const fieldDiffRows = ref<any[]>([]);
const fieldDiffRaw = ref<any>(null);

// Quality Schedule Dialog
const schedDialogOpen = ref(false);
const schedSaving = ref(false);
const schedForm = reactive({
  table: '',
  timeColumn: '',
  intervalMinutes: 60,
  lookbackMinutes: 30,
  lagMinutes: 2,
  enabled: true,
});

// Flink & StarRocks
const flinkLoading = ref(false);
const flinkDiag = ref<Record<string, any> | null>(null);
const srLoading = ref(false);
const srCancelling = ref(false);
const staleEpoch = ref<number>(1);
const srReport = ref<Record<string, any> | null>(null);

const diffRows = computed<any[]>(() => {
  const r = parityResult.value;
  if (!r) return [];
  if (Array.isArray(r.keys)) return r.keys;
  if (Array.isArray(r.differences)) return r.differences;
  if (Array.isArray(r.diffs)) return r.diffs;
  return [];
});

function formatFieldVal(v: any): string {
  if (v === null || v === undefined) return 'NULL';
  if (typeof v === 'object') {
    if (v.nullValue) return 'NULL';
    const text = v.preview ?? '';
    return v.previewTruncated ? `${text}… (${v.length} ${v.unit || 'chars'})` : String(text);
  }
  return String(v);
}

function isFieldDifferent(row: any): boolean {
  if (typeof row.different === 'boolean') return row.different;
  if (typeof row.diff === 'boolean') return row.diff;
  if (row.source && row.target && typeof row.source === 'object' && typeof row.target === 'object') {
    if (row.source.nullValue !== row.target.nullValue) return true;
    if (row.source.checksum && row.target.checksum) return row.source.checksum !== row.target.checksum;
    return row.source.preview !== row.target.preview;
  }
  return true;
}

const pagedDiffRows = computed(() => {
  const start = (diffPage.value - 1) * 10;
  return diffRows.value.slice(start, start + 10);
});

watch(
  () => [props.modelValue, props.task?.id, props.initialTab] as const,
  ([open, taskId], oldVal) => {
    const prevOpen = oldVal?.[0] ?? false;
    const prevTaskId = oldVal?.[1];
    if (!open || !props.task) return;
    if (prevOpen && taskId === prevTaskId) return;
    activeTab.value = props.initialTab || 'logs';
    parityForm.table = props.task.tables?.[0] || '';
    parityResult.value = null;
    selectedDiffKeys.value = [];
    asyncJobId.value = '';
    asyncJobStatus.value = '';
    flinkDiag.value = null;
    srReport.value = null;
    if (activeTab.value === 'flink') loadFlinkDiag();
    if (activeTab.value === 'parity') loadRepairPlans();
  }
);

function buildParityPayload() {
  return {
    table: parityForm.table,
    timeColumn: parityForm.timeColumn.trim() || null,
    from: parityForm.from.trim() || null,
    to: parityForm.to.trim() || null,
    keyFrom: parityForm.keyFrom.trim() || null,
    keyTo: parityForm.keyTo.trim() || null,
  };
}

async function runParity() {
  if (!props.task || !parityForm.table) return;
  parityLoading.value = true;
  try {
    parityResult.value = await platformApi.checkParity(props.task.id, buildParityPayload());
    diffPage.value = 1;
    selectedDiffKeys.value = [];
  } catch (e: any) {
    ElMessage.error(e.message || '对账执行失败');
  } finally {
    parityLoading.value = false;
  }
}

async function runAsyncParityJob() {
  if (!props.task || !parityForm.table) return;
  asyncJobPolling.value = true;
  try {
    const job = await platformApi.submitParityJob(props.task.id, buildParityPayload());
    asyncJobId.value = job.id || job.jobId || '';
    asyncJobStatus.value = job.status || 'RUNNING';
    if (!asyncJobId.value) return;
    for (let i = 0; i < 60 && asyncJobId.value; i++) {
      await new Promise((r) => setTimeout(r, 2000));
      const st = await platformApi.parityJobStatus(props.task.id, asyncJobId.value);
      asyncJobStatus.value = st.status || 'RUNNING';
      if (st.status === 'COMPLETED' || st.status === 'DONE') {
        parityResult.value = { ...(st.result || st), previewId: st.previewId, previewExpiresAt: st.previewExpiresAt };
        asyncJobId.value = '';
        ElMessage.success('后台异步对账已完成');
        break;
      }
      if (st.status === 'FAILED' || st.status === 'CANCELLED') {
        ElMessage.error(st.error || `异步对账已结束：${st.status}`);
        asyncJobId.value = '';
        break;
      }
    }
  } catch (e: any) {
    ElMessage.error(e.message || '提交异步对账失败');
  } finally {
    asyncJobPolling.value = false;
  }
}

async function cancelAsyncJob() {
  if (!props.task || !asyncJobId.value) return;
  try {
    await platformApi.cancelParityJob(props.task.id, asyncJobId.value);
    ElMessage.info('已请求取消异步对账');
    asyncJobId.value = '';
    asyncJobStatus.value = 'CANCELLED';
  } catch (e: any) {
    ElMessage.error(e.message || '取消失败');
  }
}

function onDiffSelection(rows: any[]) {
  selectedDiffKeys.value = rows.map((r) => String(r.key));
}

async function inspectDiffFields(key: string) {
  if (!props.task || !parityResult.value?.previewId) return;
  fieldDiffKey.value = key;
  fieldDiffRows.value = [];
  fieldDiffRaw.value = null;
  fieldDiffOpen.value = true;
  fieldDiffLoading.value = true;
  try {
    const res = await platformApi.parityDetail(props.task.id, {
      previewId: parityResult.value.previewId,
      key,
    });
    fieldDiffRaw.value = res;
    fieldDiffRows.value = Array.isArray(res?.fields) ? res.fields : [];
  } catch (e: any) {
    ElMessage.error(e.message || '读取逐字段差异失败');
  } finally {
    fieldDiffLoading.value = false;
  }
}

async function runDirectHeal() {
  if (!props.task || !parityResult.value?.previewId || selectedDiffKeys.value.length === 0) return;
  healing.value = true;
  try {
    await platformApi.directHealParity(props.task.id, {
      previewId: parityResult.value.previewId,
      keys: selectedDiffKeys.value,
      confirmQuiesced: confirmQuiesced.value,
    });
    ElMessage.success(`已完成 ${selectedDiffKeys.value.length} 条记录补数修复`);
    await loadRepairPlans();
  } catch (e: any) {
    ElMessage.error(e.message || '直接补数失败');
  } finally {
    healing.value = false;
  }
}

async function submitRepairPlan() {
  if (!props.task || !parityResult.value?.previewId || selectedDiffKeys.value.length === 0) return;
  try {
    await platformApi.createRepairPlan(props.task.id, {
      previewId: parityResult.value.previewId,
      keys: selectedDiffKeys.value,
    });
    ElMessage.success('补数审批计划已创建');
    await loadRepairPlans();
  } catch (e: any) {
    ElMessage.error(e.message || '创建计划失败');
  }
}

async function loadRepairPlans() {
  if (!props.task) return;
  repairPlans.value = await platformApi.listRepairPlans(props.task.id);
}

async function approvePlan(planId: string, approve: boolean) {
  if (!props.task) return;
  try {
    await platformApi.approveRepairPlan(props.task.id, planId, approve);
    ElMessage.success(approve ? '已审批通过' : '已驳回计划');
    await loadRepairPlans();
  } catch (e: any) {
    ElMessage.error(e.message || '审批操作失败');
  }
}

async function execPlan(planId: string) {
  if (!props.task) return;
  try {
    await platformApi.executeRepairPlan(props.task.id, planId, confirmQuiesced.value);
    ElMessage.success('补数计划执行完成');
    await loadRepairPlans();
  } catch (e: any) {
    ElMessage.error(e.message || '执行补数失败');
  }
}

async function recheckPlan(planId: string) {
  if (!props.task) return;
  try {
    parityResult.value = await platformApi.recheckParityRepair(props.task.id, planId);
    ElMessage.success('补数复核完成');
  } catch (e: any) {
    ElMessage.error(e.message || '复核失败');
  }
}

async function openScheduleDialog() {
  if (!props.task) return;
  schedForm.table = parityForm.table || props.task.tables?.[0] || '';
  try {
    const cur: any = await platformApi.getQualitySchedule(props.task.id);
    if (cur?.settings) {
      Object.assign(schedForm, cur.settings);
    }
  } catch {
    // ignore
  }
  schedDialogOpen.value = true;
}

async function saveSchedule() {
  if (!props.task) return;
  schedSaving.value = true;
  try {
    await platformApi.saveQualitySchedule(props.task.id, { ...schedForm });
    ElMessage.success('定时对账巡检策略已保存');
    schedDialogOpen.value = false;
  } catch (e: any) {
    ElMessage.error(e.message || '保存策略失败');
  } finally {
    schedSaving.value = false;
  }
}

async function loadFlinkDiag() {
  if (!props.task) return;
  flinkLoading.value = true;
  try {
    flinkDiag.value = await platformApi.taskFlinkDiagnostics(props.task.id);
  } catch (e: any) {
    ElMessage.error(e.message || '获取 Flink 诊断失败');
  } finally {
    flinkLoading.value = false;
  }
}

async function inspectSrLoads() {
  if (!props.task) return;
  srLoading.value = true;
  try {
    srReport.value = await platformApi.inspectStarRocksLoads(props.task.id, {});
  } catch (e: any) {
    ElMessage.error(e.message || '核对 StarRocks Load 失败');
  } finally {
    srLoading.value = false;
  }
}

async function cancelStaleEpoch() {
  if (!props.task) return;
  try {
    await ElMessageBox.confirm(
      `确认已停止相关旧任务，并取消 StarRocks Epoch=${staleEpoch.value} 的过期导入？`,
      '高风险操作确认',
      { type: 'warning', confirmButtonText: '确认清理', cancelButtonText: '取消' }
    );
    srCancelling.value = true;
    srReport.value = await platformApi.cancelStaleStarRocksLoads(props.task.id, {
      staleEpoch: staleEpoch.value,
      confirmStopped: true,
    });
    ElMessage.success('过期 Epoch 清理请求已执行');
  } catch (e: any) {
    if (e !== 'cancel') ElMessage.error(e.message || '清理失败');
  } finally {
    srCancelling.value = false;
  }
}

async function copyYaml() {
  if (!props.task?.generatedYaml) return;
  try {
    await navigator.clipboard.writeText(props.task.generatedYaml);
    ElMessage.success('YAML 已复制');
  } catch {
    ElMessage.warning('复制失败，请手动复制');
  }
}
</script>

<style scoped>
.grid-3 {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 8px;
}

.parity-controls {
  padding: 12px;
  border-radius: 8px;
  background: var(--dsp-surface-2);
  border: 1px solid var(--dsp-border);
  margin-bottom: 14px;
}

.warn-text {
  color: var(--dsp-warning);
  font-weight: 500;
}

.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.section-subtitle {
  margin: 0 0 8px;
  font-size: 13px;
  font-weight: 600;
  color: var(--dsp-text);
}

.err-diag-bar {
  display: flex;
  align-items: center;
  gap: 10px;
  margin-bottom: 12px;
}

.log-ops-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 8px;
}

.log-terminal {
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  border-radius: 8px;
  padding: 12px 14px;
  max-height: 460px;
  overflow: auto;
  font-size: 12px;
  line-height: 1.65;
  color: var(--dsp-text-secondary);
}

.log-line {
  white-space: pre-wrap;
  word-break: break-all;
}

.log-empty {
  color: var(--dsp-text-muted);
  text-align: center;
  padding: 24px 0;
}

.parity-metrics {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px;
  margin-bottom: 14px;
}

.metric-pill {
  padding: 10px 12px;
  border-radius: 8px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.metric-pill span {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.metric-pill strong {
  font-size: 18px;
  color: var(--dsp-text);
}

.json-viewer {
  margin: 0;
  padding: 12px 14px;
  border-radius: 8px;
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  font-size: 12px;
  max-height: 440px;
  overflow: auto;
  color: var(--dsp-text-secondary);
}
</style>
