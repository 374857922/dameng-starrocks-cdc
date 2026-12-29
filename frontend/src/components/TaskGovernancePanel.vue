<template>
  <div class="gov-wrap">
    <el-segmented v-model="subMode" :options="modeOptions" style="margin-bottom: 14px" />

    <!-- Mode 1: Inspection, Progress & Deep Diagnostics -->
    <div v-if="subMode === 'inspect'">
      <div class="dsp-toolbar">
        <div class="dsp-toolbar-left" style="flex-wrap: wrap; gap: 6px">
          <el-button size="small" type="primary" plain :loading="busyKey === 'preflight'" @click="runCheck('preflight')">
            启动预检
          </el-button>
          <el-button size="small" :loading="busyKey === 'launch'" @click="runCheck('launch')">上线体检</el-button>
          <el-button size="small" :loading="busyKey === 'diag'" @click="runCheck('diag')">运行诊断</el-button>
          <el-button size="small" :loading="busyKey === 'progress'" @click="runCheck('progress')">按表进度</el-button>
          <el-button size="small" :loading="busyKey === 'wal'" @click="runCheck('wal')">WAL 复制槽</el-button>
          <el-button size="small" :loading="busyKey === 'retention'" @click="runCheck('retention')">日志保留风险</el-button>
          <el-button size="small" :loading="busyKey === 'trends'" @click="runCheck('trends')">同步趋势</el-button>
          <el-button size="small" :loading="busyKey === 'schema'" @click="runCheck('schema')">Schema 历史</el-button>
          <el-button
            v-if="auth.isAdmin"
            size="small"
            type="warning"
            plain
            :loading="busyKey === 'schemaSample'"
            @click="sampleSchema"
          >
            采样当前 Schema
          </el-button>
        </div>
      </div>

      <div v-if="auth.isAdmin" class="confirm-bar">
        <span class="muted-meta">高危人工确认：</span>
        <el-popconfirm title="确认全量初始化已完成并解除保护锁？" @confirm="confirmInitial">
          <template #reference>
            <el-button size="small" plain :disabled="auth.isStandby">确认全量已完成</el-button>
          </template>
        </el-popconfirm>
        <el-popconfirm title="确认远程集群作业已停止？" @confirm="confirmRemoteStop">
          <template #reference>
            <el-button size="small" plain :disabled="auth.isStandby">确认远程已停机</el-button>
          </template>
        </el-popconfirm>
      </div>

      <div v-if="inspectResult" class="inspect-box">
        <div class="inspect-head">
          <strong>{{ inspectTitle }}</strong>
          <el-button link size="small" @click="inspectResult = null">清空</el-button>
        </div>

        <!-- Visual Chart for Sync Trends -->
        <div v-if="inspectKind === 'trends'" class="visual-trends">
          <TrendLineChart
            title="端到端延迟趋势"
            :points="trendLatencyPoints"
            unit=" ms"
            color="var(--el-color-warning)"
          />
          <TrendLineChart
            title="写入吞吐 / 累计事件趋势"
            :points="trendRowsPoints"
            unit=" 条"
            color="var(--el-color-primary)"
          />
        </div>

        <!-- Visual Table Progress Table -->
        <el-table
          v-else-if="inspectKind === 'progress' && progressRows.length > 0"
          :data="progressRows"
          size="small"
          stripe
          style="width: 100%; margin-top: 10px"
        >
          <el-table-column label="表名" min-width="180" show-overflow-tooltip>
            <template #default="{ row }"><span class="mono">{{ row.table || row.targetTable || '-' }}</span></template>
          </el-table-column>
          <el-table-column label="状态" width="110">
            <template #default="{ row }">
              <el-tag size="small" effect="plain">{{ row.phase || row.status || 'SYNCING' }}</el-tag>
            </template>
          </el-table-column>
          <el-table-column label="写入事件 / 行数" width="130" align="right">
            <template #default="{ row }">
              <span class="tabular-nums">{{ (row.committedEvents ?? row.rows ?? row.writtenRows ?? 0).toLocaleString() }}</span>
            </template>
          </el-table-column>
          <el-table-column label="最近提交时间" width="155">
            <template #default="{ row }">
              <span class="mono tabular-nums">{{ formatShortTs(row.lastCommitAt || row.updatedAt) }}</span>
            </template>
          </el-table-column>
        </el-table>

        <el-collapse v-if="inspectKind === 'trends' || (inspectKind === 'progress' && progressRows.length > 0)" style="margin-top: 10px">
          <el-collapse-item title="查看原始 JSON 数据" name="raw">
            <pre class="code-box mono">{{ JSON.stringify(inspectResult, null, 2) }}</pre>
          </el-collapse-item>
        </el-collapse>
        <pre v-else class="code-box mono">{{ JSON.stringify(inspectResult, null, 2) }}</pre>
      </div>
      <el-empty v-else description="点击上方任意诊断按钮执行按需体检或指标采集" :image-size="68" />
    </div>

    <!-- Mode 2: Single Table Resync -->
    <div v-else-if="subMode === 'resync'">
      <el-form :model="resyncForm" label-position="top" size="small" class="panel-box">
        <div class="grid-3">
          <el-form-item label="重同步源表" required>
            <el-select v-model="resyncForm.table" filterable style="width: 100%">
              <el-option v-for="t in task.tables || []" :key="t" :label="t" :value="t" />
            </el-select>
          </el-form-item>
          <el-form-item label="写入模式">
            <el-select v-model="resyncForm.writeMode" style="width: 100%">
              <el-option label="UPSERT（默认覆盖）" value="UPSERT" />
              <el-option label="TRUNCATE_RELOAD（清空重载）" value="TRUNCATE_RELOAD" />
              <el-option label="APPEND（仅追加）" value="APPEND" />
            </el-select>
          </el-form-item>
          <el-form-item label="时间列（可选）">
            <el-input v-model="resyncForm.timeColumn" placeholder="如 UPDATED_AT" />
          </el-form-item>
        </div>
        <div class="grid-4">
          <el-form-item label="起始主键（可选）">
            <el-input v-model="resyncForm.keyFrom" placeholder="keyFrom" />
          </el-form-item>
          <el-form-item label="结束主键（可选）">
            <el-input v-model="resyncForm.keyTo" placeholder="keyTo" />
          </el-form-item>
          <el-form-item label="起始时间（可选）">
            <el-input v-model="resyncForm.from" placeholder="YYYY-MM-DD HH:mm:ss" />
          </el-form-item>
          <el-form-item label="结束时间（可选）">
            <el-input v-model="resyncForm.to" placeholder="YYYY-MM-DD HH:mm:ss" />
          </el-form-item>
        </div>
        <div class="dsp-toolbar" style="margin-bottom: 0">
          <div class="dsp-toolbar-left">
            <el-checkbox v-model="resyncForm.confirmQuiesced">
              确认目标表允许按该范围重同步覆写
            </el-checkbox>
          </div>
          <div class="dsp-toolbar-right">
            <el-button size="small" @click="loadResyncData">刷新状态与历史</el-button>
            <el-button
              v-if="auth.isAdmin"
              type="primary"
              size="small"
              :loading="resyncSubmitting"
              :disabled="!resyncForm.table || !resyncForm.confirmQuiesced || auth.isStandby"
              @click="submitResync"
            >
              提交单表重同步
            </el-button>
          </div>
        </div>
      </el-form>

      <div v-if="latestResync && latestResync.id" class="panel-box" style="margin-top: 12px">
        <div class="inspect-head">
          <span>
            最近作业 <code class="mono">{{ latestResync.id }}</code> ·
            <el-tag size="small" effect="plain">{{ latestResync.state || latestResync.status }}</el-tag>
          </span>
          <div>
            <el-button size="small" link type="primary" @click="pollResyncStatus(latestResync.id)">刷新进度</el-button>
            <el-button
              v-if="['QUEUED', 'RUNNING'].includes(String(latestResync.state || latestResync.status || '').toUpperCase())"
              size="small"
              link
              type="danger"
              @click="cancelResync(latestResync.id)"
            >
              取消作业
            </el-button>
          </div>
        </div>
        <div class="muted-meta" style="margin-top: 6px">
          表：{{ latestResync.table }} · 已同步行数：{{ latestResync.syncedRows ?? latestResync.rows ?? 0 }}
          <span v-if="latestResync.error"> · 错误：{{ latestResync.error }}</span>
        </div>
      </div>

      <el-table :data="resyncHistory" size="small" stripe style="width: 100%; margin-top: 12px" empty-text="暂无单表重同步历史">
        <el-table-column prop="id" label="作业 ID" width="130" show-overflow-tooltip>
          <template #default="{ row }"><span class="mono">{{ row.id }}</span></template>
        </el-table-column>
        <el-table-column prop="table" label="表名" min-width="150" show-overflow-tooltip>
          <template #default="{ row }"><span class="mono">{{ row.table }}</span></template>
        </el-table-column>
        <el-table-column label="状态" width="110">
          <template #default="{ row }"><el-tag size="small" effect="plain">{{ row.state || row.status }}</el-tag></template>
        </el-table-column>
        <el-table-column label="行数" width="90" align="right">
          <template #default="{ row }"><span class="tabular-nums">{{ row.syncedRows ?? row.rows ?? 0 }}</span></template>
        </el-table-column>
        <el-table-column label="摘要/错误" min-width="180" show-overflow-tooltip>
          <template #default="{ row }">{{ row.error || row.message || '-' }}</template>
        </el-table-column>
      </el-table>
    </div>

    <!-- Mode 3: SLA, Sync Probe & Table Group Split / Rebalance -->
    <div v-else>
      <!-- Critical Table SLA -->
      <div class="panel-box">
        <div class="inspect-head">
          <strong>关键表 SLA 策略与状态</strong>
          <el-button size="small" @click="loadSlaAndProbe">刷新</el-button>
        </div>
        <div class="grid-4" style="margin-top: 10px">
          <el-select v-model="slaForm.table" size="small" placeholder="选择表" style="width: 100%">
            <el-option v-for="t in task.tables || []" :key="t" :label="t" :value="t" />
          </el-select>
          <el-input-number v-model="slaForm.freshnessMinutes" size="small" :min="1" style="width: 100%" placeholder="新鲜度(分)" />
          <el-input-number v-model="slaForm.parityAgeMinutes" size="small" :min="5" style="width: 100%" placeholder="对账龄(分)" />
          <div style="display: flex; align-items: center; gap: 8px">
            <el-switch v-model="slaForm.enabled" size="small" />
            <el-button v-if="auth.isAdmin" type="primary" size="small" :disabled="!slaForm.table" @click="saveSla">
              保存 SLA
            </el-button>
          </div>
        </div>
        <el-table v-if="slaRows.length" :data="slaRows" size="small" stripe style="width: 100%; margin-top: 10px">
          <el-table-column label="表" min-width="150">
            <template #default="{ row }"><span class="mono">{{ row.policy?.table }}</span></template>
          </el-table-column>
          <el-table-column prop="state" label="状态" width="100" />
          <el-table-column prop="parityState" label="对账" width="100" />
          <el-table-column label="告警原因" min-width="200" show-overflow-tooltip>
            <template #default="{ row }">{{ (row.reasons || []).join('; ') || '-' }}</template>
          </el-table-column>
        </el-table>
      </div>

      <!-- Sync Probe -->
      <div class="panel-box" style="margin-top: 12px">
        <div class="inspect-head">
          <strong>端到端同步延迟探针 (Sync Probe)</strong>
          <el-tag v-if="probeView?.state" size="small" effect="plain">
            {{ probeView.state }} {{ probeView.latencyMs != null ? `(${probeView.latencyMs} ms)` : '' }}
          </el-tag>
        </div>
        <div class="grid-4" style="margin-top: 10px">
          <el-select v-model="probeForm.table" size="small" placeholder="探测表" style="width: 100%">
            <el-option v-for="t in task.tables || []" :key="t" :label="t" :value="t" />
          </el-select>
          <el-input-number v-model="probeForm.intervalSeconds" size="small" :min="15" style="width: 100%" />
          <el-input-number v-model="probeForm.alertAfterSeconds" size="small" :min="5" style="width: 100%" />
          <div style="display: flex; align-items: center; gap: 8px">
            <el-switch v-model="probeForm.enabled" size="small" />
            <el-button v-if="auth.isAdmin" type="primary" size="small" @click="saveProbe">保存探针</el-button>
          </div>
        </div>
      </div>

      <!-- Quality Schedules Summary -->
      <div v-if="qualitySchedules.length" class="panel-box" style="margin-top: 12px">
        <div class="inspect-head"><strong>已配置定时对账策略 ({{ qualitySchedules.length }})</strong></div>
        <pre class="code-box mono" style="max-height: 120px">{{ JSON.stringify(qualitySchedules, null, 2) }}</pre>
      </div>

      <!-- Table Groups Split / Rebalance / Group Action -->
      <div v-if="auth.isAdmin" class="panel-box" style="margin-top: 12px">
        <div class="inspect-head">
          <strong>大表拆分与表组再均衡</strong>
          <div style="display: flex; gap: 6px">
            <el-button
              v-if="task.groupParentId"
              size="small"
              type="success"
              plain
              @click="runGroupAction('start')"
            >
              启动全表组
            </el-button>
            <el-button
              v-if="task.groupParentId"
              size="small"
              type="warning"
              plain
              @click="runGroupAction('stop')"
            >
              停止全表组
            </el-button>
          </div>
        </div>

        <div class="dsp-toolbar" style="margin-top: 10px; margin-bottom: 8px">
          <div class="dsp-toolbar-left">
            <span class="muted-meta">大表行数阈值：</span>
            <el-input-number v-model="splitThreshold" size="small" :min="10000" :step="100000" style="width: 160px" />
            <el-button size="small" :loading="splitLoading" @click="proposeSplit">生成拆分方案</el-button>
          </div>
          <div v-if="splitProposal" class="dsp-toolbar-right">
            <el-checkbox v-model="confirmFreshSnapshots" size="small">确认子组从新快照启动</el-checkbox>
            <el-button type="warning" size="small" :disabled="!confirmFreshSnapshots" @click="applySplit">
              执行拆分
            </el-button>
          </div>
        </div>
        <pre v-if="splitProposal" class="code-box mono" style="max-height: 150px">{{ JSON.stringify(splitProposal, null, 2) }}</pre>

        <el-divider v-if="task.groupParentId" />
        <div v-if="task.groupParentId" class="rebalance-box">
          <div class="grid-3">
            <el-select v-model="rebalanceTables" multiple collapse-tags size="small" placeholder="选择需迁出的表">
              <el-option v-for="t in task.tables || []" :key="t" :label="t" :value="t" />
            </el-select>
            <el-input v-model="rebalanceName" size="small" placeholder="新子任务名称" />
            <div style="display: flex; gap: 6px">
              <el-button size="small" :disabled="!rebalanceTables.length" @click="previewRebalance">预检再均衡</el-button>
              <el-button
                size="small"
                type="primary"
                :disabled="!rebalancePreview"
                @click="applyRebalance"
              >
                执行再均衡
              </el-button>
            </div>
          </div>
          <pre v-if="rebalancePreview" class="code-box mono" style="max-height: 130px; margin-top: 8px">{{ JSON.stringify(rebalancePreview, null, 2) }}</pre>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue';
import { ElMessage } from 'element-plus';
import { platformApi, SyncTaskSummary } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';
import TrendLineChart, { TrendPoint } from '@/components/TrendLineChart.vue';

const props = defineProps<{ task: SyncTaskSummary }>();
const emit = defineEmits<{ (e: 'changed'): void }>();
const auth = useAuthStore();

const subMode = ref<'inspect' | 'resync' | 'sla'>('inspect');
const modeOptions = [
  { label: '上线体检与诊断', value: 'inspect' },
  { label: '单表重同步', value: 'resync' },
  { label: 'SLA · 探针 · 表组拆分', value: 'sla' },
];

// Inspection
const busyKey = ref('');
const inspectKind = ref('');
const inspectTitle = ref('');
const inspectResult = ref<any>(null);

function formatShortTs(ts?: number): string {
  if (!ts) return '-';
  const d = new Date(ts);
  if (Number.isNaN(d.getTime())) return '-';
  const p = (n: number) => String(n).padStart(2, '0');
  return `${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

const trendSamples = computed<any[]>(() => {
  const r = inspectResult.value;
  if (!r) return [];
  if (Array.isArray(r)) return r;
  if (Array.isArray(r.samples)) return r.samples;
  if (Array.isArray(r.points)) return r.points;
  return [];
});

const trendLatencyPoints = computed<TrendPoint[]>(() =>
  trendSamples.value.map((s: any, idx: number) => ({
    label: formatShortTs(s.at || s.timestamp || s.sampledAt) || `#${idx + 1}`,
    value: Number(s.latencyMs ?? s.probeLatencyMs ?? s.lagMs ?? 0),
  }))
);

const trendRowsPoints = computed<TrendPoint[]>(() =>
  trendSamples.value.map((s: any, idx: number) => ({
    label: formatShortTs(s.at || s.timestamp || s.sampledAt) || `#${idx + 1}`,
    value: Number(s.committedEvents ?? s.writtenRows ?? s.rows ?? s.checkpointId ?? 0),
  }))
);

const progressRows = computed<any[]>(() => {
  const r = inspectResult.value;
  if (!r) return [];
  if (Array.isArray(r)) return r;
  if (Array.isArray(r.tables)) return r.tables;
  return [];
});

async function runCheck(kind: string) {
  busyKey.value = kind;
  inspectKind.value = kind;
  try {
    switch (kind) {
      case 'preflight':
        inspectTitle.value = '启动预检 (Preflight)';
        inspectResult.value = await platformApi.taskPreflight(props.task.id);
        break;
      case 'launch':
        inspectTitle.value = '上线体检 (Launch Inspection)';
        inspectResult.value = await platformApi.taskLaunchInspection(props.task.id, 0);
        break;
      case 'diag':
        inspectTitle.value = '综合运行诊断 (Diagnostics)';
        inspectResult.value = await platformApi.taskDiagnostics(props.task.id);
        break;
      case 'progress':
        inspectTitle.value = '按表同步进度 (Table Progress)';
        inspectResult.value = await platformApi.taskTableProgress(props.task.id);
        break;
      case 'wal':
        inspectTitle.value = 'WAL 复制槽状态 (WAL Slots)';
        inspectResult.value = await platformApi.taskWalSlots(props.task.id);
        break;
      case 'retention':
        inspectTitle.value = '源库日志保留风险 (Log Retention Risk)';
        inspectResult.value = await platformApi.taskLogRetentionRisk(props.task.id);
        break;
      case 'trends':
        inspectTitle.value = '历史同步趋势 (Sync Trends)';
        inspectResult.value = await platformApi.taskSyncTrends(props.task.id);
        break;
      case 'schema':
        inspectTitle.value = 'Schema 变更历史 (Schema History)';
        inspectResult.value = await platformApi.getTaskSchemaHistory(props.task.id);
        break;
    }
  } catch (e: any) {
    ElMessage.error(e.message || '执行诊断失败');
  } finally {
    busyKey.value = '';
  }
}

async function sampleSchema() {
  busyKey.value = 'schemaSample';
  try {
    inspectTitle.value = '最新 Schema 采样结果';
    inspectResult.value = await platformApi.sampleTaskSchemaHistory(props.task.id, 0);
    ElMessage.success('Schema 采样完成');
  } catch (e: any) {
    ElMessage.error(e.message || 'Schema 采样失败');
  } finally {
    busyKey.value = '';
  }
}

async function confirmInitial() {
  try {
    await platformApi.confirmInitialComplete(props.task.id);
    ElMessage.success('已确认全量初始化完成');
    emit('changed');
  } catch (e: any) {
    ElMessage.error(e.message || '操作失败');
  }
}

async function confirmRemoteStop() {
  try {
    await platformApi.confirmRemoteStopped(props.task.id, true);
    ElMessage.success('已确认远程作业停止');
    emit('changed');
  } catch (e: any) {
    ElMessage.error(e.message || '操作失败');
  }
}

// Single Table Resync
const resyncSubmitting = ref(false);
const latestResync = ref<Record<string, any> | null>(null);
const resyncHistory = ref<any[]>([]);
const resyncForm = reactive({
  table: '',
  writeMode: 'UPSERT',
  keyFrom: '',
  keyTo: '',
  timeColumn: '',
  from: '',
  to: '',
  confirmQuiesced: false,
});

async function loadResyncData() {
  try {
    const [latest, hist] = await Promise.all([
      platformApi.latestTableResync(props.task.id).catch(() => null),
      platformApi.tableResyncHistory(props.task.id).catch(() => []),
    ]);
    latestResync.value = latest;
    resyncHistory.value = Array.isArray(hist) ? hist : [];
  } catch {
    // ignore
  }
}

async function submitResync() {
  resyncSubmitting.value = true;
  try {
    latestResync.value = await platformApi.submitTableResync(props.task.id, {
      table: resyncForm.table,
      writeMode: resyncForm.writeMode,
      keyFrom: resyncForm.keyFrom.trim() || null,
      keyTo: resyncForm.keyTo.trim() || null,
      timeColumn: resyncForm.timeColumn.trim() || null,
      from: resyncForm.from.trim() || null,
      to: resyncForm.to.trim() || null,
      confirmQuiesced: resyncForm.confirmQuiesced,
    });
    ElMessage.success('单表重同步作业已提交');
    await loadResyncData();
  } catch (e: any) {
    ElMessage.error(e.message || '提交重同步失败');
  } finally {
    resyncSubmitting.value = false;
  }
}

async function pollResyncStatus(jobId: string) {
  try {
    latestResync.value = await platformApi.tableResyncStatus(props.task.id, jobId);
  } catch (e: any) {
    ElMessage.error(e.message || '查询重同步进度失败');
  }
}

async function cancelResync(jobId: string) {
  try {
    latestResync.value = await platformApi.cancelTableResync(props.task.id, jobId);
    ElMessage.success('已请求取消单表重同步');
    await loadResyncData();
  } catch (e: any) {
    ElMessage.error(e.message || '取消失败');
  }
}

// SLA, Sync Probe, Quality Schedules, Table Groups
const slaRows = ref<any[]>([]);
const slaForm = reactive({
  table: '',
  enabled: true,
  freshnessMinutes: 15,
  parityAgeMinutes: 1440,
  groupProbeLimitMs: 30000,
});
const probeView = ref<Record<string, any> | null>(null);
const probeForm = reactive({
  enabled: false,
  table: '',
  intervalSeconds: 60,
  alertAfterSeconds: 30,
});
const qualitySchedules = ref<any[]>([]);

async function loadSlaAndProbe() {
  try {
    const [sla, probe, scheds] = await Promise.all([
      platformApi.getTaskTableSla(props.task.id).catch(() => []),
      platformApi.getTaskSyncProbe(props.task.id).catch(() => null),
      platformApi.listQualitySchedules(props.task.id).catch(() => []),
    ]);
    slaRows.value = Array.isArray(sla) ? sla : [];
    probeView.value = probe;
    if (probe?.settings) {
      Object.assign(probeForm, probe.settings);
    }
    qualitySchedules.value = Array.isArray(scheds) ? scheds : [];
  } catch {
    // ignore
  }
}

async function saveSla() {
  try {
    slaRows.value = await platformApi.saveTaskTableSla(props.task.id, { ...slaForm });
    ElMessage.success('关键表 SLA 策略已保存');
  } catch (e: any) {
    ElMessage.error(e.message || '保存 SLA 失败');
  }
}

async function saveProbe() {
  try {
    probeView.value = await platformApi.saveTaskSyncProbe(props.task.id, { ...probeForm });
    ElMessage.success('同步延迟探针配置已更新');
  } catch (e: any) {
    ElMessage.error(e.message || '保存探针失败');
  }
}

// Table Group Split & Rebalance
const splitThreshold = ref(1000000);
const splitLoading = ref(false);
const splitProposal = ref<Record<string, any> | null>(null);
const confirmFreshSnapshots = ref(false);
const rebalanceTables = ref<string[]>([]);
const rebalanceName = ref('');
const rebalancePreview = ref<Record<string, any> | null>(null);

async function proposeSplit() {
  splitLoading.value = true;
  try {
    splitProposal.value = await platformApi.proposeTaskTableGroups(props.task.id, splitThreshold.value);
  } catch (e: any) {
    ElMessage.error(e.message || '生成拆分建议失败');
  } finally {
    splitLoading.value = false;
  }
}

async function applySplit() {
  if (!splitProposal.value) return;
  try {
    await platformApi.splitTaskTableGroups(props.task.id, {
      groups: splitProposal.value.groups || [],
      confirmFreshSnapshots: confirmFreshSnapshots.value,
      revision: Number(splitProposal.value.revision || 0),
    });
    ElMessage.success('任务表组拆分已完成');
    splitProposal.value = null;
    emit('changed');
  } catch (e: any) {
    ElMessage.error(e.message || '执行拆分失败');
  }
}

async function previewRebalance() {
  try {
    rebalancePreview.value = await platformApi.previewTaskRebalance(props.task.id, {
      tables: rebalanceTables.value,
      name: rebalanceName.value.trim() || `${props.task.name}-rebalance`,
      revision: Number((props.task as any).groupRevision || 0),
      confirm: false,
    });
  } catch (e: any) {
    ElMessage.error(e.message || '再均衡预检失败');
  }
}

async function applyRebalance() {
  if (!rebalancePreview.value) return;
  try {
    await platformApi.applyTaskRebalance(props.task.id, {
      tables: rebalanceTables.value,
      name: rebalanceName.value.trim() || `${props.task.name}-rebalance`,
      revision: Number(rebalancePreview.value.revision ?? 0),
      confirm: true,
    });
    ElMessage.success('表组再均衡执行完成');
    rebalancePreview.value = null;
    rebalanceTables.value = [];
    emit('changed');
  } catch (e: any) {
    ElMessage.error(e.message || '执行再均衡失败');
  }
}

async function runGroupAction(action: 'start' | 'stop') {
  const familyId = (props.task as any).groupParentId;
  if (!familyId) return;
  try {
    await platformApi.taskGroupAction(familyId, action);
    ElMessage.success(action === 'start' ? '已下发全表组启动指令' : '已下发全表组停止指令');
    emit('changed');
  } catch (e: any) {
    ElMessage.error(e.message || '表组操作失败');
  }
}

watch(subMode, (mode) => {
  if (mode === 'resync') loadResyncData();
  if (mode === 'sla') loadSlaAndProbe();
});

onMounted(() => {
  const first = props.task.tables?.[0] || '';
  resyncForm.table = first;
  slaForm.table = first;
  probeForm.table = first;
});
</script>

<style scoped>
.gov-wrap {
  display: flex;
  flex-direction: column;
}
.panel-box,
.inspect-box {
  background: var(--dsp-surface-2);
  border: 1px solid var(--dsp-border);
  border-radius: var(--dsp-radius-sm);
  padding: 12px 14px;
}
.inspect-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: 13px;
}
.confirm-bar {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 12px;
}
.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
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
  margin: 8px 0 0;
  padding: 10px;
  border-radius: var(--dsp-radius-sm);
  background: var(--dsp-bg);
  border: 1px solid var(--dsp-border);
  max-height: 360px;
  overflow: auto;
  font-size: 12px;
  line-height: 1.5;
}
.visual-trends {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 10px;
  margin-top: 10px;
}
@media (max-width: 720px) {
  .visual-trends {
    grid-template-columns: 1fr;
  }
}
</style>
