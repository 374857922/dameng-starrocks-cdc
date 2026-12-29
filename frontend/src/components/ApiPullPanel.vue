<template>
  <div>
    <div class="dsp-toolbar">
      <div class="dsp-toolbar-left">
        <el-input v-model="keyword" size="small" clearable placeholder="搜索 API 拉取任务..." style="width: 220px" />
        <el-button size="small" @click="openPoolDialog">并发池设置</el-button>
      </div>
      <div class="dsp-toolbar-right">
        <el-button type="primary" size="small" :disabled="auth.isStandby" @click="openCreate">
          <el-icon style="margin-right: 4px"><Plus /></el-icon>
          新建 API 拉取
        </el-button>
      </div>
    </div>

    <el-table :data="pagedTasks" stripe style="width: 100%" empty-text="暂无外部 API 拉取任务">
      <el-table-column prop="name" label="任务名称" min-width="160" show-overflow-tooltip />
      <el-table-column label="接口地址" min-width="220" show-overflow-tooltip>
        <template #default="{ row }"><span class="mono">{{ row.endpoint || row.url || row.source?.url || '-' }}</span></template>
      </el-table-column>
      <el-table-column label="目标表" min-width="150" show-overflow-tooltip>
        <template #default="{ row }">
          <span class="mono">{{ row.targetTable || [row.target?.namespace, row.target?.table].filter(Boolean).join('.') || '-' }}</span>
        </template>
      </el-table-column>
      <el-table-column label="调度" width="130">
        <template #default="{ row }">
          <span class="mono">{{ row.cron || (row.intervalMinutes ? `每 ${row.intervalMinutes} 分` : '手动') }}</span>
        </template>
      </el-table-column>
      <el-table-column label="状态" width="105">
        <template #default="{ row }">
          <el-tag size="small" :type="apiTaskStatusType(row)" effect="plain">
            {{ apiTaskStatusLabel(row) }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column label="操作" width="280" fixed="right">
        <template #default="{ row }">
          <div class="dsp-action-row">
            <el-button link size="small" class="dsp-action-btn-secondary" :disabled="auth.isStandby" @click="runTask(row.id)">立即拉取</el-button>
            <el-button
              link
              size="small"
              :class="row.paused ? 'dsp-action-btn-start' : 'dsp-action-btn-stop'"
              :disabled="auth.isStandby"
              @click="togglePause(row.id, !row.paused)"
            >
              {{ row.paused ? '恢复' : '暂停' }}
            </el-button>
            <el-button link size="small" class="dsp-action-btn-secondary" :disabled="auth.isStandby" @click="openEdit(row.id)">编辑</el-button>
            <el-dropdown trigger="click" @command="handleMore(row, $event)">
              <el-button link size="small" class="dsp-action-btn-secondary">更多</el-button>
              <template #dropdown>
                <el-dropdown-menu>
                  <el-dropdown-item command="backfill" :disabled="auth.isStandby">历史时间区间补拉</el-dropdown-item>
                  <el-dropdown-item command="rotate" :disabled="auth.isStandby">轮换认证凭据</el-dropdown-item>
                  <el-dropdown-item divided command="delete" class="dsp-dropdown-danger" :disabled="auth.isStandby">删除任务</el-dropdown-item>
                </el-dropdown-menu>
              </template>
            </el-dropdown>
          </div>
        </template>
      </el-table-column>
    </el-table>

    <div class="dsp-pagination-bar">
      <span class="muted-meta tabular-nums">共 {{ filteredTasks.length }} 项</span>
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

    <!-- Full Create / Edit Drawer -->
    <el-drawer v-model="drawerOpen" :title="editingId ? '编辑外部 API 拉取' : '新建外部 API 拉取'" size="760px" destroy-on-close>
      <el-form :model="form" label-position="top">
        <el-form-item label="任务名称" required>
          <el-input v-model="form.name" placeholder="例如：政务开放平台-事项清单拉取" />
        </el-form-item>

        <div class="grid-3">
          <el-form-item label="请求方法">
            <el-select v-model="form.source.method" style="width: 100%">
              <el-option label="GET" value="GET" />
              <el-option label="POST" value="POST" />
            </el-select>
          </el-form-item>
          <el-form-item label="认证方式">
            <el-select v-model="form.source.auth" style="width: 100%">
              <el-option label="无认证 (NONE)" value="NONE" />
              <el-option label="Bearer Token" value="BEARER" />
              <el-option label="Basic 账号密码" value="BASIC" />
              <el-option label="自定义 Header" value="HEADER" />
              <el-option label="OAuth2 Client" value="OAUTH" />
            </el-select>
          </el-form-item>
          <el-form-item label="分页模式">
            <el-select v-model="form.source.pagination" style="width: 100%">
              <el-option label="单页 (SINGLE)" value="SINGLE" />
              <el-option label="页码 (PAGE)" value="PAGE" />
              <el-option label="偏移量 (OFFSET)" value="OFFSET" />
              <el-option label="游标 (CURSOR)" value="CURSOR" />
            </el-select>
          </el-form-item>
        </div>

        <el-form-item label="接口 URL（须在 CDC_API_PULL_ORIGINS 白名单内）" required>
          <el-input v-model="form.source.url" placeholder="https://api.internal.gov/v1/records" />
        </el-form-item>

        <div class="grid-3">
          <el-form-item label="记录数组 JSON Pointer">
            <el-input v-model="form.source.records" placeholder="/data/list" />
          </el-form-item>
          <el-form-item label="参数传递位置">
            <el-select v-model="form.source.paramLocation" style="width: 100%">
              <el-option label="URL Query" value="QUERY" />
              <el-option label="POST JSON Body" value="BODY" />
            </el-select>
          </el-form-item>
          <el-form-item v-if="form.source.pagination !== 'SINGLE'" label="分页参数名">
            <el-input v-model="form.source.parameter" placeholder="page / offset / cursor" />
          </el-form-item>
        </div>

        <div v-if="form.source.auth !== 'NONE'" class="grid-2">
          <el-form-item v-if="['BASIC', 'OAUTH'].includes(form.source.auth)" label="用户名 / Client ID">
            <el-input v-model="form.source.username" />
          </el-form-item>
          <el-form-item v-if="['BASIC', 'BEARER', 'OAUTH'].includes(form.source.auth)" label="密码 / Token / Secret">
            <el-input v-model="form.source.secret" type="password" show-password autocomplete="new-password" />
          </el-form-item>
          <el-form-item v-if="form.source.auth === 'OAUTH'" label="OAuth Token URL">
            <el-input v-model="form.source.tokenUrl" placeholder="https://api.internal.gov/oauth/token" />
          </el-form-item>
        </div>

        <el-form-item v-if="form.source.method === 'POST'" label="基础 POST JSON 请求体（可选）">
          <el-input v-model="form.source.body" type="textarea" :rows="2" placeholder='{"pageSize": 100}' />
        </el-form-item>

        <el-form-item label="自定义 Header（每行 Name: Value，可选）">
          <el-input v-model="headersText" type="textarea" :rows="2" placeholder="X-Api-Key: your-key" />
        </el-form-item>

        <div class="dsp-toolbar">
          <el-button type="primary" plain :loading="previewing" @click="runPreview">1. 测试接口并探测字段</el-button>
          <span class="muted-meta">已映射 {{ form.fields.length }} 个字段</span>
        </div>

        <el-table v-if="form.fields.length > 0" :data="form.fields" size="small" border max-height="200" style="margin-bottom: 14px">
          <el-table-column prop="path" label="响应字段路径" min-width="150">
            <template #default="{ row }"><span class="mono">{{ row.path }}</span></template>
          </el-table-column>
          <el-table-column label="目标列名" min-width="150">
            <template #default="{ row }"><el-input v-model="row.column" size="small" /></template>
          </el-table-column>
          <el-table-column label="目标类型" width="130">
            <template #default="{ row }"><el-input v-model="row.kind" size="small" /></template>
          </el-table-column>
          <el-table-column label="主键" width="64" align="center">
            <template #default="{ row }">
              <el-checkbox
                :model-value="form.keys.includes(row.column)"
                @change="toggleKey(row.column, Boolean($event))"
              />
            </template>
          </el-table-column>
        </el-table>

        <div class="grid-3">
          <el-form-item label="目标数据源" required>
            <el-select v-model="form.targetSourceId" filterable style="width: 100%">
              <el-option v-for="d in dataSources" :key="d.id" :label="`[${d.type.toUpperCase()}] ${d.name}`" :value="d.id!" />
            </el-select>
          </el-form-item>
          <el-form-item label="目标库 / Schema" required>
            <el-input v-model="form.targetNamespace" placeholder="ods / public" />
          </el-form-item>
          <el-form-item label="目标表名" required>
            <el-input v-model="form.targetTable" placeholder="api_records" />
          </el-form-item>
        </div>

        <div class="grid-2">
          <el-form-item label="调度间隔（分钟）">
            <el-input-number v-model="form.intervalMinutes" :min="0" :max="10080" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="或 5 段 Cron（优先）">
            <el-input v-model="form.cron" placeholder="例如：0 */1 * * *" />
          </el-form-item>
        </div>

        <div class="dsp-toolbar">
          <div class="dsp-toolbar-left">
            <el-button size="small" :disabled="form.fields.length === 0" @click="previewDdl">预览建表 DDL</el-button>
            <el-button size="small" type="success" plain :disabled="form.fields.length === 0" @click="createTargetTable">
              一键在目标库建表
            </el-button>
          </div>
          <el-checkbox v-if="editingId" v-model="resetProgress" size="small">保存后重置增量水位</el-checkbox>
        </div>
        <pre v-if="ddlSql" class="code-box mono">{{ ddlSql }}</pre>
      </el-form>

      <template #footer>
        <el-button @click="drawerOpen = false">取消</el-button>
        <el-button type="primary" :loading="saving" @click="saveTask">保存任务</el-button>
      </template>
    </el-drawer>

    <!-- Backfill Dialog -->
    <el-dialog v-model="backfillOpen" title="历史时间区间补拉" width="440px" destroy-on-close>
      <el-form :model="backfillForm" label-position="top">
        <el-form-item label="起始时间" required>
          <el-input v-model="backfillForm.from" placeholder="2026-12-01T00:00:00Z" />
        </el-form-item>
        <el-form-item label="结束时间" required>
          <el-input v-model="backfillForm.to" placeholder="2026-12-02T00:00:00Z" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="backfillOpen = false">取消</el-button>
        <el-button type="primary" :loading="actionBusy" @click="submitBackfill">提交补拉</el-button>
      </template>
    </el-dialog>

    <!-- Rotate Credentials Dialog -->
    <el-dialog v-model="rotateOpen" title="轮换 API 认证凭据" width="460px" destroy-on-close>
      <el-form :model="rotateForm" label-position="top">
        <el-form-item label="新用户名 / Client ID（可选）">
          <el-input v-model="rotateForm.username" />
        </el-form-item>
        <el-form-item label="新密钥 / Token（可选）">
          <el-input v-model="rotateForm.secret" type="password" show-password autocomplete="new-password" />
        </el-form-item>
        <el-form-item label="新 Header（每行 Name: Value，可选）">
          <el-input v-model="rotateForm.headersText" type="textarea" :rows="3" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="rotateOpen = false">取消</el-button>
        <el-button type="primary" :loading="actionBusy" @click="submitRotate">确认更新</el-button>
      </template>
    </el-dialog>

    <!-- Pool Settings Dialog -->
    <el-dialog v-model="poolOpen" title="API 拉取并发池设置" width="400px" destroy-on-close>
      <el-form :model="poolForm" label-position="top">
        <el-form-item label="工作线程池大小 (poolSize)">
          <el-input-number v-model="poolForm.poolSize" :min="1" :max="16" style="width: 100%" />
        </el-form-item>
        <el-form-item label="最大并发拉取任务数 (maxConcurrent)">
          <el-input-number v-model="poolForm.maxConcurrent" :min="1" :max="16" style="width: 100%" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="poolOpen = false">取消</el-button>
        <el-button type="primary" :loading="actionBusy" @click="savePoolSettings">保存</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { computed, reactive, ref } from 'vue';
import { ElMessage, ElMessageBox } from 'element-plus';
import { Plus } from '@element-plus/icons-vue';
import { DataSourceItem, platformApi } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';

const auth = useAuthStore();

const props = defineProps<{
  tasks: any[];
  dataSources: DataSourceItem[];
}>();

const emit = defineEmits<{ (e: 'reload'): void }>();

const keyword = ref('');
const page = ref(1);
const pageSize = ref(10);

const filteredTasks = computed(() => {
  const kw = keyword.value.trim().toLowerCase();
  if (!kw) return props.tasks;
  return props.tasks.filter((t) => JSON.stringify(t).toLowerCase().includes(kw));
});

const pagedTasks = computed(() => {
  const start = (page.value - 1) * pageSize.value;
  return filteredTasks.value.slice(start, start + pageSize.value);
});

const drawerOpen = ref(false);
const editingId = ref<string | null>(null);
const resetProgress = ref(false);
const previewing = ref(false);
const saving = ref(false);
const headersText = ref('');
const ddlSql = ref('');

const form = reactive({
  name: '',
  source: {
    url: '',
    method: 'GET',
    body: '',
    auth: 'NONE',
    username: '',
    secret: '',
    tokenUrl: '',
    scope: '',
    records: '/data',
    pagination: 'SINGLE',
    parameter: 'page',
    nextCursor: '',
    paramLocation: 'QUERY',
  },
  fields: [] as Array<{ path: string; column: string; kind: string; nullable?: boolean }>,
  keys: [] as string[],
  targetSourceId: '',
  targetNamespace: '',
  targetTable: '',
  intervalMinutes: 60,
  cron: '',
});

function apiTaskStatusLabel(row: any): string {
  if (row.running) return 'RUNNING';
  if (row.paused) return '已暂停';
  const last = Array.isArray(row.history) && row.history.length > 0 ? row.history[row.history.length - 1] : null;
  return last?.status || row.status || 'READY';
}

function apiTaskStatusType(row: any): 'success' | 'warning' | 'danger' | 'info' {
  if (row.paused) return 'info';
  const s = apiTaskStatusLabel(row).toUpperCase();
  if (s.includes('FAIL') || s.includes('ERR')) return 'danger';
  if (s === 'RUNNING') return 'warning';
  return 'success';
}

function parseHeaders(text: string): Record<string, string> {
  const map: Record<string, string> = {};
  for (const line of text.split('\n')) {
    const idx = line.indexOf(':');
    if (idx > 0) {
      const k = line.slice(0, idx).trim();
      const v = line.slice(idx + 1).trim();
      if (k) map[k] = v;
    }
  }
  return map;
}

function openCreate() {
  editingId.value = null;
  resetProgress.value = false;
  ddlSql.value = '';
  headersText.value = '';
  Object.assign(form, {
    name: '',
    source: {
      url: '',
      method: 'GET',
      body: '',
      auth: 'NONE',
      username: '',
      secret: '',
      tokenUrl: '',
      scope: '',
      records: '/data',
      pagination: 'SINGLE',
      parameter: 'page',
      nextCursor: '',
      paramLocation: 'QUERY',
    },
    fields: [],
    keys: [],
    targetSourceId: '',
    targetNamespace: '',
    targetTable: '',
    intervalMinutes: 60,
    cron: '',
  });
  drawerOpen.value = true;
}

async function openEdit(id: string) {
  try {
    const view = await platformApi.getApiPullEditView(id);
    const task = view?.task || view;
    editingId.value = id;
    resetProgress.value = false;
    ddlSql.value = '';
    form.name = task.name || '';
    Object.assign(form.source, task.source || {});
    headersText.value = Object.entries(task.source?.headers || {})
      .map(([k, v]) => `${k}: ${v}`)
      .join('\n');
    form.fields = Array.isArray(task.target?.fields) ? JSON.parse(JSON.stringify(task.target.fields)) : [];
    form.keys = Array.isArray(task.target?.keys) ? [...task.target.keys] : [];
    form.targetSourceId = task.target?.sourceId || '';
    form.targetNamespace = task.target?.namespace || '';
    form.targetTable = task.target?.table || '';
    form.intervalMinutes = task.intervalMinutes ?? 60;
    form.cron = task.cron || '';
    drawerOpen.value = true;
  } catch (e: any) {
    ElMessage.error(e.message || '读取 API 任务配置失败');
  }
}

function buildSourcePayload() {
  return {
    ...form.source,
    url: form.source.url.trim(),
    headers: parseHeaders(headersText.value),
  };
}

function buildTargetPayload() {
  return {
    sourceId: form.targetSourceId,
    namespace: form.targetNamespace.trim(),
    table: form.targetTable.trim(),
    fields: form.fields,
    keys: form.keys,
  };
}

async function runPreview() {
  previewing.value = true;
  try {
    const res = await platformApi.previewApiPull(buildSourcePayload());
    form.fields = Array.isArray(res?.fields) ? res.fields : [];
    if (Array.isArray(res?.suggestedKeys) && form.keys.length === 0) {
      form.keys = [...res.suggestedKeys];
    }
    ElMessage.success(`探测成功，发现 ${form.fields.length} 个字段`);
  } catch (e: any) {
    ElMessage.error(e.message || '接口探测失败');
  } finally {
    previewing.value = false;
  }
}

function toggleKey(col: string, checked: boolean) {
  if (checked && !form.keys.includes(col)) form.keys.push(col);
  if (!checked) form.keys = form.keys.filter((k) => k !== col);
}

async function previewDdl() {
  try {
    const res = await platformApi.apiPullDdl(buildTargetPayload());
    ddlSql.value = res.sql || '';
  } catch (e: any) {
    ElMessage.error(e.message || '生成建表 DDL 失败');
  }
}

async function createTargetTable() {
  try {
    await platformApi.apiPullCreateTable(buildTargetPayload());
    ElMessage.success('已在目标库成功建表');
  } catch (e: any) {
    ElMessage.error(e.message || '建表失败');
  }
}

async function saveTask() {
  const input = {
    name: form.name.trim(),
    source: buildSourcePayload(),
    target: buildTargetPayload(),
    intervalMinutes: form.intervalMinutes,
    cron: form.cron.trim() || null,
  };
  saving.value = true;
  try {
    if (editingId.value) {
      await platformApi.updateApiPullTask(editingId.value, { task: input, resetProgress: resetProgress.value });
      ElMessage.success('API 拉取任务已更新');
    } else {
      await platformApi.createApiPullTask(input);
      ElMessage.success('API 拉取任务已创建');
    }
    drawerOpen.value = false;
    emit('reload');
  } catch (e: any) {
    ElMessage.error(e.message || '保存失败');
  } finally {
    saving.value = false;
  }
}

async function runTask(id: string) {
  try {
    await platformApi.runApiPullTask(id);
    ElMessage.success('已加入拉取队列');
    emit('reload');
  } catch (e: any) {
    ElMessage.error(e.message || '触发失败');
  }
}

async function togglePause(id: string, pause: boolean) {
  try {
    await platformApi.pauseApiPullTask(id, pause);
    ElMessage.success(pause ? '已暂停' : '已恢复');
    emit('reload');
  } catch (e: any) {
    ElMessage.error(e.message || '操作失败');
  }
}

const actionBusy = ref(false);
const activeTaskId = ref('');
const backfillOpen = ref(false);
const backfillForm = reactive({ from: '', to: '' });
const rotateOpen = ref(false);
const rotateForm = reactive({ username: '', secret: '', headersText: '' });
const poolOpen = ref(false);
const poolForm = reactive({ poolSize: 4, maxConcurrent: 4 });

async function handleMore(row: any, cmd: string) {
  activeTaskId.value = row.id;
  if (cmd === 'backfill') {
    backfillForm.from = '';
    backfillForm.to = '';
    backfillOpen.value = true;
    return;
  }
  if (cmd === 'rotate') {
    rotateForm.username = '';
    rotateForm.secret = '';
    rotateForm.headersText = '';
    rotateOpen.value = true;
    return;
  }
  if (cmd === 'delete') {
    try {
      await ElMessageBox.confirm(`确认删除 API 拉取任务「${row.name}」？`, '删除确认', { type: 'warning' });
      await platformApi.deleteApiPullTask(row.id);
      ElMessage.success('已删除');
      emit('reload');
    } catch (e: any) {
      if (e !== 'cancel') ElMessage.error(e.message || '删除失败');
    }
  }
}

async function submitBackfill() {
  actionBusy.value = true;
  try {
    await platformApi.backfillApiPullTask(activeTaskId.value, {
      from: backfillForm.from.trim(),
      to: backfillForm.to.trim(),
    });
    ElMessage.success('历史补拉任务已入队');
    backfillOpen.value = false;
    emit('reload');
  } catch (e: any) {
    ElMessage.error(e.message || '提交补拉失败');
  } finally {
    actionBusy.value = false;
  }
}

async function submitRotate() {
  actionBusy.value = true;
  try {
    await platformApi.rotateApiPullCredentials(activeTaskId.value, {
      username: rotateForm.username.trim() || undefined,
      secret: rotateForm.secret || undefined,
      headers: rotateForm.headersText.trim() ? parseHeaders(rotateForm.headersText) : undefined,
    });
    ElMessage.success('认证凭据已轮换');
    rotateOpen.value = false;
  } catch (e: any) {
    ElMessage.error(e.message || '轮换失败');
  } finally {
    actionBusy.value = false;
  }
}

async function openPoolDialog() {
  try {
    const st = await platformApi.getApiPullSettings();
    if (st?.limits) {
      poolForm.poolSize = st.limits.poolSize ?? 4;
      poolForm.maxConcurrent = st.limits.maxConcurrent ?? 4;
    }
  } catch {
    // ignore
  }
  poolOpen.value = true;
}

async function savePoolSettings() {
  actionBusy.value = true;
  try {
    await platformApi.updateApiPullSettings({ ...poolForm });
    ElMessage.success('并发池配置已更新');
    poolOpen.value = false;
  } catch (e: any) {
    ElMessage.error(e.message || '保存失败');
  } finally {
    actionBusy.value = false;
  }
}
</script>

<style scoped>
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

.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.code-box {
  margin: 8px 0 0;
  padding: 12px;
  border-radius: 8px;
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  font-size: 12px;
  max-height: 200px;
  overflow: auto;
  color: var(--dsp-text-secondary);
}
</style>
