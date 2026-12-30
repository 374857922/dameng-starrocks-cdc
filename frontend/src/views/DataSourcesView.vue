<template>
  <div>
    <div class="dsp-page-header">
      <div>
        <h1 class="dsp-page-title">数据源与体检</h1>
        <p class="dsp-page-subtitle tabular-nums">共 {{ list.length }} 个已配置连接</p>
      </div>
      <div class="dsp-toolbar-right">
        <el-button :loading="loading" @click="loadDataSources">
          <el-icon style="margin-right: 4px"><Refresh /></el-icon>
          刷新
        </el-button>
        <el-button v-if="auth.isAdmin" type="primary" :disabled="auth.isStandby" @click="openCreate">
          <el-icon style="margin-right: 4px"><Plus /></el-icon>
          新增数据源
        </el-button>
      </div>
    </div>

    <div :class="viewMode === 'table' ? 'dsp-card ds-container' : 'ds-flat-container'">
      <div class="dsp-toolbar">
        <div class="dsp-toolbar-left">
          <el-input
            v-model="keyword"
            clearable
            placeholder="搜索名称 / 主机 / 库名"
            style="width: 240px"
            :prefix-icon="Search"
          />
          <el-select v-model="typeFilter" style="width: 160px">
            <el-option label="全部类型" value="ALL" />
            <el-option v-for="t in availableTypes" :key="t.value" :label="t.label" :value="t.value" />
          </el-select>
        </div>

        <div class="dsp-toolbar-right">
          <el-radio-group v-model="viewMode" size="small">
            <el-radio-button value="cards">
              <el-icon><Grid /></el-icon>
              <span style="margin-left: 4px">卡片</span>
            </el-radio-button>
            <el-radio-button value="table">
              <el-icon><List /></el-icon>
              <span style="margin-left: 4px">表格</span>
            </el-radio-button>
          </el-radio-group>
        </div>
      </div>

      <el-skeleton :loading="loading && list.length === 0" animated :rows="6">
        <template v-if="pagedList.length === 0">
          <el-empty description="暂无匹配的数据源" />
        </template>

        <!-- Card Grid View -->
        <div v-else-if="viewMode === 'cards'" class="ds-grid">
          <article v-for="ds in pagedList" :key="ds.id" class="dsp-card dsp-card-interactive ds-card">
            <div class="ds-card-head">
              <div class="ds-card-title-wrap">
                <span class="ds-type-badge">{{ (ds.type || '').toUpperCase() }}</span>
                <h3 class="ds-card-name" :title="ds.name">{{ ds.name }}</h3>
              </div>
              <el-tag v-if="ds.captureEngine" size="small" type="info" effect="plain">
                {{ ds.captureEngine }}
              </el-tag>
            </div>

            <div class="ds-card-meta">
              <div class="ds-meta-row">
                <span class="ds-meta-k">连接地址</span>
                <span class="ds-meta-v mono" :title="endpointLabel(ds)">{{ endpointLabel(ds) }}</span>
              </div>
              <div class="ds-meta-row">
                <span class="ds-meta-k">库 / 实例</span>
                <span class="ds-meta-v mono">{{ ds.databaseName || '-' }}</span>
              </div>
              <div class="ds-meta-row">
                <span class="ds-meta-k">账号</span>
                <span class="ds-meta-v mono">{{ ds.username || '-' }}</span>
              </div>
              <div v-if="ds.description" class="ds-meta-desc">{{ ds.description }}</div>
            </div>

            <div class="ds-card-actions">
              <el-button size="small" @click="runDiagnose(ds)">
                <el-icon style="margin-right: 4px"><FirstAidKit /></el-icon>
                体检
              </el-button>
              <el-button v-if="auth.isAdmin" size="small" :disabled="auth.isStandby" @click="openEdit(ds)">
                编辑
              </el-button>
              <el-popconfirm
                v-if="auth.isAdmin"
                title="确认删除该数据源？需先停止关联任务。"
                confirm-button-text="删除"
                cancel-button-text="取消"
                @confirm="handleDelete(ds)"
              >
                <template #reference>
                  <el-button size="small" type="danger" plain :disabled="auth.isStandby">删除</el-button>
                </template>
              </el-popconfirm>
            </div>
          </article>
        </div>

        <!-- Table View -->
        <el-table v-else :data="pagedList" stripe style="width: 100%">
          <el-table-column prop="name" label="名称" min-width="170" show-overflow-tooltip />
          <el-table-column label="类型" width="120">
            <template #default="{ row }">
              <el-tag size="small" effect="plain">{{ (row.type || '').toUpperCase() }}</el-tag>
            </template>
          </el-table-column>
          <el-table-column label="连接地址" min-width="210" show-overflow-tooltip>
            <template #default="{ row }">
              <span class="mono">{{ endpointLabel(row) }}</span>
            </template>
          </el-table-column>
          <el-table-column prop="databaseName" label="库 / 实例" min-width="130" show-overflow-tooltip />
          <el-table-column prop="username" label="账号" width="120" show-overflow-tooltip />
          <el-table-column prop="description" label="备注" min-width="160" show-overflow-tooltip />
          <el-table-column label="操作" width="210" fixed="right">
            <template #default="{ row }">
              <el-button link type="primary" size="small" @click="runDiagnose(row)">CDC 体检</el-button>
              <el-button v-if="auth.isAdmin" link type="primary" size="small" :disabled="auth.isStandby" @click="openEdit(row)">
                编辑
              </el-button>
              <el-popconfirm
                v-if="auth.isAdmin"
                title="确认删除该数据源？"
                @confirm="handleDelete(row)"
              >
                <template #reference>
                  <el-button link type="danger" size="small" :disabled="auth.isStandby">删除</el-button>
                </template>
              </el-popconfirm>
            </template>
          </el-table-column>
        </el-table>
      </el-skeleton>

      <div class="dsp-pagination-bar">
        <span class="page-meta tabular-nums">共 {{ filteredList.length }} 个数据源</span>
        <el-pagination
          v-model:current-page="page"
          v-model:page-size="pageSize"
          :page-sizes="[9, 12, 24, 48]"
          :total="filteredList.length"
          layout="sizes, prev, pager, next"
          background
          small
        />
      </div>
    </div>

    <!-- Create / Edit Drawer -->
    <el-drawer
      v-model="editorOpen"
      :title="editingId ? '编辑数据源' : '新增数据源'"
      size="520px"
      destroy-on-close
    >
      <el-form :model="form" label-position="top">
        <el-form-item label="数据源名称" required>
          <el-input v-model="form.name" placeholder="例如：生产-SQLServer2012 或 StarRocks-ODS" />
        </el-form-item>

        <div class="form-row-2">
          <el-form-item label="数据库类型" required>
            <el-select v-model="form.type" style="width: 100%" @change="onTypeChange">
              <el-option v-for="t in availableTypes" :key="t.value" :label="t.label" :value="t.value" />
            </el-select>
          </el-form-item>

          <el-form-item v-if="engineOptions.length > 0" label="捕获引擎">
            <el-select v-model="form.captureEngine" style="width: 100%">
              <el-option v-for="eng in engineOptions" :key="eng.value" :label="eng.label" :value="eng.value" />
            </el-select>
          </el-form-item>
        </div>

        <div class="form-row-2">
          <el-form-item label="主机地址 (Host)" required>
            <el-input v-model="form.host" placeholder="例如：10.100.247.108" />
          </el-form-item>
          <el-form-item label="端口 (Port)" required>
            <el-input-number v-model="form.port" :min="1" :max="65535" style="width: 100%" controls-position="right" />
          </el-form-item>
        </div>

        <el-form-item label="数据库 / 实例 / Topic 名称">
          <el-input v-model="form.databaseName" placeholder="例如：ods_db / SYSDBA / ORCL" />
        </el-form-item>

        <el-form-item v-if="needsLoadUrl" :label="loadUrlLabel">
          <el-input v-model="form.loadUrl" :placeholder="loadUrlPlaceholder" />
        </el-form-item>

        <div class="form-row-2">
          <el-form-item label="用户名">
            <el-input v-model="form.username" autocomplete="off" />
          </el-form-item>
          <el-form-item label="密码">
            <el-input
              v-model="form.password"
              type="password"
              show-password
              :placeholder="editingId ? '留空或保持 ****** 表示不修改' : '请输入密码'"
              autocomplete="new-password"
            />
          </el-form-item>
        </div>

        <el-form-item label="自定义 JDBC 参数（每行 key=value，可选）">
          <div v-if="jdbcPresetTemplates.length > 0" class="jdbc-helper-bar">
            <span class="jdbc-helper-label">快捷模板：</span>
            <el-button
              v-for="tpl in jdbcPresetTemplates"
              :key="tpl.label"
              size="small"
              plain
              @click="applyJdbcTemplate(tpl.lines)"
            >
              {{ tpl.label }}
            </el-button>
          </div>
          <el-input
            v-model="jdbcParamsText"
            type="textarea"
            :rows="3"
            placeholder="例如：&#10;sslMode=DISABLED&#10;allowPublicKeyRetrieval=true"
          />
          <div v-if="allowedJdbcParams.length > 0" class="jdbc-allowlist">
            <span class="jdbc-helper-label">允许参数（点击插入）：</span>
            <button
              v-for="param in allowedJdbcParams"
              :key="param"
              type="button"
              class="jdbc-param-chip mono"
              @click="appendJdbcParam(param)"
            >
              {{ param }}
            </button>
          </div>
        </el-form-item>

        <el-form-item label="备注说明">
          <el-input v-model="form.description" placeholder="可选，用于区分业务域或环境" />
        </el-form-item>
      </el-form>

      <template #footer>
        <div class="drawer-footer-bar">
          <el-button :loading="testingInDrawer" @click="testFromDrawer">测试连接与体检</el-button>
          <div>
            <el-button @click="editorOpen = false">取消</el-button>
            <el-button type="primary" :loading="saving" @click="saveDataSource">保存</el-button>
          </div>
        </div>
      </template>
    </el-drawer>

    <!-- Diagnostic Drawer -->
    <el-drawer v-model="diagOpen" :title="`CDC 连通性体检 · ${diagTargetName}`" size="640px">
      <el-skeleton :loading="diagLoading" animated :rows="6">
        <template v-if="diagReport">
          <el-alert
            :type="diagReport.ok ? 'success' : 'error'"
            :title="diagReport.summary"
            :closable="false"
            show-icon
            style="margin-bottom: 16px"
          />

          <div v-if="diagReport.jdbcUrl" class="diag-url-box mono">
            {{ diagReport.jdbcUrl }}
          </div>

          <div class="diag-checks">
            <div v-for="item in diagReport.checks" :key="item.key || item.title" class="diag-check-item">
              <div class="diag-check-head">
                <span class="diag-check-title">{{ item.title }}</span>
                <el-tag
                  size="small"
                  :type="item.status === 'PASS' ? 'success' : item.status === 'WARN' ? 'warning' : 'danger'"
                  effect="plain"
                >
                  {{ item.status }}
                </el-tag>
              </div>
              <div v-if="item.value" class="diag-check-val mono">{{ item.value }}</div>
              <div v-if="item.detail" class="diag-check-detail">{{ item.detail }}</div>
              <div v-if="item.fixSql" class="diag-sql-wrap">
                <pre class="mono">{{ item.fixSql }}</pre>
                <el-button size="small" text type="primary" @click="copyText(item.fixSql)">复制 SQL</el-button>
              </div>
            </div>
          </div>
        </template>
      </el-skeleton>
    </el-drawer>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue';
import { ElMessage } from 'element-plus';
import { FirstAidKit, Grid, List, Plus, Refresh, Search } from '@element-plus/icons-vue';
import { DataSourceItem, DiagnosticReport, platformApi } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';

const auth = useAuthStore();

const ALL_TYPES = [
  { value: 'dameng', label: '达梦 DM8', port: 5236 },
  { value: 'kingbase', label: '人大金仓 KingbaseES', port: 54321 },
  { value: 'mysql', label: 'MySQL', port: 3306 },
  { value: 'postgres', label: 'PostgreSQL', port: 5432 },
  { value: 'sqlserver', label: 'SQL Server', port: 1433 },
  { value: 'starrocks', label: 'StarRocks', port: 9030 },
  { value: 'oracle', label: 'Oracle', port: 1521 },
  { value: 'tidb', label: 'TiDB', port: 4000 },
  { value: 'mongodb', label: 'MongoDB', port: 27017 },
  { value: 'doris', label: 'Apache Doris', port: 9030 },
  { value: 'kafka', label: 'Kafka', port: 9092 },
  { value: 'oceanbase', label: 'OceanBase', port: 2881 },
  { value: 'db2', label: 'IBM Db2', port: 50000 },
];

const availableTypes = computed(() => {
  const allowed = auth.health?.allowedDataSourceTypes;
  if (auth.health?.edition === 'core' && allowed && allowed.length > 0) {
    const set = new Set(allowed.map((s) => s.toLowerCase()));
    return ALL_TYPES.filter((t) => set.has(t.value));
  }
  return ALL_TYPES;
});

const loading = ref(false);
const list = ref<DataSourceItem[]>([]);
const keyword = ref('');
const typeFilter = ref('ALL');
const viewMode = ref<'cards' | 'table'>('cards');
const page = ref(1);
const pageSize = ref(12);

const filteredList = computed(() => {
  const kw = keyword.value.trim().toLowerCase();
  return list.value.filter((ds) => {
    if (typeFilter.value !== 'ALL' && ds.type?.toLowerCase() !== typeFilter.value) return false;
    if (kw) {
      const hay = `${ds.name} ${ds.host || ''} ${ds.databaseName || ''} ${ds.type || ''}`.toLowerCase();
      return hay.includes(kw);
    }
    return true;
  });
});

const pagedList = computed(() => {
  const start = (page.value - 1) * pageSize.value;
  return filteredList.value.slice(start, start + pageSize.value);
});

watch([keyword, typeFilter], () => {
  page.value = 1;
});

function endpointLabel(ds: DataSourceItem): string {
  if (ds.uri) return ds.uri;
  if (ds.host && ds.port) return `${ds.host}:${ds.port}`;
  return ds.host || '-';
}

// Editor Drawer
const editorOpen = ref(false);
const editingId = ref<string | null>(null);
const saving = ref(false);
const testingInDrawer = ref(false);
const jdbcParamsText = ref('');

const form = reactive<DataSourceItem>({
  name: '',
  type: 'mysql',
  captureEngine: '',
  host: '',
  port: 3306,
  loadUrl: '',
  databaseName: '',
  username: '',
  password: '',
  description: '',
});

const engineOptions = computed(() => {
  if (form.type === 'dameng') return [{ value: 'debezium', label: 'Debezium 1.9.7 (推荐)' }];
  if (form.type === 'kingbase') return [{ value: 'debezium', label: 'Debezium 1.9.7' }];
  if (form.type === 'tidb') {
    return [
      { value: 'ticdc', label: 'SQL 跨库 / TiCDC 交接模式（免 PD）' },
      { value: 'tidb-cdc', label: 'TiDB CDC（直连 PD/TiKV 多表）' },
    ];
  }
  return [];
});

const needsLoadUrl = computed(
  () =>
    ['starrocks', 'doris', 'oceanbase'].includes(form.type) ||
    (form.type === 'tidb' && form.captureEngine === 'tidb-cdc')
);
const loadUrlLabel = computed(() => {
  if (form.type === 'tidb') return 'PD 地址（host:port，逗号分隔）';
  if (form.type === 'oceanbase') return 'Binlog 接入地址（host:port）';
  return 'HTTP Load 地址（FE 8030，多个用分号分隔）';
});
const loadUrlPlaceholder = computed(() => {
  if (form.type === 'tidb') return '10.0.0.1:2379,10.0.0.2:2379';
  return 'http://10.100.247.108:8030';
});

const JDBC_ALLOWLIST: Record<string, string[]> = {
  mysql: ['allowPublicKeyRetrieval', 'characterEncoding', 'connectTimeout', 'rewriteBatchedStatements', 'socketTimeout', 'sslMode', 'tcpKeepAlive'],
  tidb: ['allowPublicKeyRetrieval', 'characterEncoding', 'connectTimeout', 'rewriteBatchedStatements', 'socketTimeout', 'sslMode', 'tcpKeepAlive'],
  starrocks: ['allowPublicKeyRetrieval', 'characterEncoding', 'connectTimeout', 'rewriteBatchedStatements', 'socketTimeout', 'sslMode', 'tcpKeepAlive'],
  doris: ['allowPublicKeyRetrieval', 'characterEncoding', 'connectTimeout', 'rewriteBatchedStatements', 'socketTimeout', 'sslMode', 'tcpKeepAlive'],
  oceanbase: ['allowPublicKeyRetrieval', 'characterEncoding', 'connectTimeout', 'rewriteBatchedStatements', 'socketTimeout', 'sslMode', 'tcpKeepAlive'],
  postgres: ['ApplicationName', 'connectTimeout', 'reWriteBatchedInserts', 'socketTimeout', 'sslmode', 'tcpKeepAlive'],
  kingbase: ['ApplicationName', 'connectTimeout', 'reWriteBatchedInserts', 'socketTimeout', 'sslmode', 'tcpKeepAlive'],
  sqlserver: ['applicationName', 'encrypt', 'hostNameInCertificate', 'loginTimeout', 'multiSubnetFailover', 'socketTimeout', 'trustServerCertificate'],
  dameng: ['appName', 'connectTimeout', 'sessionTimeout', 'socketTimeout'],
  oracle: ['oracle.jdbc.ReadTimeout', 'oracle.net.CONNECT_TIMEOUT'],
  db2: ['blockingReadConnectionTimeout', 'loginTimeout', 'sslConnection'],
};

const JDBC_TEMPLATES: Record<string, Array<{ label: string; lines: string[] }>> = {
  mysql: [
    { label: 'MySQL 8 免 SSL', lines: ['allowPublicKeyRetrieval=true', 'sslMode=DISABLED'] },
    { label: '高吞吐批写', lines: ['rewriteBatchedStatements=true', 'connectTimeout=15000', 'socketTimeout=120000'] },
  ],
  tidb: [
    { label: 'TiDB 内网推荐', lines: ['sslMode=DISABLED', 'connectTimeout=15000', 'socketTimeout=120000'] },
  ],
  sqlserver: [
    { label: 'SQL Server 2012 兼容', lines: ['encrypt=false', 'trustServerCertificate=true', 'loginTimeout=30'] },
    { label: 'SSL 信任自签证书', lines: ['encrypt=true', 'trustServerCertificate=true'] },
  ],
  postgres: [
    { label: 'PG 内网免 SSL + 批写', lines: ['sslmode=disable', 'reWriteBatchedInserts=true', 'tcpKeepAlive=true'] },
  ],
  kingbase: [
    { label: '金仓内网优化', lines: ['sslmode=disable', 'reWriteBatchedInserts=true', 'connectTimeout=20'] },
  ],
  dameng: [
    { label: '达梦长连接防超时', lines: ['connectTimeout=30000', 'socketTimeout=120000', 'sessionTimeout=0'] },
  ],
  oracle: [
    { label: 'Oracle 超时保护', lines: ['oracle.net.CONNECT_TIMEOUT=15000', 'oracle.jdbc.ReadTimeout=120000'] },
  ],
};

const allowedJdbcParams = computed(() => JDBC_ALLOWLIST[form.type] || []);
const jdbcPresetTemplates = computed(() => JDBC_TEMPLATES[form.type] || []);

function applyJdbcTemplate(lines: string[]) {
  const existing = new Map<string, string>();
  for (const row of jdbcParamsText.value.split('\n')) {
    const idx = row.indexOf('=');
    if (idx > 0) existing.set(row.slice(0, idx).trim(), row.slice(idx + 1).trim());
  }
  for (const row of lines) {
    const idx = row.indexOf('=');
    if (idx > 0) existing.set(row.slice(0, idx).trim(), row.slice(idx + 1).trim());
  }
  jdbcParamsText.value = Array.from(existing.entries())
    .map(([k, v]) => `${k}=${v}`)
    .join('\n');
}

function appendJdbcParam(param: string) {
  const current = jdbcParamsText.value.trim();
  if (new RegExp(`^${param.replace('.', '\\.')}=`, 'mi').test(current)) return;
  jdbcParamsText.value = current ? `${current}\n${param}=` : `${param}=`;
}

function onTypeChange(type: string) {
  const found = ALL_TYPES.find((t) => t.value === type);
  if (found && !editingId.value) {
    form.port = found.port;
  }
  form.captureEngine = engineOptions.value[0]?.value || '';
}

function openCreate() {
  editingId.value = null;
  Object.assign(form, {
    id: undefined,
    name: '',
    type: 'mysql',
    captureEngine: '',
    host: '',
    port: 3306,
    loadUrl: '',
    databaseName: '',
    username: '',
    password: '',
    description: '',
  });
  jdbcParamsText.value = '';
  editorOpen.value = true;
}

function openEdit(ds: DataSourceItem) {
  editingId.value = ds.id || null;
  Object.assign(form, {
    id: ds.id,
    name: ds.name,
    type: ds.type,
    captureEngine: ds.type === 'tidb' && !ds.captureEngine ? 'ticdc' : ds.captureEngine || '',
    host: ds.host || '',
    port: ds.port || 3306,
    loadUrl: ds.loadUrl || '',
    databaseName: ds.databaseName || '',
    username: ds.username || '',
    password: ds.password || '',
    description: ds.description || '',
  });
  jdbcParamsText.value = Object.entries(ds.jdbcParameters || {})
    .map(([k, v]) => `${k}=${v}`)
    .join('\n');
  editorOpen.value = true;
}

function buildPayload(): DataSourceItem {
  const jdbcParameters: Record<string, string> = {};
  for (const line of jdbcParamsText.value.split('\n')) {
    const trimmed = line.trim();
    if (!trimmed || !trimmed.includes('=')) continue;
    const idx = trimmed.indexOf('=');
    const k = trimmed.slice(0, idx).trim();
    const v = trimmed.slice(idx + 1).trim();
    if (k) jdbcParameters[k] = v;
  }
  return {
    id: editingId.value || undefined,
    name: form.name.trim(),
    type: form.type,
    captureEngine:
      form.captureEngine && form.captureEngine !== 'ticdc' ? form.captureEngine : undefined,
    host: form.host?.trim(),
    port: form.port,
    loadUrl: form.loadUrl?.trim() || undefined,
    databaseName: form.databaseName?.trim() || undefined,
    username: form.username?.trim() || undefined,
    password: form.password,
    description: form.description?.trim() || undefined,
    jdbcParameters,
  };
}

async function saveDataSource() {
  if (!form.name.trim() || !form.host?.trim()) {
    ElMessage.warning('请填写数据源名称和主机地址');
    return;
  }
  saving.value = true;
  try {
    const payload = buildPayload();
    if (editingId.value) {
      await platformApi.updateDataSource(editingId.value, payload);
      ElMessage.success('数据源已更新');
    } else {
      await platformApi.createDataSource(payload);
      ElMessage.success('数据源已创建');
    }
    editorOpen.value = false;
    await loadDataSources();
  } catch (e: any) {
    ElMessage.error(e.message || '保存失败');
  } finally {
    saving.value = false;
  }
}

async function handleDelete(ds: DataSourceItem) {
  if (!ds.id) return;
  try {
    await platformApi.deleteDataSource(ds.id);
    ElMessage.success('数据源已删除');
    await loadDataSources();
  } catch (e: any) {
    ElMessage.error(e.message || '删除失败');
  }
}

// Diagnostic Drawer
const diagOpen = ref(false);
const diagLoading = ref(false);
const diagTargetName = ref('');
const diagReport = ref<DiagnosticReport | null>(null);

async function runDiagnose(ds: DataSourceItem) {
  diagTargetName.value = ds.name;
  diagReport.value = null;
  diagOpen.value = true;
  diagLoading.value = true;
  try {
    diagReport.value = await platformApi.testDataSource(ds);
  } catch (e: any) {
    diagReport.value = {
      ok: false,
      summary: e.message || '体检请求失败',
      checks: [],
    };
  } finally {
    diagLoading.value = false;
  }
}

async function testFromDrawer() {
  testingInDrawer.value = true;
  try {
    await runDiagnose(buildPayload());
  } finally {
    testingInDrawer.value = false;
  }
}

async function copyText(text: string) {
  try {
    await navigator.clipboard.writeText(text);
    ElMessage.success('已复制到剪贴板');
  } catch {
    ElMessage.warning('浏览器限制复制，请手动选择');
  }
}

async function loadDataSources() {
  loading.value = true;
  try {
    list.value = await platformApi.listDataSources();
  } catch (e: any) {
    ElMessage.error(e.message || '加载数据源失败');
  } finally {
    loading.value = false;
  }
}

onMounted(() => {
  loadDataSources();
});
</script>

<style scoped>
.ds-container {
  padding: 18px 20px;
}

.ds-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 14px;
}

@media (max-width: 1180px) {
  .ds-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

@media (max-width: 760px) {
  .ds-grid {
    grid-template-columns: 1fr;
  }
}

.ds-flat-container {
  padding: 2px 0;
}

.ds-card {
  padding: 18px 20px;
  display: flex;
  flex-direction: column;
  justify-content: space-between;
  gap: 14px;
  background: var(--dsp-surface);
  border-radius: var(--dsp-radius);
}

.ds-card-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}

.ds-card-title-wrap {
  display: flex;
  align-items: center;
  gap: 8px;
  min-width: 0;
}

.ds-type-badge {
  font-size: 11px;
  font-weight: 600;
  letter-spacing: 0.02em;
  padding: 2px 8px;
  border-radius: 6px;
  background: var(--dsp-fill-2);
  color: var(--dsp-text-secondary);
  flex-shrink: 0;
}

.ds-card-name {
  margin: 0;
  font-size: 14.5px;
  font-weight: 600;
  letter-spacing: -0.01em;
  color: var(--dsp-text);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.ds-card-meta {
  display: flex;
  flex-direction: column;
  gap: 6px;
  font-size: 12px;
}

.ds-meta-row {
  display: flex;
  justify-content: space-between;
  gap: 12px;
}

.ds-meta-k {
  color: var(--dsp-text-muted);
  flex-shrink: 0;
}

.ds-meta-v {
  color: var(--dsp-text-secondary);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.ds-meta-desc {
  margin-top: 4px;
  padding-top: 6px;
  border-top: 1px dashed var(--dsp-border);
  color: var(--dsp-text-muted);
  font-size: 12px;
}

.ds-card-actions {
  display: flex;
  align-items: center;
  gap: 8px;
  padding-top: 11px;
  border-top: 1px solid var(--dsp-separator);
}

.form-row-2 {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 12px;
}

.drawer-footer-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.page-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.diag-url-box {
  padding: 10px 12px;
  border-radius: 6px;
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  font-size: 12px;
  word-break: break-all;
  margin-bottom: 16px;
  color: var(--dsp-text-secondary);
}

.diag-checks {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.diag-check-item {
  padding: 12px 14px;
  border-radius: 8px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}

.diag-check-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
}

.diag-check-title {
  font-size: 13px;
  font-weight: 600;
  color: var(--dsp-text);
}

.diag-check-val {
  margin-top: 6px;
  font-size: 12px;
  color: var(--dsp-accent);
}

.diag-check-detail {
  margin-top: 4px;
  font-size: 12px;
  color: var(--dsp-text-secondary);
}

.diag-sql-wrap {
  margin-top: 8px;
  padding: 8px 10px;
  border-radius: 6px;
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
}

.diag-sql-wrap pre {
  margin: 0;
  font-size: 12px;
  white-space: pre-wrap;
  color: var(--dsp-text);
}

.jdbc-helper-bar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
  margin-bottom: 8px;
}

.jdbc-helper-label {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.jdbc-allowlist {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 5px;
  margin-top: 6px;
}

.jdbc-param-chip {
  font-size: 11px;
  padding: 2px 7px;
  border-radius: 4px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
  color: var(--dsp-text-secondary);
  cursor: pointer;
  transition: border-color 0.14s var(--dsp-ease), color 0.14s var(--dsp-ease);
}

.jdbc-param-chip:hover {
  border-color: var(--el-color-primary);
  color: var(--el-color-primary);
}
</style>
