<template>
  <el-drawer
    :model-value="modelValue"
    :title="editingId ? `编辑同步任务 · ${form.name}` : '新建实时同步任务'"
    size="840px"
    destroy-on-close
    @update:model-value="emit('update:modelValue', $event)"
  >
    <el-steps :active="step" finish-status="success" simple style="margin-bottom: 18px">
      <el-step title="1. 链路与基础" />
      <el-step title="2. 选表与映射" />
      <el-step title="3. 汇聚/调优与 YAML" />
    </el-steps>

    <!-- Step 0: Basic & Source/Sink -->
    <el-form v-show="step === 0" :model="form" label-position="top">
      <el-form-item label="任务名称" required>
        <el-input v-model="form.name" placeholder="例如：SQLServer2012-核心业务表同步至StarRocks" />
      </el-form-item>

      <div class="grid-2">
        <el-form-item label="源端数据源" required>
          <el-select v-model="form.sourceId" filterable style="width: 100%" placeholder="选择源库">
            <el-option
              v-for="ds in sourceCandidates"
              :key="ds.id"
              :label="`[${ds.type.toUpperCase()}] ${ds.name}`"
              :value="ds.id!"
            />
          </el-select>
        </el-form-item>

        <el-form-item label="目标端数据源" required>
          <el-select v-model="form.sinkId" filterable style="width: 100%" placeholder="选择目标库" @change="loadTargetDbs">
            <el-option
              v-for="ds in dataSources"
              :key="ds.id"
              :label="`[${ds.type.toUpperCase()}] ${ds.name}`"
              :value="ds.id!"
            />
          </el-select>
        </el-form-item>
      </div>

      <div class="grid-2">
        <el-form-item label="目标数据库 / Schema">
          <el-select
            v-if="targetDatabases.length > 0"
            v-model="form.targetDatabase"
            filterable
            allow-create
            default-first-option
            style="width: 100%"
            placeholder="选择或输入目标库名"
          >
            <el-option v-for="db in targetDatabases" :key="db" :label="db" :value="db" />
          </el-select>
          <el-input v-else v-model="form.targetDatabase" placeholder="留空默认使用目标数据源配置库" />
        </el-form-item>

        <el-form-item label="启动位点模式">
          <el-select v-model="form.startupMode" style="width: 100%">
            <el-option label="全量快照 + 实时增量 (initial)" value="initial" />
            <el-option label="仅最新增量 (latest-offset)" value="latest-offset" />
            <el-option label="指定位点 / SCN (specific-offset)" value="specific-offset" />
          </el-select>
        </el-form-item>
      </div>

      <div v-if="form.startupMode === 'specific-offset'" class="grid-2">
        <el-form-item label="指定起始 SCN / 位点">
          <el-input-number v-model="form.specificScn" :min="-1" style="width: 100%" controls-position="right" />
        </el-form-item>
      </div>

      <div class="grid-2">
        <el-form-item label="目标表前缀（可选）">
          <el-input v-model="form.tablePrefix" placeholder="例如：ods_" />
        </el-form-item>
        <el-form-item label="目标表名与恢复选项">
          <el-checkbox v-model="form.lowerCaseTableName">目标表名自动转小写</el-checkbox>
          <el-checkbox v-model="form.autoResumeOnBoot">容器重启后自动断点续传</el-checkbox>
          <el-checkbox v-model="form.allowSharedTarget">允许多任务写入同目标表</el-checkbox>
        </el-form-item>
      </div>
    </el-form>

    <!-- Step 1: Table Selection, Batch Config, TiDB Excel Mapping & Column Mapping -->
    <div v-show="step === 1" class="step-section">
      <div class="dsp-toolbar">
        <div class="dsp-toolbar-left">
          <el-button type="primary" plain :loading="loadingTables" :disabled="!form.sourceId" @click="fetchSourceTables">
            拉取源库表清单
          </el-button>
          <el-input v-model="tableSearch" clearable placeholder="筛选源表名..." style="width: 200px" />
          <el-button size="small" :loading="batchPreviewing" :disabled="form.tables.length === 0" @click="runBatchTableConfig">
            批量配表与主键刷新
          </el-button>
          <el-button
            v-if="isTiDbSource"
            size="small"
            type="warning"
            plain
            :disabled="form.tables.length === 0"
            @click="tidbMapOpen = true"
          >
            TiDB 命名/Excel 映射
          </el-button>
        </div>
        <span class="muted-meta tabular-nums">已选 {{ form.tables.length }} 张表</span>
      </div>

      <el-table
        v-if="sourceTables.length > 0"
        :data="pagedSourceTables"
        size="small"
        border
        style="width: 100%; margin-bottom: 10px"
      >
        <el-table-column width="54" align="center">
          <template #default="{ row }">
            <el-checkbox
              :model-value="form.tables.includes(tableFullName(row))"
              @change="toggleTable(row, Boolean($event))"
            />
          </template>
        </el-table-column>
        <el-table-column label="源表" min-width="200" show-overflow-tooltip>
          <template #default="{ row }"><span class="mono">{{ tableFullName(row) }}</span></template>
        </el-table-column>
        <el-table-column label="主键" min-width="140" show-overflow-tooltip>
          <template #default="{ row }"><span class="mono muted-meta">{{ (row.primaryKeys || []).join(', ') || '-' }}</span></template>
        </el-table-column>
        <el-table-column label="估算行数" width="110" align="right">
          <template #default="{ row }"><span class="tabular-nums">{{ row.rowCount ?? '-' }}</span></template>
        </el-table-column>
      </el-table>

      <div v-if="filteredSourceTables.length > tablePageSize" class="mini-pager">
        <el-pagination
          v-model:current-page="tablePage"
          :page-size="tablePageSize"
          :total="filteredSourceTables.length"
          layout="prev, pager, next"
          small
          background
        />
      </div>

      <el-form label-position="top" style="margin-top: 10px">
        <el-form-item label="已选源表清单（每行一张，格式 SCHEMA.TABLE）">
          <el-input
            v-model="tablesText"
            type="textarea"
            :rows="3"
            placeholder="例如：&#10;dbo.orders&#10;dbo.order_items"
            @blur="syncTablesFromText"
          />
        </el-form-item>

        <el-form-item label="自定义表名路由映射（可选，每行 源表=目标表）">
          <el-input
            v-model="customMappingsText"
            type="textarea"
            :rows="3"
            placeholder="例如：&#10;src_db.orders=ods_db.ods_orders_new"
          />
        </el-form-item>

        <div v-if="form.tables.length > 0" class="col-map-panel">
          <div class="col-map-head">
            <span>单表字段名重映射（保留全部源主键列，目标列不重复）</span>
            <div class="dsp-toolbar-right">
              <el-select v-model="mappingTable" size="small" style="width: 220px" placeholder="选择已选表">
                <el-option v-for="t in form.tables" :key="t" :label="t" :value="t" />
              </el-select>
              <el-button size="small" :loading="loadingCols" :disabled="!mappingTable || !form.sourceId" @click="loadColumnsForMapping">
                读取源列
              </el-button>
            </div>
          </div>
          <el-table
            v-if="mappingTable && currentColumnRows.length > 0"
            :data="currentColumnRows"
            size="small"
            border
            max-height="210"
          >
            <el-table-column prop="source" label="源字段" min-width="160">
              <template #default="{ row }"><span class="mono">{{ row.source }}</span></template>
            </el-table-column>
            <el-table-column label="目标字段名" min-width="180">
              <template #default="{ row }">
                <el-input v-model="row.target" size="small" @change="commitColumnMapping" />
              </template>
            </el-table-column>
          </el-table>
        </div>
      </el-form>
    </div>

    <!-- Step 2: Engine Tuning, City Tag Injection, Conflict Check & YAML Preview -->
    <div v-show="step === 2" class="step-section">
      <el-form :model="form" label-position="top">
        <div class="grid-3">
          <el-form-item label="并行度">
            <el-input-number v-model="form.parallelism" :min="1" :max="16" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="刷盘间隔 (ms)">
            <el-input-number v-model="form.flushIntervalMs" :min="500" :max="60000" :step="500" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="JDBC 批大小">
            <el-input-number v-model="form.sinkBatchSize" :min="100" :max="100000" :step="500" style="width: 100%" controls-position="right" />
          </el-form-item>
        </div>

        <div class="grid-3">
          <el-form-item label="StarRocks 副本数">
            <el-input-number v-model="form.replicationNum" :min="1" :max="5" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="StarRocks 分桶数">
            <el-input-number v-model="form.starRocksBuckets" :min="1" :max="128" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="全量分片大小 (行)">
            <el-input-number v-model="form.snapshotChunkSize" :min="0" :max="2000000" :step="10000" style="width: 100%" controls-position="right" />
          </el-form-item>
        </div>

        <div class="grid-3">
          <el-form-item label="分片限速休眠 (ms)">
            <el-input-number v-model="form.snapshotChunkSleepMs" :min="0" :max="10000" :step="100" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="指定 Worker（可选）">
            <el-input v-model="form.workerNode" placeholder="留空表示本机执行" />
          </el-form-item>
          <el-form-item label="远程 Flink 集群（可选）">
            <el-input v-model="form.remoteFlinkCluster" placeholder="host:8081，留空为内置" />
          </el-form-item>
        </div>

        <div class="switch-row">
          <el-checkbox v-model="form.schemaChangeEnabled">启用 Schema 自动演化 (DDL)</el-checkbox>
          <el-checkbox v-model="form.autoCreateTable">目标表自动建表</el-checkbox>
          <el-checkbox v-model="form.ignoreDropColumn">忽略删列 (防误删)</el-checkbox>
          <el-checkbox v-model="form.dlqEnabled">写入死信队列 (DLQ)</el-checkbox>
          <el-checkbox v-model="form.starRocksFencing">StarRocks Fencing</el-checkbox>
          <el-checkbox v-model="form.postgresFencing">PostgreSQL Fencing</el-checkbox>
          <el-checkbox v-model="form.allowKeyless">允许无主键表</el-checkbox>
        </div>

        <el-collapse style="margin-top: 12px">
          <el-collapse-item title="省级汇聚地市标签注入 & 自定义投影 / 行过滤（高级）" name="city">
            <div class="grid-2">
              <el-form-item label="地市编码列名（如 CITY_CODE）">
                <el-input v-model="form.cityTagColumn" placeholder="可选" />
              </el-form-item>
              <el-form-item label="地市编码常量值（如 440100）">
                <el-input v-model="form.cityTagValue" placeholder="可选" />
              </el-form-item>
            </div>
            <div class="grid-2">
              <el-form-item label="地市名称列名（如 CITY_NAME）">
                <el-input v-model="form.cityNameColumn" placeholder="可选" />
              </el-form-item>
              <el-form-item label="地市名称常量值（如 广州市）">
                <el-input v-model="form.cityNameValue" placeholder="可选" />
              </el-form-item>
            </div>
            <el-checkbox v-model="form.appendCityTagToPrimaryKey" style="margin-bottom: 10px">
              自动将地市编码并入每张表的联合主键（防多地市主键冲突）
            </el-checkbox>
            <el-form-item label="自定义 SQL 投影表达式（如 *, UPPER(STATUS) AS STATUS）">
              <el-input v-model="form.customProjection" placeholder="可选" />
            </el-form-item>
            <el-form-item label="行过滤条件（如 DEL_FLAG <> '1'）">
              <el-input v-model="form.rowFilter" placeholder="可选 Flink CDC SQL WHERE 条件" />
            </el-form-item>
          </el-collapse-item>
        </el-collapse>
      </el-form>

      <div class="yaml-preview-bar">
        <span>预检与 Pipeline YAML</span>
        <div class="dsp-toolbar-right">
          <el-button v-if="editingId" size="small" :loading="changePreviewing" @click="runChangePreview">
            配置变更影响预检
          </el-button>
          <el-button size="small" :loading="checkingConflicts" @click="runConflictCheck">检测目标路由冲突</el-button>
          <el-button size="small" :loading="previewingYaml" @click="generateYamlPreview">生成 YAML 预览</el-button>
        </div>
      </div>
      <pre v-if="changePreviewText" class="yaml-box mono" style="margin-bottom: 10px">{{ changePreviewText }}</pre>
      <el-alert
        v-if="conflictSummary"
        :type="conflictHasIssues ? 'warning' : 'success'"
        :title="conflictSummary"
        :closable="false"
        show-icon
        style="margin-bottom: 10px"
      />
      <pre v-if="yamlPreview" class="yaml-box mono">{{ yamlPreview }}</pre>
    </div>

    <!-- TiDB Naming & Excel Mapping Sub-Dialog -->
    <el-dialog v-model="tidbMapOpen" title="TiDB 表名 / 字段名批量规则与 Excel 映射" width="700px" append-to-body>
      <el-form label-position="top">
        <div class="grid-2">
          <el-form-item label="表名规则（支持 {table} / 前缀）">
            <el-input v-model="tidbRule.tablePattern" placeholder="例如：ods_{table}" />
          </el-form-item>
          <el-form-item label="字段名规则（支持 {column}）">
            <el-input v-model="tidbRule.columnPattern" placeholder="例如：{column}" />
          </el-form-item>
        </div>
        <div class="grid-3">
          <el-form-item label="去除源表前缀">
            <el-input v-model="tidbRule.stripPrefix" placeholder="例如：t_" />
          </el-form-item>
          <el-form-item label="字母大小写">
            <el-select v-model="tidbRule.letterCase" style="width: 100%">
              <el-option label="保持原样" value="" />
              <el-option label="全小写" value="lower" />
              <el-option label="全大写" value="upper" />
            </el-select>
          </el-form-item>
          <el-form-item label="下划线转换">
            <el-checkbox v-model="tidbRule.snakeCase">驼峰转下划线</el-checkbox>
          </el-form-item>
        </div>
        <div class="dsp-toolbar">
          <div class="dsp-toolbar-left">
            <el-button type="primary" plain :loading="tidbMapLoading" @click="runTiDbMapping('preview')">
              规则预览
            </el-button>
            <el-button :loading="tidbMapLoading" @click="runTiDbMapping('export')">
              导出 Excel 映射模板 (.xlsx)
            </el-button>
            <input ref="tidbXlsxRef" type="file" accept=".xlsx" style="display: none" @change="importTiDbWorkbook" />
            <el-button :loading="tidbMapLoading" @click="tidbXlsxRef?.click()">
              导入编辑后的 Excel
            </el-button>
          </div>
          <el-button v-if="tidbMapResult?.rows?.length" type="success" @click="applyTiDbMappingResult">
            应用到当前任务
          </el-button>
        </div>
      </el-form>
      <pre v-if="tidbMapResult" class="yaml-box mono">{{ JSON.stringify(tidbMapResult, null, 2) }}</pre>
    </el-dialog>

    <template #footer>
      <div class="drawer-footer-bar">
        <div>
          <el-button v-if="step > 0" @click="step--">上一步</el-button>
        </div>
        <div>
          <el-button @click="emit('update:modelValue', false)">取消</el-button>
          <el-button v-if="step < 2" type="primary" @click="nextStep">下一步</el-button>
          <el-button v-else type="primary" :loading="saving" @click="submitSave">保存任务</el-button>
        </div>
      </div>
    </template>
  </el-drawer>
</template>

<script setup lang="ts">
import { computed, reactive, ref, watch } from 'vue';
import { ElMessage } from 'element-plus';
import { DataSourceItem, platformApi, SourceTableMeta, SyncTaskConfig } from '@/api/platform';

const props = defineProps<{
  modelValue: boolean;
  dataSources: DataSourceItem[];
  editingTask: SyncTaskConfig | null;
}>();

const emit = defineEmits<{
  (e: 'update:modelValue', v: boolean): void;
  (e: 'saved'): void;
}>();

const step = ref(0);
const saving = ref(false);
const editingId = ref<string | null>(null);
const targetDatabases = ref<string[]>([]);

const sourceCandidates = computed(() =>
  props.dataSources.filter((d) => !['starrocks', 'doris', 'kafka', 'elasticsearch'].includes((d.type || '').toLowerCase()))
);

const selectedSource = computed(() => props.dataSources.find((d) => d.id === form.sourceId));
const isTiDbSource = computed(() => (selectedSource.value?.type || '').toLowerCase() === 'tidb');

const form = reactive<SyncTaskConfig>({
  name: '',
  sourceId: '',
  sinkId: '',
  tables: [],
  targetDatabase: '',
  tablePrefix: '',
  lowerCaseTableName: true,
  allowSharedTarget: false,
  customMappings: {},
  tableColumns: {},
  tablePrimaryKeys: {},
  startupMode: 'initial',
  specificScn: -1,
  schemaChangeEnabled: true,
  parallelism: 1,
  replicationNum: 1,
  starRocksBuckets: 4,
  flushIntervalMs: 2000,
  snapshotChunkSize: 100000,
  snapshotChunkSleepMs: 0,
  sinkBatchSize: 1000,
  autoCreateTable: true,
  ignoreDropColumn: true,
  dlqEnabled: false,
  starRocksFencing: false,
  postgresFencing: false,
  allowKeyless: false,
  cityTagColumn: '',
  cityTagValue: '',
  cityNameColumn: '',
  cityNameValue: '',
  appendCityTagToPrimaryKey: true,
  customProjection: '',
  rowFilter: '',
  remoteFlinkCluster: '',
  workerNode: '',
  autoResumeOnBoot: true,
});

const tablesText = ref('');
const customMappingsText = ref('');
const sourceTables = ref<SourceTableMeta[]>([]);
const loadingTables = ref(false);
const tableSearch = ref('');
const tablePage = ref(1);
const tablePageSize = 8;

const mappingTable = ref('');
const loadingCols = ref(false);
const currentColumnRows = ref<Array<{ source: string; target: string }>>([]);

const batchPreviewing = ref(false);
const changePreviewing = ref(false);
const changePreviewText = ref('');
const checkingConflicts = ref(false);
const conflictSummary = ref('');
const conflictHasIssues = ref(false);
const previewingYaml = ref(false);
const yamlPreview = ref('');

// TiDB Mapping
const tidbMapOpen = ref(false);
const tidbMapLoading = ref(false);
const tidbMapResult = ref<Record<string, any> | null>(null);
const tidbXlsxRef = ref<HTMLInputElement | null>(null);
const tidbRule = reactive({
  stripPrefix: '',
  prefix: '',
  letterCase: 'lower',
  snakeCase: false,
  tablePattern: '',
  columnPattern: '',
});

function tableFullName(row: SourceTableMeta): string {
  if (row.fullName) return row.fullName;
  if (row.schema && row.tableName) return `${row.schema}.${row.tableName}`;
  return row.name || row.tableName || '';
}

const filteredSourceTables = computed(() => {
  const kw = tableSearch.value.trim().toLowerCase();
  if (!kw) return sourceTables.value;
  return sourceTables.value.filter((t) => tableFullName(t).toLowerCase().includes(kw));
});

const pagedSourceTables = computed(() => {
  const start = (tablePage.value - 1) * tablePageSize;
  return filteredSourceTables.value.slice(start, start + tablePageSize);
});

watch(
  () => props.modelValue,
  (open) => {
    if (!open) return;
    step.value = 0;
    yamlPreview.value = '';
    conflictSummary.value = '';
    changePreviewText.value = '';
    sourceTables.value = [];
    currentColumnRows.value = [];
    tidbMapResult.value = null;
    const t = props.editingTask;
    editingId.value = t?.id || null;
    Object.assign(form, {
      id: t?.id,
      name: t?.name || '',
      sourceId: t?.sourceId || '',
      sinkId: t?.sinkId || '',
      tables: [...(t?.tables || [])],
      targetDatabase: t?.targetDatabase || '',
      tablePrefix: t?.tablePrefix || '',
      lowerCaseTableName: t?.lowerCaseTableName ?? true,
      allowSharedTarget: Boolean(t?.allowSharedTarget),
      customMappings: { ...(t?.customMappings || {}) },
      tableColumns: JSON.parse(JSON.stringify(t?.tableColumns || {})),
      tablePrimaryKeys: JSON.parse(JSON.stringify(t?.tablePrimaryKeys || {})),
      startupMode: t?.startupMode || 'initial',
      specificScn: t?.specificScn ?? -1,
      schemaChangeEnabled: t?.schemaChangeEnabled ?? true,
      parallelism: t?.parallelism || 1,
      replicationNum: t?.replicationNum || 1,
      starRocksBuckets: t?.starRocksBuckets || 4,
      flushIntervalMs: t?.flushIntervalMs || 2000,
      snapshotChunkSize: t?.snapshotChunkSize ?? 100000,
      snapshotChunkSleepMs: t?.snapshotChunkSleepMs ?? 0,
      sinkBatchSize: t?.sinkBatchSize || 1000,
      autoCreateTable: t?.autoCreateTable ?? true,
      ignoreDropColumn: t?.ignoreDropColumn ?? true,
      dlqEnabled: Boolean(t?.dlqEnabled),
      starRocksFencing: Boolean(t?.starRocksFencing),
      postgresFencing: Boolean(t?.postgresFencing),
      allowKeyless: Boolean(t?.allowKeyless),
      cityTagColumn: t?.cityTagColumn || '',
      cityTagValue: t?.cityTagValue || '',
      cityNameColumn: t?.cityNameColumn || '',
      cityNameValue: t?.cityNameValue || '',
      appendCityTagToPrimaryKey: t?.appendCityTagToPrimaryKey ?? true,
      customProjection: t?.customProjection || '',
      rowFilter: t?.rowFilter || '',
      remoteFlinkCluster: t?.remoteFlinkCluster || '',
      workerNode: t?.workerNode || '',
      autoResumeOnBoot: t?.autoResumeOnBoot ?? true,
    });
    tablesText.value = form.tables.join('\n');
    customMappingsText.value = Object.entries(form.customMappings || {})
      .map(([k, v]) => `${k}=${v}`)
      .join('\n');
    mappingTable.value = form.tables[0] || '';
    if (form.sinkId) loadTargetDbs();
  }
);

async function loadTargetDbs() {
  if (!form.sinkId) {
    targetDatabases.value = [];
    return;
  }
  targetDatabases.value = await platformApi.listTargetDatabases(form.sinkId);
}

async function fetchSourceTables() {
  if (!form.sourceId) return;
  loadingTables.value = true;
  try {
    sourceTables.value = await platformApi.listSourceTables(form.sourceId);
    tablePage.value = 1;
    ElMessage.success(`已获取 ${sourceTables.value.length} 张源表`);
  } catch (e: any) {
    ElMessage.error(e.message || '拉取源表失败');
  } finally {
    loadingTables.value = false;
  }
}

function toggleTable(row: SourceTableMeta, checked: boolean) {
  const full = tableFullName(row);
  if (!full) return;
  if (checked && !form.tables.includes(full)) {
    form.tables.push(full);
    if (row.primaryKeys && row.primaryKeys.length > 0) {
      form.tablePrimaryKeys = { ...(form.tablePrimaryKeys || {}), [full]: row.primaryKeys };
    }
  } else if (!checked) {
    form.tables = form.tables.filter((t) => t !== full);
  }
  tablesText.value = form.tables.join('\n');
  if (!mappingTable.value && form.tables.length > 0) mappingTable.value = form.tables[0];
}

function syncTablesFromText() {
  form.tables = tablesText.value
    .split('\n')
    .map((s) => s.trim())
    .filter(Boolean);
  if (!mappingTable.value && form.tables.length > 0) mappingTable.value = form.tables[0];
}

async function runBatchTableConfig() {
  batchPreviewing.value = true;
  try {
    const res = await platformApi.previewBatchTableConfig({
      draft: buildPayload(),
      prefix: form.tablePrefix || '',
      targetDatabase: form.targetDatabase || '',
      lowerCase: Boolean(form.lowerCaseTableName),
      replaceCustomRoutes: false,
      refreshKeys: true,
    });
    if (res?.routes) {
      form.customMappings = res.routes;
      customMappingsText.value = Object.entries(res.routes)
        .map(([k, v]) => `${k}=${v}`)
        .join('\n');
    }
    if (res?.keys) {
      form.tablePrimaryKeys = res.keys;
    }
    ElMessage.success(`已完成 ${res?.inspectedTables ?? form.tables.length} 张表的路由与主键刷新`);
  } catch (e: any) {
    ElMessage.error(e.message || '批量配表失败');
  } finally {
    batchPreviewing.value = false;
  }
}

async function runTiDbMapping(action: 'preview' | 'export') {
  tidbMapLoading.value = true;
  try {
    const res = await platformApi.tiDbMappingAction(action, {
      draft: buildPayload(),
      stripPrefix: tidbRule.stripPrefix,
      prefix: form.tablePrefix || tidbRule.prefix,
      letterCase: tidbRule.letterCase,
      snakeCase: tidbRule.snakeCase,
      preserveExisting: true,
      tablePattern: tidbRule.tablePattern,
      columnPattern: tidbRule.columnPattern,
    });
    if (action === 'export' && res?.workbook) {
      const bin = atob(res.workbook);
      const bytes = new Uint8Array(bin.length);
      for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
      const blob = new Blob([bytes], {
        type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
      });
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = `tidb-mapping-${form.name || 'template'}.xlsx`;
      a.click();
      URL.revokeObjectURL(url);
      ElMessage.success('已导出 TiDB 映射 Excel 模板');
    } else {
      tidbMapResult.value = res;
      ElMessage.success('TiDB 映射规则预览完成');
    }
  } catch (e: any) {
    ElMessage.error(e.message || 'TiDB 映射预检失败');
  } finally {
    tidbMapLoading.value = false;
  }
}

async function importTiDbWorkbook(ev: Event) {
  const input = ev.target as HTMLInputElement;
  const file = input.files?.[0];
  if (!file) return;
  tidbMapLoading.value = true;
  try {
    const buf = new Uint8Array(await file.arrayBuffer());
    let binary = '';
    for (let i = 0; i < buf.length; i++) binary += String.fromCharCode(buf[i]);
    const res = await platformApi.tiDbMappingAction('import', {
      draft: buildPayload(),
      preserveExisting: false,
      workbook: btoa(binary),
    });
    tidbMapResult.value = res;
    ElMessage.success('Excel 映射文件解析完成，点击「应用到当前任务」生效');
  } catch (e: any) {
    ElMessage.error(e.message || 'Excel 导入失败');
  } finally {
    tidbMapLoading.value = false;
    input.value = '';
  }
}

function applyTiDbMappingResult() {
  const rows: any[] = tidbMapResult.value?.rows || [];
  const nextRoutes: Record<string, string> = { ...(form.customMappings || {}) };
  const nextCols: Record<string, Record<string, string>> = { ...(form.tableColumns || {}) };
  const nextKeys: Record<string, string[]> = { ...(form.tablePrimaryKeys || {}) };
  for (const r of rows) {
    if (r.table && r.target) nextRoutes[r.table] = r.target;
    if (r.table && r.columns) nextCols[r.table] = r.columns;
    if (r.table && r.keys) nextKeys[r.table] = r.keys;
  }
  form.customMappings = nextRoutes;
  form.tableColumns = nextCols;
  form.tablePrimaryKeys = nextKeys;
  customMappingsText.value = Object.entries(nextRoutes)
    .map(([k, v]) => `${k}=${v}`)
    .join('\n');
  tidbMapOpen.value = false;
  ElMessage.success(`已应用 ${rows.length} 张表的 TiDB 映射配置`);
}

async function loadColumnsForMapping() {
  if (!form.sourceId || !mappingTable.value) return;
  loadingCols.value = true;
  try {
    const cols = await platformApi.listSourceColumns(form.sourceId, mappingTable.value);
    const existing = form.tableColumns?.[mappingTable.value] || {};
    const pkList: string[] = [];
    currentColumnRows.value = (Array.isArray(cols) ? cols : []).map((c: any) => {
      const name = typeof c === 'string' ? c : c.name || c.columnName;
      if (c && (c.primaryKey || c.isPrimaryKey)) pkList.push(name);
      return { source: name, target: existing[name] || name };
    });
    if (pkList.length > 0) {
      form.tablePrimaryKeys = { ...(form.tablePrimaryKeys || {}), [mappingTable.value]: pkList };
    }
    commitColumnMapping();
  } catch (e: any) {
    ElMessage.error(e.message || '读取列信息失败');
  } finally {
    loadingCols.value = false;
  }
}

function commitColumnMapping() {
  if (!mappingTable.value) return;
  const map: Record<string, string> = {};
  let hasDiff = false;
  for (const row of currentColumnRows.value) {
    if (row.source && row.target.trim()) {
      map[row.source] = row.target.trim();
      if (row.source !== row.target.trim()) hasDiff = true;
    }
  }
  const next = { ...(form.tableColumns || {}) };
  if (hasDiff) next[mappingTable.value] = map;
  else delete next[mappingTable.value];
  form.tableColumns = next;
}

function buildPayload(): SyncTaskConfig {
  syncTablesFromText();
  const customMappings: Record<string, string> = {};
  for (const line of customMappingsText.value.split('\n')) {
    const trimmed = line.trim();
    if (!trimmed || !trimmed.includes('=')) continue;
    const idx = trimmed.indexOf('=');
    const k = trimmed.slice(0, idx).trim();
    const v = trimmed.slice(idx + 1).trim();
    if (k && v) customMappings[k] = v;
  }
  return {
    ...form,
    id: editingId.value || undefined,
    name: form.name.trim(),
    customMappings,
  };
}

function nextStep() {
  if (step.value === 0 && (!form.name.trim() || !form.sourceId || !form.sinkId)) {
    ElMessage.warning('请先填写任务名称并选择源库、目标库');
    return;
  }
  if (step.value === 1) {
    syncTablesFromText();
    if (form.tables.length === 0) {
      ElMessage.warning('请至少选择或输入一张源表');
      return;
    }
  }
  step.value++;
}

async function runConflictCheck() {
  checkingConflicts.value = true;
  try {
    const res = await platformApi.checkTargetConflicts(buildPayload());
    const conflicts = Array.isArray(res?.conflicts) ? res.conflicts : [];
    conflictHasIssues.value = conflicts.length > 0;
    conflictSummary.value =
      conflicts.length > 0
        ? `检测到 ${conflicts.length} 处目标表路由冲突，请调整目标库/表名或开启允许共享目标`
        : '目标表路由冲突检测通过，无冲突。';
  } catch (e: any) {
    ElMessage.error(e.message || '冲突检测失败');
  } finally {
    checkingConflicts.value = false;
  }
}

async function runChangePreview() {
  if (!editingId.value) return;
  changePreviewing.value = true;
  try {
    const res = await platformApi.taskChangePreview(editingId.value, buildPayload());
    changePreviewText.value = JSON.stringify(res, null, 2);
  } catch (e: any) {
    ElMessage.error(e.message || '变更影响预检失败');
  } finally {
    changePreviewing.value = false;
  }
}

async function generateYamlPreview() {
  previewingYaml.value = true;
  try {
    const res = await platformApi.previewTaskYaml(buildPayload());
    yamlPreview.value = res.yaml || '';
  } catch (e: any) {
    ElMessage.error(e.message || '生成 YAML 失败');
  } finally {
    previewingYaml.value = false;
  }
}

async function submitSave() {
  const payload = buildPayload();
  if (!payload.name || !payload.sourceId || !payload.sinkId || payload.tables.length === 0) {
    ElMessage.warning('任务基础信息与源表不能为空');
    return;
  }
  saving.value = true;
  try {
    if (editingId.value) {
      await platformApi.updateTask(editingId.value, payload);
      ElMessage.success('同步任务已更新');
    } else {
      await platformApi.createTask(payload);
      ElMessage.success('同步任务已创建');
    }
    emit('update:modelValue', false);
    emit('saved');
  } catch (e: any) {
    ElMessage.error(e.message || '保存任务失败');
  } finally {
    saving.value = false;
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

.mini-pager {
  display: flex;
  justify-content: flex-end;
  margin-bottom: 10px;
}

.col-map-panel {
  border: 1px solid var(--dsp-border);
  border-radius: 8px;
  padding: 12px;
  background: var(--dsp-surface-2);
}

.col-map-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  margin-bottom: 10px;
  font-size: 13px;
  font-weight: 500;
}

.switch-row {
  display: flex;
  flex-wrap: wrap;
  gap: 10px 18px;
  padding: 10px 12px;
  border-radius: 6px;
  background: var(--dsp-surface-2);
  border: 1px solid var(--dsp-border);
}

.yaml-preview-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-top: 16px;
  margin-bottom: 8px;
  font-size: 13px;
  font-weight: 500;
}

.yaml-box {
  margin: 0;
  padding: 12px 14px;
  border-radius: 8px;
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  font-size: 12px;
  max-height: 260px;
  overflow: auto;
  color: var(--dsp-text-secondary);
}

.drawer-footer-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
}
</style>
