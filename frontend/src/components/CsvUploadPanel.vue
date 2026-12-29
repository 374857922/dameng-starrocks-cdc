<template>
  <div>
    <div class="upload-box">
      <div class="grid-4">
        <el-select v-model="form.sink" filterable placeholder="选择目标数据源" @change="loadDbs">
          <el-option v-for="d in dataSources" :key="d.id" :label="`[${d.type.toUpperCase()}] ${d.name}`" :value="d.id!" />
        </el-select>
        <el-select v-model="form.database" filterable allow-create default-first-option placeholder="目标库 / Schema">
          <el-option v-for="db in dbs" :key="db" :label="db" :value="db" />
        </el-select>
        <el-input v-model="form.table" placeholder="目标表名" />
        <el-select v-model="form.mode">
          <el-option label="追加写入 (INSERT)" value="INSERT" />
          <el-option label="主键更新 (UPSERT)" value="UPSERT" />
        </el-select>
      </div>

      <div class="dsp-toolbar" style="margin-top: 12px; margin-bottom: 0">
        <div class="dsp-toolbar-left">
          <input ref="fileRef" type="file" accept=".csv,.xlsx,.xls" style="display: none" @change="onFilePicked" />
          <el-button
            type="primary"
            plain
            :loading="previewing"
            :disabled="!form.sink || !form.database || !form.table || auth.isStandby"
            @click="fileRef?.click()"
          >
            选择并预览 CSV / Excel 文件
          </el-button>
          <el-select
            v-if="sheets.length > 1"
            v-model="selectedSheet"
            size="small"
            style="width: 180px"
            placeholder="选择工作表 Sheet"
            @change="repreviewSheet"
          >
            <el-option v-for="s in sheets" :key="s" :label="s" :value="s" />
          </el-select>
          <span v-if="pickedFile" class="muted-meta">{{ pickedFile.name }}</span>
        </div>

        <div class="dsp-toolbar-right">
          <el-button
            v-if="previewToken"
            type="primary"
            :loading="starting"
            :disabled="auth.isStandby"
            @click="startImport"
          >
            开始导入目标表
          </el-button>
        </div>
      </div>

      <div v-if="headers.length > 0" style="margin-top: 14px">
        <div class="sub-head">文件列 → 目标表列映射（留空表示跳过该列）</div>
        <div class="mapping-grid">
          <div v-for="(h, idx) in headers" :key="idx" class="map-cell">
            <span class="mono map-src">{{ h }}</span>
            <el-select v-model="mapping[idx]" clearable filterable size="small" placeholder="跳过" style="width: 100%">
              <el-option v-for="c in targetCols" :key="c.name" :label="`${c.name} (${c.type})`" :value="c.name" />
            </el-select>
          </div>
        </div>
      </div>
    </div>

    <div class="dsp-toolbar" style="margin-top: 18px">
      <h3 class="history-title">手动导入历史记录</h3>
      <el-button size="small" :loading="historyLoading" @click="loadHistory">刷新历史</el-button>
    </div>

    <el-table :data="pagedHistory" stripe style="width: 100%" empty-text="暂无 CSV / Excel 导入记录">
      <el-table-column label="时间" width="170">
        <template #default="{ row }"><span class="mono tabular-nums">{{ formatTime(row.createdAt) }}</span></template>
      </el-table-column>
      <el-table-column label="目标库表" min-width="180">
        <template #default="{ row }">
          <span class="mono">{{ row.target?.database }}.{{ row.target?.table }}</span>
        </template>
      </el-table-column>
      <el-table-column prop="writeMode" label="模式" width="95" />
      <el-table-column label="进度" width="130" align="right">
        <template #default="{ row }">
          <span class="tabular-nums">{{ row.committedRows ?? 0 }} / {{ row.totalRows ?? 0 }}</span>
        </template>
      </el-table-column>
      <el-table-column label="状态" width="110">
        <template #default="{ row }">
          <el-tag size="small" :type="row.status === 'SUCCEEDED' || row.status === 'COMPLETED' ? 'success' : row.status === 'FAILED' ? 'danger' : 'warning'" effect="plain">
            {{ row.status }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="message" label="说明" min-width="200" show-overflow-tooltip />
      <el-table-column label="操作" width="160" fixed="right">
        <template #default="{ row }">
          <el-button v-if="row.retryAvailable" link type="primary" size="small" @click="downloadRetry(row.id)">
            下载失败行
          </el-button>
          <el-popconfirm title="确认清理该批次记录？" @confirm="discardBatch(row.id)">
            <template #reference>
              <el-button link type="danger" size="small" :disabled="auth.isStandby">删除</el-button>
            </template>
          </el-popconfirm>
        </template>
      </el-table-column>
    </el-table>

    <div class="dsp-pagination-bar">
      <span class="muted-meta tabular-nums">共 {{ history.length }} 条记录</span>
      <el-pagination
        v-model:current-page="page"
        v-model:page-size="pageSize"
        :page-sizes="[10, 20, 50]"
        :total="history.length"
        layout="sizes, prev, pager, next"
        small
        background
      />
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, reactive, ref } from 'vue';
import { ElMessage } from 'element-plus';
import { DataSourceItem, platformApi } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';

const auth = useAuthStore();

defineProps<{ dataSources: DataSourceItem[] }>();

const form = reactive({ sink: '', database: '', table: '', mode: 'INSERT' });
const dbs = ref<string[]>([]);
const fileRef = ref<HTMLInputElement | null>(null);
const pickedFile = ref<File | null>(null);
const previewing = ref(false);
const starting = ref(false);
const previewToken = ref('');
const headers = ref<string[]>([]);
const targetCols = ref<Array<{ name: string; type: string }>>([]);
const mapping = ref<string[]>([]);
const sheets = ref<string[]>([]);
const selectedSheet = ref('');

const historyLoading = ref(false);
const history = ref<any[]>([]);
const page = ref(1);
const pageSize = ref(10);

const pagedHistory = computed(() => {
  const start = (page.value - 1) * pageSize.value;
  return history.value.slice(start, start + pageSize.value);
});

async function loadDbs() {
  form.database = '';
  if (!form.sink) return;
  dbs.value = await platformApi.listTargetDatabases(form.sink);
}

function fileFormat(name: string): 'csv' | 'xlsx' | 'xls' {
  const lower = name.toLowerCase();
  if (lower.endsWith('.xlsx')) return 'xlsx';
  if (lower.endsWith('.xls')) return 'xls';
  return 'csv';
}

async function onFilePicked(ev: Event) {
  const input = ev.target as HTMLInputElement;
  const file = input.files?.[0];
  if (!file) return;
  pickedFile.value = file;
  selectedSheet.value = '';
  await runPreview(file, undefined);
  input.value = '';
}

async function repreviewSheet() {
  if (!pickedFile.value) return;
  await runPreview(pickedFile.value, selectedSheet.value || undefined);
}

async function runPreview(file: File, sheet?: string) {
  previewing.value = true;
  try {
    const res = await platformApi.previewCsvImport(
      {
        sink: form.sink,
        database: form.database.trim(),
        table: form.table.trim(),
        format: fileFormat(file.name),
        sheet,
      },
      file
    );
    previewToken.value = res.token || '';
    headers.value = Array.isArray(res.headers) ? res.headers : [];
    targetCols.value = Array.isArray(res.columns) ? res.columns : [];
    sheets.value = Array.isArray(res.sheets) ? res.sheets : [];
    if (!selectedSheet.value && sheets.value.length > 0) selectedSheet.value = sheets.value[0];
    // Auto-match column names case-insensitively
    mapping.value = headers.value.map((h) => {
      const found = targetCols.value.find((c) => c.name.toLowerCase() === h.trim().toLowerCase());
      return found ? found.name : '';
    });
    ElMessage.success(`文件解析成功：识别 ${headers.value.length} 列`);
  } catch (e: any) {
    ElMessage.error(e.message || '预览文件失败');
  } finally {
    previewing.value = false;
  }
}

async function startImport() {
  if (!previewToken.value) return;
  starting.value = true;
  try {
    await platformApi.startCsvImport({
      token: previewToken.value,
      mapping: mapping.value,
      mode: form.mode,
    });
    ElMessage.success('导入任务已提交执行');
    previewToken.value = '';
    headers.value = [];
    await loadHistory();
  } catch (e: any) {
    ElMessage.error(e.message || '启动导入失败');
  } finally {
    starting.value = false;
  }
}

async function loadHistory() {
  historyLoading.value = true;
  try {
    const res = await platformApi.listCsvImportHistory();
    history.value = Array.isArray(res) ? res : [];
  } catch {
    history.value = [];
  } finally {
    historyLoading.value = false;
  }
}

async function downloadRetry(id: string) {
  try {
    await platformApi.downloadCsvRetry(id);
  } catch (e: any) {
    ElMessage.error(e.message || '下载失败行文件失败');
  }
}

async function discardBatch(id: string) {
  try {
    await platformApi.discardCsvImport(id);
    ElMessage.success('已删除记录');
    await loadHistory();
  } catch (e: any) {
    ElMessage.error(e.message || '删除失败');
  }
}

function formatTime(ts: number): string {
  if (!ts) return '-';
  const d = new Date(ts);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

onMounted(() => {
  loadHistory();
});
</script>

<style scoped>
.upload-box {
  padding: 16px;
  border-radius: 8px;
  background: var(--dsp-surface-2);
  border: 1px solid var(--dsp-border);
}

.grid-4 {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px;
}

@media (max-width: 960px) {
  .grid-4 {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

.sub-head {
  font-size: 12px;
  font-weight: 600;
  color: var(--dsp-text-secondary);
  margin-bottom: 8px;
}

.mapping-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 8px;
}

.map-cell {
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding: 8px;
  border-radius: 6px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface);
}

.map-src {
  font-size: 12px;
  color: var(--dsp-text);
}

.history-title {
  margin: 0;
  font-size: 14px;
  font-weight: 600;
  color: var(--dsp-text);
}

.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}
</style>
