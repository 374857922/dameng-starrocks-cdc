<template>
  <el-drawer
    :model-value="modelValue"
    title="跨环境配置迁移向导（开发 → 测试 → 生产）"
    size="920px"
    destroy-on-close
    @update:model-value="emit('update:modelValue', $event)"
  >
    <el-steps :active="step" finish-status="success" simple style="margin-bottom: 18px">
      <el-step title="1. 选择备份文件" />
      <el-step title="2. 环境地址与库名映射" />
      <el-step title="3. Dry-Run 预检与导入" />
    </el-steps>

    <!-- Step 0: Upload JSON Backup -->
    <div v-show="step === 0" class="step-panel">
      <div class="upload-card">
        <h3>上传源环境导出的配置备份 JSON</h3>
        <p class="muted-meta">
          支持任意版本 DataSyncPilot 导出的配置备份（包含数据源与同步任务），系统会在下一步提供批量主机/库名替换、目标密码补填与任务筛选。
        </p>
        <input ref="fileRef" type="file" accept=".json" style="display: none" @change="onFilePicked" />
        <el-button type="primary" @click="fileRef?.click()">选择配置备份 JSON</el-button>
        <span v-if="fileName" class="picked-name mono">{{ fileName }}</span>
      </div>

      <div v-if="rawBackup" class="summary-strip">
        <div class="sum-pill">
          <span>备份版本</span>
          <strong class="tabular-nums">v{{ rawBackup.version || 1 }}</strong>
        </div>
        <div class="sum-pill">
          <span>包含数据源</span>
          <strong class="tabular-nums">{{ dsRows.length }} 个</strong>
        </div>
        <div class="sum-pill">
          <span>包含同步任务</span>
          <strong class="tabular-nums">{{ taskRows.length }} 个</strong>
        </div>
      </div>
    </div>

    <!-- Step 1: Remap DataSources & Tasks -->
    <div v-show="step === 1" class="step-panel">
      <!-- Quick Global Find & Replace -->
      <div class="replace-bar">
        <span class="replace-title">一键批量替换：</span>
        <el-input v-model="replaceFrom" size="small" placeholder="原环境特征（如 10.100.1. 或 _dev）" style="width: 220px" />
        <span class="muted-meta">→</span>
        <el-input v-model="replaceTo" size="small" placeholder="目标环境值（如 10.200.8. 或 _prod）" style="width: 220px" />
        <el-button size="small" type="primary" plain :disabled="!replaceFrom" @click="applyBulkReplace">
          应用到全部地址/库名
        </el-button>
        <el-input v-model="nameSuffix" size="small" placeholder="批量追加名称后缀（如 -prod）" style="width: 190px" />
        <el-button size="small" plain :disabled="!nameSuffix.trim()" @click="applyNameSuffix">追加后缀</el-button>
      </div>

      <h4 class="section-title">数据源映射（已选 {{ selectedDsCount }} / {{ dsRows.length }}）</h4>
      <el-table :data="dsRows" size="small" border max-height="260" style="width: 100%">
        <el-table-column width="44" align="center">
          <template #default="{ row }">
            <el-checkbox v-model="row._include" @change="invalidatePreview" />
          </template>
        </el-table-column>
        <el-table-column label="类型" width="95">
          <template #default="{ row }">
            <el-tag size="small" effect="plain">{{ (row.type || '').toUpperCase() }}</el-tag>
          </template>
        </el-table-column>
        <el-table-column label="目标环境名称" min-width="145">
          <template #default="{ row }">
            <el-input v-model="row.name" size="small" @input="invalidatePreview" />
          </template>
        </el-table-column>
        <el-table-column label="主机 (Host)" min-width="135">
          <template #default="{ row }">
            <el-input v-model="row.host" size="small" @input="invalidatePreview" />
          </template>
        </el-table-column>
        <el-table-column label="端口" width="84">
          <template #default="{ row }">
            <el-input-number v-model="row.port" size="small" :controls="false" style="width: 100%" @change="invalidatePreview" />
          </template>
        </el-table-column>
        <el-table-column label="库 / 实例" min-width="115">
          <template #default="{ row }">
            <el-input v-model="row.databaseName" size="small" @input="invalidatePreview" />
          </template>
        </el-table-column>
        <el-table-column label="Load / PD 地址" min-width="145">
          <template #default="{ row }">
            <el-input v-model="row.loadUrl" size="small" placeholder="可选" @input="invalidatePreview" />
          </template>
        </el-table-column>
        <el-table-column label="目标环境密码（可选）" min-width="135">
          <template #default="{ row }">
            <el-input
              v-model="row.password"
              size="small"
              type="password"
              show-password
              autocomplete="new-password"
              placeholder="留空导入后补填"
              @input="invalidatePreview"
            />
          </template>
        </el-table-column>
      </el-table>

      <h4 class="section-title" style="margin-top: 16px">同步任务映射（已选 {{ selectedTaskCount }} / {{ taskRows.length }}）</h4>
      <el-table :data="taskRows" size="small" border max-height="230" style="width: 100%">
        <el-table-column width="44" align="center">
          <template #default="{ row }">
            <el-checkbox v-model="row._include" @change="invalidatePreview" />
          </template>
        </el-table-column>
        <el-table-column label="任务名称" min-width="175">
          <template #default="{ row }">
            <el-input v-model="row.name" size="small" @input="invalidatePreview" />
          </template>
        </el-table-column>
        <el-table-column label="目标库 / Schema" min-width="130">
          <template #default="{ row }">
            <el-input v-model="row.targetDatabase" size="small" @input="invalidatePreview" />
          </template>
        </el-table-column>
        <el-table-column label="表前缀" width="115">
          <template #default="{ row }">
            <el-input v-model="row.tablePrefix" size="small" placeholder="可选" @input="invalidatePreview" />
          </template>
        </el-table-column>
        <el-table-column label="Worker 节点" width="125">
          <template #default="{ row }">
            <el-input v-model="row.workerNode" size="small" placeholder="留空本地运行" @input="invalidatePreview" />
          </template>
        </el-table-column>
        <el-table-column label="表数量" width="75" align="right">
          <template #default="{ row }">
            <span class="tabular-nums">{{ row.tables?.length || 0 }}</span>
          </template>
        </el-table-column>
      </el-table>
    </div>

    <!-- Step 2: Dry-Run Preview & Confirm Import -->
    <div v-show="step === 2" class="step-panel">
      <div class="dsp-toolbar">
        <div class="dsp-toolbar-left">
          <span class="muted-meta">先执行后端 Dry-Run 校验重名、缺密码与插件依赖，无误后再正式导入。</span>
        </div>
        <div class="dsp-toolbar-right">
          <el-button size="small" @click="downloadTransformedJson">导出改写后 JSON</el-button>
          <el-button type="primary" plain size="small" :loading="previewing" @click="runDryRunPreview">
            执行 Dry-Run 预检
          </el-button>
        </div>
      </div>

      <template v-if="previewResult">
        <h4 class="section-title">数据源预检（{{ previewResult.dataSources?.length || 0 }}）</h4>
        <el-table :data="previewResult.dataSources || []" size="small" border style="width: 100%">
          <el-table-column prop="name" label="数据源名称" min-width="170" />
          <el-table-column prop="type" label="类型" width="100" />
          <el-table-column label="风险提示" min-width="260">
            <template #default="{ row }">
              <div style="display: flex; gap: 6px; flex-wrap: wrap">
                <el-tag v-if="row.duplicateName" size="small" type="warning" effect="plain">名称已存在（将新建副本）</el-tag>
                <el-tag v-if="row.needsPassword" size="small" type="warning" effect="plain">导入后需补填密码</el-tag>
                <el-tag v-if="row.needsVendorPlugin" size="small" type="danger" effect="plain">缺少厂商插件</el-tag>
                <el-tag
                  v-if="!row.duplicateName && !row.needsPassword && !row.needsVendorPlugin"
                  size="small"
                  type="success"
                  effect="plain"
                >
                  就绪
                </el-tag>
              </div>
            </template>
          </el-table-column>
        </el-table>

        <h4 class="section-title" style="margin-top: 14px">同步任务预检（{{ previewResult.tasks?.length || 0 }}）</h4>
        <el-table :data="previewResult.tasks || []" size="small" border style="width: 100%">
          <el-table-column prop="name" label="任务名称" min-width="190" />
          <el-table-column prop="type" label="类型" width="120" />
          <el-table-column label="状态" min-width="200">
            <template #default="{ row }">
              <el-tag v-if="row.duplicateName" size="small" type="warning" effect="plain">同名任务已存在</el-tag>
              <el-tag v-else size="small" type="success" effect="plain">可安全导入</el-tag>
            </template>
          </el-table-column>
        </el-table>
      </template>
      <el-empty v-else description="点击右上角「执行 Dry-Run 预检」校验跨环境配置" :image-size="72" />
    </div>

    <template #footer>
      <div class="drawer-footer-bar">
        <div>
          <el-button v-if="step > 0" @click="step--">上一步</el-button>
        </div>
        <div style="display: flex; gap: 8px">
          <el-button @click="emit('update:modelValue', false)">取消</el-button>
          <el-button v-if="step < 2" type="primary" :disabled="step === 0 && !rawBackup" @click="goNext">
            下一步
          </el-button>
          <el-button
            v-else
            type="primary"
            :loading="importing"
            :disabled="!previewResult || auth.isStandby"
            @click="confirmMigrationImport"
          >
            确认执行跨环境导入
          </el-button>
        </div>
      </div>
    </template>
  </el-drawer>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue';
import { ElMessage } from 'element-plus';
import { platformApi } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';

const props = defineProps<{ modelValue: boolean }>();
const emit = defineEmits<{
  (e: 'update:modelValue', v: boolean): void;
  (e: 'imported'): void;
}>();

const auth = useAuthStore();

const step = ref(0);
const fileRef = ref<HTMLInputElement | null>(null);
const fileName = ref('');
const rawBackup = ref<any>(null);
const dsRows = ref<any[]>([]);
const taskRows = ref<any[]>([]);

const replaceFrom = ref('');
const replaceTo = ref('');
const nameSuffix = ref('');

const previewing = ref(false);
const importing = ref(false);
const previewResult = ref<any>(null);

const selectedDsCount = computed(() => dsRows.value.filter((d) => d._include).length);
const selectedTaskCount = computed(() => taskRows.value.filter((t) => t._include).length);

watch(
  () => props.modelValue,
  (open) => {
    if (!open) return;
    step.value = 0;
    fileName.value = '';
    rawBackup.value = null;
    dsRows.value = [];
    taskRows.value = [];
    replaceFrom.value = '';
    replaceTo.value = '';
    nameSuffix.value = '';
    previewResult.value = null;
  }
);

function invalidatePreview() {
  previewResult.value = null;
}

async function onFilePicked(ev: Event) {
  const input = ev.target as HTMLInputElement;
  const file = input.files?.[0];
  if (!file) return;
  try {
    const parsed = JSON.parse(await file.text());
    if (!parsed || (!Array.isArray(parsed.dataSources) && !Array.isArray(parsed.tasks))) {
      throw new Error('JSON 格式不符合平台配置备份规范');
    }
    fileName.value = file.name;
    rawBackup.value = parsed;
    dsRows.value = (parsed.dataSources || []).map((d: any) => ({
      ...JSON.parse(JSON.stringify(d)),
      password: d.password || '',
      _include: true,
    }));
    taskRows.value = (parsed.tasks || []).map((t: any) => ({
      ...JSON.parse(JSON.stringify(t)),
      _include: true,
    }));
    previewResult.value = null;
    ElMessage.success(`已解析 ${dsRows.value.length} 个数据源、${taskRows.value.length} 个任务`);
  } catch (e: any) {
    ElMessage.error(e.message || '解析备份 JSON 失败');
  } finally {
    input.value = '';
  }
}

function replaceStr(val: any, from: string, to: string): any {
  if (typeof val !== 'string' || !from) return val;
  return val.split(from).join(to);
}

function applyBulkReplace() {
  const from = replaceFrom.value;
  const to = replaceTo.value;
  if (!from) return;
  for (const d of dsRows.value) {
    d.name = replaceStr(d.name, from, to);
    d.host = replaceStr(d.host, from, to);
    d.databaseName = replaceStr(d.databaseName, from, to);
    d.loadUrl = replaceStr(d.loadUrl, from, to);
  }
  for (const t of taskRows.value) {
    t.name = replaceStr(t.name, from, to);
    t.targetDatabase = replaceStr(t.targetDatabase, from, to);
    t.tablePrefix = replaceStr(t.tablePrefix, from, to);
  }
  invalidatePreview();
  ElMessage.success(`已批量将「${from}」替换为「${to}」`);
}

function applyNameSuffix() {
  const suf = nameSuffix.value.trim();
  if (!suf) return;
  for (const d of dsRows.value) {
    if (d.name && !d.name.endsWith(suf)) d.name += suf;
  }
  for (const t of taskRows.value) {
    if (t.name && !t.name.endsWith(suf)) t.name += suf;
  }
  invalidatePreview();
  ElMessage.success(`已批量追加名称后缀「${suf}」`);
}

function buildTransformedBackup() {
  const includedDsIds = new Set<string>();
  const dataSources = dsRows.value
    .filter((d) => d._include)
    .map((d) => {
      const copy = { ...d };
      delete copy._include;
      if (copy.id) includedDsIds.add(copy.id);
      if (!copy.password) copy.password = null;
      return copy;
    });
  const tasks = taskRows.value
    .filter((t) => t._include)
    .map((t) => {
      const copy = { ...t };
      delete copy._include;
      return copy;
    });
  return {
    version: rawBackup.value?.version || 1,
    dataSources,
    tasks,
  };
}

function goNext() {
  if (step.value === 1) {
    step.value = 2;
    runDryRunPreview();
    return;
  }
  step.value++;
}

async function runDryRunPreview() {
  previewing.value = true;
  try {
    previewResult.value = await platformApi.previewConfigBackup(buildTransformedBackup());
    ElMessage.success('Dry-Run 迁移预检完成');
  } catch (e: any) {
    previewResult.value = null;
    ElMessage.error(e.message || '预检失败');
  } finally {
    previewing.value = false;
  }
}

function downloadTransformedJson() {
  const payload = JSON.stringify(buildTransformedBackup(), null, 2);
  const blob = new Blob([payload], { type: 'application/json;charset=utf-8' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = `datasyncpilot-migrated-${Date.now()}.json`;
  a.click();
  URL.revokeObjectURL(url);
}

async function confirmMigrationImport() {
  importing.value = true;
  try {
    const res: any = await platformApi.importConfigBackup(buildTransformedBackup());
    ElMessage.success(
      `跨环境迁移导入成功：数据源 ${res?.dataSources ?? selectedDsCount.value} 个、任务 ${res?.tasks ?? selectedTaskCount.value} 个`
    );
    emit('update:modelValue', false);
    emit('imported');
  } catch (e: any) {
    ElMessage.error(e.message || '导入失败');
  } finally {
    importing.value = false;
  }
}
</script>

<style scoped>
.step-panel {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.upload-card {
  padding: 20px;
  border-radius: var(--dsp-radius-sm);
  border: 1px dashed var(--dsp-border-hover);
  background: var(--dsp-surface-2);
}

.upload-card h3 {
  margin: 0 0 6px;
  font-size: 15px;
}

.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.picked-name {
  margin-left: 12px;
  font-size: 12.5px;
  color: var(--el-color-primary);
}

.summary-strip {
  display: grid;
  grid-template-columns: repeat(3, 1fr);
  gap: 12px;
}

.sum-pill {
  padding: 12px 14px;
  border-radius: var(--dsp-radius-sm);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
  display: flex;
  flex-direction: column;
  gap: 4px;
}

.sum-pill span {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.sum-pill strong {
  font-size: 18px;
}

.replace-bar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  padding: 10px 12px;
  border-radius: var(--dsp-radius-sm);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}

.replace-title {
  font-size: 12.5px;
  font-weight: 600;
}

.section-title {
  margin: 4px 0 0;
  font-size: 13.5px;
  font-weight: 600;
}

.drawer-footer-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
}
</style>
