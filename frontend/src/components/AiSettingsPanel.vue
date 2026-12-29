<template>
  <div class="ai-settings-wrap">
    <!-- Top Section: Provider & Model -->
    <div class="ai-card-box">
      <div class="box-head">
        <div>
          <h3>OpenAI 兼容协议模型接入</h3>
          <p class="muted-meta">
            支持纯内网私有化模型（Ollama / vLLM / SGLang / One-API）或云端兼容接口；所有请求经服务端代理，不向模型泄露任何数据库密码或业务行数据。
          </p>
        </div>
        <div class="dsp-toolbar-right">
          <el-switch v-model="form.enabled" active-text="启用 AI 智能助理" :disabled="!auth.isAdmin || auth.isStandby" />
        </div>
      </div>

      <div class="preset-bar">
        <span class="muted-meta">快速预设：</span>
        <el-button size="small" plain @click="applyPreset('ollama')">本地 Ollama</el-button>
        <el-button size="small" plain @click="applyPreset('vllm')">内网 vLLM / One-API</el-button>
        <el-button size="small" plain @click="applyPreset('deepseek')">DeepSeek</el-button>
        <el-button size="small" plain @click="applyPreset('qwen')">通义千问 DashScope</el-button>
      </div>

      <el-form :model="form" label-position="top" style="margin-top: 12px">
        <div class="grid-2">
          <el-form-item label="提供方名称">
            <el-input v-model="form.providerName" placeholder="例如：内网 Ollama Qwen2.5" />
          </el-form-item>
          <el-form-item label="API Base URL（OpenAI 协议根地址）" required>
            <el-input v-model="form.baseUrl" placeholder="http://127.0.0.1:11434/v1" />
          </el-form-item>
        </div>

        <div class="grid-2">
          <el-form-item label="API Key（本地 Ollama 可留空，已保存自动脱敏为 ******）">
            <el-input
              v-model="form.apiKey"
              type="password"
              show-password
              autocomplete="new-password"
              placeholder="sk-... 或留空"
            />
          </el-form-item>
          <el-form-item label="模型名称 (Model)" required>
            <div style="display: flex; gap: 8px; width: 100%">
              <el-select
                v-model="form.model"
                filterable
                allow-create
                default-first-option
                placeholder="如 qwen2.5:14b / deepseek-chat"
                style="flex: 1"
              >
                <el-option v-for="m in fetchedModels" :key="m" :label="m" :value="m" />
              </el-select>
              <el-button :loading="loadingModels" @click="fetchModels">拉取模型</el-button>
            </div>
          </el-form-item>
        </div>

        <el-divider content-position="left">推理与上下文治理参数</el-divider>

        <div class="grid-4">
          <el-form-item label="Temperature (0–1.5，建议 0.1~0.2)">
            <el-input-number v-model="form.temperature" :min="0" :max="1.5" :step="0.05" :precision="2" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="Max Tokens">
            <el-input-number v-model="form.maxTokens" :min="128" :max="16384" :step="256" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="超时时间 (秒)">
            <el-input-number v-model="form.timeoutSeconds" :min="5" :max="180" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="多轮记忆轮数 (1–20)">
            <el-input-number v-model="form.maxHistoryTurns" :min="1" :max="20" style="width: 100%" controls-position="right" />
          </el-form-item>
        </div>

        <div class="grid-2">
          <el-form-item label="上下文最大注入源表数（防大库撑爆 Token）">
            <el-input-number v-model="form.maxContextTables" :min="5" :max="200" style="width: 100%" controls-position="right" />
          </el-form-item>
          <el-form-item label="交互与安全开关">
            <div class="switch-row">
              <el-checkbox v-model="form.streamEnabled">启用 SSE 流式打字机输出（老旧代理缓冲时可关闭）</el-checkbox>
              <el-checkbox v-model="form.includeRecentLogs">排障时允许附带脱敏后的最近任务错误日志</el-checkbox>
            </div>
          </el-form-item>
        </div>

        <el-form-item label="企业自定义同步规范提示词（可选，追加到 System Prompt）">
          <el-input
            v-model="form.customSystemPrompt"
            type="textarea"
            :rows="3"
            placeholder="例如：所有同步到 StarRocks 的目标表统一放在 ods 库，表名全小写并加 ods_ 前缀；批同步优先使用每晚 2 点 Cron。"
          />
        </el-form-item>

        <div class="dsp-toolbar" style="margin-bottom: 0">
          <div class="dsp-toolbar-left">
            <el-button :loading="testing" @click="runTest">测试模型连通性</el-button>
            <span v-if="testStatus" class="muted-meta">{{ testStatus }}</span>
          </div>
          <div class="dsp-toolbar-right">
            <el-button
              v-if="auth.isAdmin"
              type="primary"
              :loading="saving"
              :disabled="auth.isStandby"
              @click="save"
            >
              保存 AI 配置
            </el-button>
          </div>
        </div>
      </el-form>
    </div>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue';
import { ElMessage } from 'element-plus';
import { platformApi } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';

const auth = useAuthStore();

const saving = ref(false);
const testing = ref(false);
const loadingModels = ref(false);
const testStatus = ref('');
const fetchedModels = ref<string[]>([]);

const form = reactive({
  enabled: false,
  providerName: '本地 Ollama / 自定义 OpenAI 兼容模型',
  baseUrl: 'http://127.0.0.1:11434/v1',
  apiKey: '',
  model: 'qwen2.5:14b',
  temperature: 0.15,
  maxTokens: 2048,
  timeoutSeconds: 45,
  maxHistoryTurns: 6,
  maxContextTables: 60,
  includeRecentLogs: true,
  streamEnabled: false,
  customSystemPrompt: '',
});

function applyPreset(kind: 'ollama' | 'vllm' | 'deepseek' | 'qwen') {
  if (kind === 'ollama') {
    form.providerName = '本地 Ollama';
    form.baseUrl = 'http://host.docker.internal:11434/v1';
    form.model = 'qwen2.5:14b';
    form.apiKey = '';
  } else if (kind === 'vllm') {
    form.providerName = '内网 vLLM / One-API';
    form.baseUrl = 'http://10.0.0.10:8000/v1';
    form.model = 'Qwen2.5-32B-Instruct';
  } else if (kind === 'deepseek') {
    form.providerName = 'DeepSeek';
    form.baseUrl = 'https://api.deepseek.com/v1';
    form.model = 'deepseek-chat';
  } else if (kind === 'qwen') {
    form.providerName = '通义千问 DashScope';
    form.baseUrl = 'https://dashscope.aliyuncs.com/compatible-mode/v1';
    form.model = 'qwen-plus';
  }
}

async function fetchModels() {
  loadingModels.value = true;
  try {
    const res = await platformApi.listAiModels({ ...form });
    fetchedModels.value = Array.isArray(res?.models) ? res.models : [];
    ElMessage.success(`拉取成功：共 ${fetchedModels.value.length} 个可用模型`);
  } catch (e: any) {
    ElMessage.error(e.message || '拉取模型列表失败（可手工直接输入模型名）');
  } finally {
    loadingModels.value = false;
  }
}

async function runTest() {
  testing.value = true;
  testStatus.value = '';
  try {
    const res = await platformApi.testAiConfig({ ...form });
    testStatus.value = `连通成功 · ${res.model} · ${res.latencyMs} ms`;
    ElMessage.success(`模型连通成功（耗时 ${res.latencyMs} ms）`);
  } catch (e: any) {
    testStatus.value = `连通失败：${e.message}`;
    ElMessage.error(e.message || '模型连通性测试失败');
  } finally {
    testing.value = false;
  }
}

async function save() {
  saving.value = true;
  try {
    const saved = await platformApi.updateAiConfig({ ...form });
    Object.assign(form, saved);
    ElMessage.success('AI 智能助理配置已保存');
  } catch (e: any) {
    ElMessage.error(e.message || '保存失败');
  } finally {
    saving.value = false;
  }
}

onMounted(async () => {
  try {
    const cfg = await platformApi.getAiConfig();
    if (cfg) Object.assign(form, cfg);
  } catch {
    // ignore
  }
});
</script>

<style scoped>
.ai-card-box {
  padding: 18px;
  border-radius: var(--dsp-radius-sm);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}

.box-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
}

.box-head h3 {
  margin: 0 0 4px;
  font-size: 15px;
}

.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
  margin: 0;
}

.preset-bar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin-top: 12px;
}

.grid-2 {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 12px;
}

.grid-4 {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px;
}

@media (max-width: 900px) {
  .grid-2,
  .grid-4 {
    grid-template-columns: 1fr;
  }
}

.switch-row {
  display: flex;
  flex-direction: column;
  gap: 6px;
}
</style>
