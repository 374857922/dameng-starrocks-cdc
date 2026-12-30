<template>
  <el-drawer
    v-model="copilot.drawerOpen"
    title="AI 智能配置助理"
    size="540px"
    :append-to-body="true"
  >
    <div class="ai-drawer-body">
      <!-- Status Banner when AI not configured -->
      <el-alert
        v-if="aiStatus && !aiStatus.enabled"
        type="warning"
        :closable="false"
        show-icon
        style="margin-bottom: 12px"
      >
        <template #title>
          AI 助理尚未启用。
          <el-button
            v-if="auth.isAdmin"
            link
            type="primary"
            size="small"
            @click="goToAiSettings"
          >
            前往配置 OpenAI 兼容模型 →
          </el-button>
          <span v-else>请联系管理员在「账号与安全审计 → AI 助理设置」中启用。</span>
        </template>
      </el-alert>

      <!-- Context Attachment Bar -->
      <div class="ctx-bar">
        <el-select
          v-model="copilot.contextSourceId"
          size="small"
          clearable
          filterable
          placeholder="挂载参考源库（让 AI 识别真实表名）"
          style="flex: 1"
        >
          <el-option
            v-for="d in dataSources"
            :key="d.id"
            :label="`[${(d.type || '').toUpperCase()}] ${d.name}`"
            :value="d.id!"
          />
        </el-select>
        <el-select
          v-model="copilot.contextTaskId"
          size="small"
          clearable
          filterable
          placeholder="挂载任务（排障 / 对账）"
          style="flex: 1"
        >
          <el-option v-for="t in tasks" :key="t.id" :label="t.name" :value="t.id" />
        </el-select>
        <el-button size="small" text @click="clearHistory">清空</el-button>
      </div>

      <!-- Quick Scenario Prompts -->
      <div v-if="messages.length === 0" class="welcome-box">
        <div class="welcome-title">告诉我您的同步需求，我帮您生成可直接落地的配置方案</div>
        <div class="welcome-sub">
          不会写 YAML、不懂 Cron、看不懂报错都没关系。只发送脱敏元数据，绝不泄露数据库密码或业务行数据。
        </div>
        <div class="quick-prompts">
          <button
            v-for="q in QUICK_PROMPTS"
            :key="q"
            type="button"
            class="prompt-chip"
            @click="sendQuick(q)"
          >
            {{ q }}
          </button>
        </div>
      </div>

      <!-- Conversation Thread -->
      <div ref="scrollRef" class="chat-stream">
        <div
          v-for="(msg, idx) in messages"
          :key="idx"
          class="chat-msg"
          :class="msg.role === 'user' ? 'msg-user' : 'msg-ai'"
        >
          <div class="msg-bubble">
            <div class="msg-text">{{ msg.content || (msg.streaming ? '正在思考与预检配置...' : '') }}</div>
            <div v-if="msg.meta" class="msg-meta mono tabular-nums">{{ msg.meta }}</div>

            <!-- Structured Action Proposal Card -->
            <div v-if="msg.proposal" class="proposal-card">
              <div class="proposal-head">
                <el-tag size="small" effect="plain" type="primary">{{ proposalTypeLabel(msg.proposal.type) }}</el-tag>
                <strong>{{ msg.proposal.title }}</strong>
              </div>
              <p v-if="msg.proposal.summary" class="proposal-summary">{{ msg.proposal.summary }}</p>

              <!-- Live Backend Validation Results -->
              <div v-if="msg.proposal.validation" class="proposal-val">
                <el-tag
                  size="small"
                  :type="msg.proposal.validation.ok ? 'success' : 'danger'"
                  effect="plain"
                >
                  {{ msg.proposal.validation.ok ? '后端预检通过' : '预检存在阻断项' }}
                </el-tag>
                <div v-for="(err, ei) in msg.proposal.validation.errors || []" :key="`e-${ei}`" class="val-err">
                  • {{ err }}
                </div>
                <div v-for="(warn, wi) in msg.proposal.validation.warnings || []" :key="`w-${wi}`" class="val-warn">
                  • {{ warn }}
                </div>
              </div>

              <!-- Troubleshoot Fix Steps -->
              <div v-if="msg.proposal.type === 'DIAGNOSE_TROUBLESHOOT'" class="diag-box">
                <div v-if="msg.proposal.draft?.rootCause" class="diag-line">
                  <strong>根因：</strong>{{ msg.proposal.draft.rootCause }}
                </div>
                <ul v-if="Array.isArray(msg.proposal.draft?.fixSteps)" class="fix-list">
                  <li v-for="(st, si) in msg.proposal.draft.fixSteps" :key="si">{{ st }}</li>
                </ul>
                <pre v-if="msg.proposal.draft?.suggestedSql" class="sql-box mono">{{ msg.proposal.draft.suggestedSql }}</pre>
              </div>

              <!-- Draft JSON Preview -->
              <el-collapse v-else style="margin-top: 8px">
                <el-collapse-item title="查看生成的配置草稿 JSON" name="json">
                  <pre class="sql-box mono">{{ JSON.stringify(msg.proposal.draft, null, 2) }}</pre>
                </el-collapse-item>
              </el-collapse>

              <!-- Action Buttons -->
              <div class="proposal-actions">
                <el-button
                  v-if="msg.proposal.type === 'CREATE_CDC_TASK'"
                  type="primary"
                  size="small"
                  :disabled="!auth.isAdmin || auth.isStandby"
                  @click="applyProposal(msg.proposal)"
                >
                  一键填入实时同步向导
                </el-button>
                <el-button
                  v-else-if="msg.proposal.type === 'CREATE_JDBC_BATCH'"
                  type="primary"
                  size="small"
                  :disabled="!auth.isAdmin || auth.isStandby"
                  @click="applyProposal(msg.proposal)"
                >
                  一键填入 JDBC 批同步向导
                </el-button>
                <el-button
                  v-else-if="msg.proposal.type === 'CREATE_TIDB_MIRROR'"
                  type="primary"
                  size="small"
                  :disabled="!auth.isAdmin || auth.isStandby"
                  @click="applyProposal(msg.proposal)"
                >
                  一键填入 TiDB 跨库向导
                </el-button>
                <el-button
                  v-else-if="msg.proposal.type === 'RUN_PARITY_CHECK'"
                  type="primary"
                  size="small"
                  @click="applyProposal(msg.proposal)"
                >
                  前往打开数据对账
                </el-button>
                <el-button
                  v-if="msg.proposal.draft?.suggestedSql"
                  size="small"
                  @click="copyText(msg.proposal.draft.suggestedSql)"
                >
                  复制修复 SQL
                </el-button>
              </div>
            </div>
          </div>
        </div>
      </div>

      <!-- Composer -->
      <div class="composer">
        <el-input
          v-model="inputText"
          type="textarea"
          :rows="2"
          resize="none"
          placeholder="描述您想同步的库表、频率或粘贴报错（Enter 发送，Shift+Enter 换行）"
          :disabled="sending || !aiStatus?.enabled"
          @keydown.enter.exact.prevent="handleSend"
        />
        <div class="composer-foot">
          <span class="muted-meta">
            <template v-if="aiStatus?.enabled">
              {{ aiStatus.providerName }} · <code class="mono">{{ aiStatus.model }}</code>
              {{ aiStatus.streamEnabled ? ' · SSE 流式' : '' }}
            </template>
            <template v-else>未启用</template>
          </span>
          <el-button
            type="primary"
            size="small"
            :loading="sending"
            :disabled="!inputText.trim() || !aiStatus?.enabled"
            @click="handleSend"
          >
            发送
          </el-button>
        </div>
      </div>
    </div>
  </el-drawer>
</template>

<script setup lang="ts">
import { nextTick, ref, watch } from 'vue';
import { useRoute, useRouter } from 'vue-router';
import { ElMessage } from 'element-plus';
import { DataSourceItem, platformApi, SyncTaskSummary } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';
import { useAiCopilotStore } from '@/stores/aiCopilot';

interface ChatItem {
  role: 'user' | 'assistant';
  content: string;
  streaming?: boolean;
  meta?: string;
  proposal?: any;
}

const route = useRoute();
const router = useRouter();
const auth = useAuthStore();
const copilot = useAiCopilotStore();

const QUICK_PROMPTS = [
  '帮我把当前源库的核心业务表配置为实时 CDC 同步任务，目标表全小写',
  '源库没开 binlog，帮我设计一个每天凌晨 2 点运行的 JDBC 无日志定时批同步',
  '帮我配置一个 TiDB 同集群跨库增量镜像任务，并说明需要加什么列',
  '请帮我分析关联任务最近的同步报错并给出修复步骤',
];

const aiStatus = ref<Record<string, any> | null>(null);
const dataSources = ref<DataSourceItem[]>([]);
const tasks = ref<SyncTaskSummary[]>([]);
const messages = ref<ChatItem[]>([]);
const inputText = ref('');
const sending = ref(false);
const scrollRef = ref<HTMLDivElement | null>(null);

async function refreshContext() {
  try {
    const [st, dss, ts] = await Promise.all([
      platformApi.getAiConfig().catch(() => ({ enabled: false })),
      platformApi.listDataSources().catch(() => [] as DataSourceItem[]),
      platformApi.listTasks().catch(() => [] as SyncTaskSummary[]),
    ]);
    aiStatus.value = st;
    dataSources.value = dss;
    tasks.value = ts;
  } catch {
    // ignore
  }
}

watch(
  () => copilot.drawerOpen,
  async (open) => {
    if (!open) return;
    await refreshContext();
    const prompt = copilot.consumePrompt();
    if (prompt) {
      inputText.value = prompt;
      if (aiStatus.value?.enabled) {
        await handleSend();
      }
    }
  }
);

function scrollToBottom() {
  nextTick(() => {
    if (scrollRef.value) scrollRef.value.scrollTop = scrollRef.value.scrollHeight;
  });
}

function clearHistory() {
  messages.value = [];
}

function goToAiSettings() {
  copilot.drawerOpen = false;
  router.push({ path: '/security', query: { tab: 'ai' } });
}

function sendQuick(text: string) {
  inputText.value = text;
  if (aiStatus.value?.enabled) handleSend();
}

function proposalTypeLabel(type: string): string {
  const map: Record<string, string> = {
    CREATE_CDC_TASK: '实时 CDC 同步方案',
    CREATE_JDBC_BATCH: 'JDBC 无日志批同步',
    CREATE_TIDB_MIRROR: 'TiDB 跨库镜像方案',
    RUN_PARITY_CHECK: '数据对账方案',
    DIAGNOSE_TROUBLESHOOT: '故障诊断建议',
  };
  return map[type] || type;
}

async function handleSend() {
  const text = inputText.value.trim();
  if (!text || sending.value) return;
  inputText.value = '';
  messages.value.push({ role: 'user', content: text });
  const assistantMsg: ChatItem = { role: 'assistant', content: '', streaming: true };
  messages.value.push(assistantMsg);
  scrollToBottom();

  const payload = {
    messages: messages.value
      .slice(0, -1)
      .map((m) => ({ role: m.role, content: m.content })),
    contextSourceId: copilot.contextSourceId || undefined,
    contextTaskId: copilot.contextTaskId || undefined,
    currentRoute: route.path,
  };

  sending.value = true;
  try {
    if (aiStatus.value?.streamEnabled) {
      await platformApi.aiChatStream(payload, {
        onDelta: (delta) => {
          assistantMsg.content += delta;
          scrollToBottom();
        },
        onDone: (res) => {
          assistantMsg.streaming = false;
          assistantMsg.content = res.reply || assistantMsg.content;
          assistantMsg.proposal = res.proposal || null;
          assistantMsg.meta = `${res.model || ''} · ${res.latencyMs ?? 0} ms`;
          scrollToBottom();
        },
        onError: (errMsg) => {
          assistantMsg.streaming = false;
          assistantMsg.content = `请求失败：${errMsg}`;
          ElMessage.error(errMsg);
        },
      });
    } else {
      const res = await platformApi.aiChat(payload);
      assistantMsg.streaming = false;
      assistantMsg.content = res.reply || '（模型未返回内容）';
      assistantMsg.proposal = res.proposal || null;
      assistantMsg.meta = `${res.model || ''} · ${res.latencyMs ?? 0} ms`;
      scrollToBottom();
    }
  } catch (e: any) {
    assistantMsg.streaming = false;
    assistantMsg.content = `调用失败：${e.message || '未知错误'}`;
    ElMessage.error(e.message || 'AI 助理调用失败');
  } finally {
    sending.value = false;
  }
}

function applyProposal(proposal: any) {
  const type = proposal.type;
  const draft = proposal.draft || {};
  copilot.setPendingDraft({ type, draft });
  copilot.drawerOpen = false;
  if (type === 'CREATE_CDC_TASK' || type === 'RUN_PARITY_CHECK') {
    router.push('/tasks');
  } else if (type === 'CREATE_JDBC_BATCH') {
    router.push('/non-cdc');
  } else if (type === 'CREATE_TIDB_MIRROR') {
    router.push('/tidb-mirror');
  }
  ElMessage.success('已将 AI 方案填入对应配置向导，请核对后保存');
}

async function copyText(text: string) {
  try {
    await navigator.clipboard.writeText(text);
    ElMessage.success('已复制修复 SQL');
  } catch {
    ElMessage.warning('请手动复制');
  }
}
</script>

<style scoped>
.ai-drawer-body {
  display: flex;
  flex-direction: column;
  height: calc(100vh - 96px);
}

.ctx-bar {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 12px;
}

.welcome-box {
  padding: 18px;
  border-radius: var(--dsp-radius);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
  margin-bottom: 12px;
}

.welcome-title {
  font-size: 14px;
  font-weight: 600;
  color: var(--dsp-text);
}

.welcome-sub {
  margin-top: 4px;
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.quick-prompts {
  display: flex;
  flex-direction: column;
  gap: 6px;
  margin-top: 12px;
}

.prompt-chip {
  text-align: left;
  padding: 10px 12px;
  font-size: 12.5px;
  font-weight: 500;
  border-radius: 10px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface);
  color: var(--dsp-text-secondary);
  cursor: pointer;
  transition: border-color 0.15s var(--dsp-ease-fast), color 0.15s var(--dsp-ease-fast), background-color 0.15s var(--dsp-ease-fast);
}

.prompt-chip:hover {
  border-color: var(--dsp-accent);
  background: var(--dsp-accent-soft);
  color: var(--dsp-text);
}

.chat-stream {
  flex: 1;
  overflow-y: auto;
  display: flex;
  flex-direction: column;
  gap: 12px;
  padding-right: 4px;
}

.chat-msg {
  display: flex;
}

.msg-user {
  justify-content: flex-end;
}

.msg-ai {
  justify-content: flex-start;
}

.msg-bubble {
  max-width: 92%;
  padding: 11px 14px;
  border-radius: 14px;
  font-size: 13px;
  line-height: 1.62;
}

.msg-user .msg-bubble {
  background: var(--dsp-accent-fill);
  border: 1px solid transparent;
  color: #ffffff;
  border-bottom-right-radius: 5px;
}

.msg-user .msg-meta {
  color: rgba(255, 255, 255, 0.78);
}

.msg-ai .msg-bubble {
  background: var(--dsp-surface-2);
  border: 1px solid var(--dsp-border);
  color: var(--dsp-text);
  width: 100%;
  border-bottom-left-radius: 5px;
}

.msg-text {
  white-space: pre-wrap;
  word-break: break-word;
}

.msg-meta {
  margin-top: 6px;
  font-size: 11px;
  color: var(--dsp-text-muted);
}

.proposal-card {
  margin-top: 10px;
  padding: 14px;
  border-radius: 12px;
  border: 1px solid var(--dsp-border-hover);
  background: var(--dsp-surface);
  box-shadow: var(--dsp-shadow-sm);
}

.proposal-head {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13px;
}

.proposal-summary {
  margin: 6px 0 0;
  font-size: 12.5px;
  color: var(--dsp-text-secondary);
}

.proposal-val {
  margin-top: 8px;
  font-size: 12px;
}

.val-err {
  color: var(--el-color-danger);
  margin-top: 3px;
}

.val-warn {
  color: var(--el-color-warning);
  margin-top: 3px;
}

.diag-box {
  margin-top: 8px;
  font-size: 12.5px;
}

.fix-list {
  margin: 6px 0;
  padding-left: 18px;
}

.sql-box {
  margin: 6px 0 0;
  padding: 8px 10px;
  border-radius: 5px;
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  max-height: 200px;
  overflow: auto;
  font-size: 11.5px;
}

.proposal-actions {
  margin-top: 10px;
  display: flex;
  gap: 8px;
  flex-wrap: wrap;
}

.composer {
  margin-top: 12px;
  padding-top: 10px;
  border-top: 1px solid var(--dsp-border);
}

.composer-foot {
  margin-top: 8px;
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
}
</style>
