<template>
  <div>
    <!-- Rules & Global Toggle -->
    <div class="alert-section">
      <div class="section-head">
        <div>
          <h3>全局告警策略与静默去重</h3>
          <p class="muted-meta">支持纯内网 Webhook 网关及钉钉 / 企业微信 / 飞书机器人，触发告警自动按静默窗口去重</p>
        </div>
        <div class="dsp-toolbar-right">
          <el-switch v-model="config.enabled" active-text="启用主动告警" :disabled="!auth.isAdmin || auth.isStandby" />
          <el-button
            v-if="auth.isAdmin"
            type="primary"
            size="small"
            :loading="saving"
            :disabled="auth.isStandby"
            @click="saveConfig"
          >
            保存策略
          </el-button>
        </div>
      </div>

      <div class="rules-grid">
        <div class="rule-item">
          <span class="rule-label">退避自愈告警阈值（连续重试次数）</span>
          <el-input-number
            v-model="config.notifyOnAutoHealAttempt"
            size="small"
            :min="1"
            :max="100"
            :disabled="!auth.isAdmin"
          />
        </div>
        <div class="rule-item">
          <span class="rule-label">同告警静默去重窗口（分钟）</span>
          <el-input-number
            v-model="config.silenceMinutes"
            size="small"
            :min="1"
            :max="1440"
            :disabled="!auth.isAdmin"
          />
        </div>
        <div class="rule-checks">
          <el-checkbox v-model="config.notifyOnParityDiff" :disabled="!auth.isAdmin">数据对账发现差异时告警</el-checkbox>
          <el-checkbox v-model="config.notifyOnDlqIncident" :disabled="!auth.isAdmin">死信（DLQ）未处理告警</el-checkbox>
          <el-checkbox v-model="config.notifyOnTiDbMirrorDrift" :disabled="!auth.isAdmin">TiDB 跨库镜像异常/差异告警</el-checkbox>
        </div>
      </div>
    </div>

    <!-- Channels Table -->
    <div class="alert-section" style="margin-top: 16px">
      <div class="section-head">
        <h3>告警通知通道（{{ config.channels.length }}）</h3>
        <el-button
          v-if="auth.isAdmin"
          type="primary"
          plain
          size="small"
          :disabled="auth.isStandby"
          @click="openChannelDialog()"
        >
          新增通道
        </el-button>
      </div>

      <el-table :data="config.channels" stripe size="small" style="width: 100%" empty-text="暂未配置告警通道，点击右上角「新增通道」添加">
        <el-table-column prop="name" label="通道名称" min-width="150" />
        <el-table-column label="类型" width="120">
          <template #default="{ row }">
            <el-tag size="small" effect="plain">{{ channelTypeLabel(row.type) }}</el-tag>
          </template>
        </el-table-column>
        <el-table-column prop="url" label="Webhook 地址" min-width="240" show-overflow-tooltip>
          <template #default="{ row }"><span class="mono">{{ row.url }}</span></template>
        </el-table-column>
        <el-table-column label="启用" width="80" align="center">
          <template #default="{ row }">
            <el-switch v-model="row.enabled" size="small" :disabled="!auth.isAdmin || auth.isStandby" @change="saveConfig" />
          </template>
        </el-table-column>
        <el-table-column label="操作" width="210" align="right">
          <template #default="{ row, $index }">
            <div class="dsp-action-row">
              <el-button
                v-if="auth.isAdmin"
                link
                size="small"
                class="dsp-action-btn-start"
                :loading="testingId === row.id"
                @click="testChannel(row)"
              >
                发送测试
              </el-button>
              <el-button
                v-if="auth.isAdmin"
                link
                size="small"
                class="dsp-action-btn-secondary"
                @click="openChannelDialog(row, $index)"
              >
                编辑
              </el-button>
              <el-button
                v-if="auth.isAdmin"
                link
                type="danger"
                size="small"
                @click="removeChannel($index)"
              >
                删除
              </el-button>
            </div>
          </template>
        </el-table-column>
      </el-table>
    </div>

    <!-- Alert Delivery History -->
    <div class="alert-section" style="margin-top: 16px">
      <div class="section-head">
        <h3>告警发送历史（最近 {{ history.length }} 条）</h3>
        <el-button size="small" :loading="loading" @click="loadAll">刷新历史</el-button>
      </div>

      <el-table :data="pagedHistory" stripe size="small" style="width: 100%" empty-text="暂无告警发送记录">
        <el-table-column label="时间" width="165">
          <template #default="{ row }"><span class="mono tabular-nums">{{ formatTime(row.timestamp) }}</span></template>
        </el-table-column>
        <el-table-column label="级别" width="90">
          <template #default="{ row }">
            <el-tag
              size="small"
              :type="row.severity === 'CRITICAL' ? 'danger' : row.severity === 'WARN' ? 'warning' : 'info'"
              effect="plain"
            >
              {{ row.severity }}
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column prop="channelName" label="通道" width="120" show-overflow-tooltip />
        <el-table-column prop="title" label="标题" min-width="160" show-overflow-tooltip />
        <el-table-column prop="message" label="告警内容" min-width="240" show-overflow-tooltip />
        <el-table-column label="状态" width="100" align="center">
          <template #default="{ row }">
            <el-tag size="small" :type="row.delivered ? 'success' : 'danger'" effect="plain">
              {{ row.delivered ? `OK (${row.httpStatus})` : '失败' }}
            </el-tag>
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

    <!-- Add / Edit Channel Dialog -->
    <el-dialog v-model="channelDialogOpen" :title="editingIdx >= 0 ? '编辑告警通道' : '新增告警通道'" width="500px" destroy-on-close>
      <el-form :model="chForm" label-position="top">
        <el-form-item label="通道名称" required>
          <el-input v-model="chForm.name" placeholder="例如：运维值班钉钉群 / 内网监控网关" />
        </el-form-item>
        <el-form-item label="通道类型" required>
          <el-select v-model="chForm.type" style="width: 100%">
            <el-option label="通用内网 Webhook (JSON POST)" value="WEBHOOK" />
            <el-option label="钉钉群机器人 (Markdown)" value="DINGTALK" />
            <el-option label="企业微信群机器人 (Markdown)" value="WECOM" />
            <el-option label="飞书群机器人 (Text)" value="FEISHU" />
          </el-select>
        </el-form-item>
        <el-form-item label="Webhook URL" required>
          <el-input v-model="chForm.url" placeholder="http://10.x.x.x:8080/hooks/alert 或 https://oapi.dingtalk.com/..." />
        </el-form-item>
        <el-form-item label="签名密钥 / Token（可选，钉钉加签 SEC... 或自定义 X-DSP-Secret）">
          <el-input v-model="chForm.secret" type="password" show-password autocomplete="new-password" placeholder="留空或保持 ****** 不修改" />
        </el-form-item>
        <el-checkbox v-model="chForm.enabled">启用该通知通道</el-checkbox>
      </el-form>
      <template #footer>
        <el-button @click="channelDialogOpen = false">取消</el-button>
        <el-button type="primary" @click="confirmChannel">保存通道</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, reactive, ref } from 'vue';
import { ElMessage } from 'element-plus';
import { platformApi } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';

const auth = useAuthStore();

const loading = ref(false);
const saving = ref(false);
const testingId = ref('');

const config = reactive({
  enabled: false,
  silenceMinutes: 15,
  notifyOnAutoHealAttempt: 3,
  notifyOnParityDiff: true,
  notifyOnDlqIncident: true,
  notifyOnTiDbMirrorDrift: true,
  channels: [] as Array<{ id: string; name: string; type: string; url: string; secret: string; enabled: boolean }>,
});

const history = ref<any[]>([]);
const page = ref(1);
const pageSize = ref(10);

const pagedHistory = computed(() => {
  const start = (page.value - 1) * pageSize.value;
  return history.value.slice(start, start + pageSize.value);
});

const channelDialogOpen = ref(false);
const editingIdx = ref(-1);
const chForm = reactive({
  id: '',
  name: '',
  type: 'WEBHOOK',
  url: '',
  secret: '',
  enabled: true,
});

function channelTypeLabel(t: string): string {
  const map: Record<string, string> = {
    WEBHOOK: '通用 Webhook',
    DINGTALK: '钉钉机器人',
    WECOM: '企业微信',
    FEISHU: '飞书机器人',
  };
  return map[t] || t;
}

function openChannelDialog(row?: any, idx = -1) {
  editingIdx.value = idx;
  if (row) {
    Object.assign(chForm, { ...row });
  } else {
    Object.assign(chForm, { id: '', name: '', type: 'WEBHOOK', url: '', secret: '', enabled: true });
  }
  channelDialogOpen.value = true;
}

async function confirmChannel() {
  if (!chForm.name.trim() || !chForm.url.trim()) {
    ElMessage.warning('请填写通道名称和 Webhook URL');
    return;
  }
  const item = { ...chForm, name: chForm.name.trim(), url: chForm.url.trim() };
  if (editingIdx.value >= 0) {
    config.channels.splice(editingIdx.value, 1, item);
  } else {
    config.channels.push(item);
  }
  channelDialogOpen.value = false;
  await saveConfig();
}

async function removeChannel(idx: number) {
  config.channels.splice(idx, 1);
  await saveConfig();
}

async function saveConfig() {
  saving.value = true;
  try {
    const saved = await platformApi.updateAlertConfig({
      enabled: config.enabled,
      silenceMinutes: config.silenceMinutes,
      notifyOnAutoHealAttempt: config.notifyOnAutoHealAttempt,
      notifyOnParityDiff: config.notifyOnParityDiff,
      notifyOnDlqIncident: config.notifyOnDlqIncident,
      notifyOnTiDbMirrorDrift: config.notifyOnTiDbMirrorDrift,
      channels: config.channels,
    });
    Object.assign(config, saved);
    ElMessage.success('告警通知策略已保存');
  } catch (e: any) {
    ElMessage.error(e.message || '保存告警策略失败');
  } finally {
    saving.value = false;
  }
}

async function testChannel(row: any) {
  testingId.value = row.id || row.name;
  try {
    const res = await platformApi.testAlertChannel({ channelId: row.id || undefined, channel: row });
    if (res?.ok) {
      ElMessage.success(`测试告警发送成功（HTTP ${res.httpStatus}）`);
    } else {
      ElMessage.warning(`测试告警未送达：${res?.error || '目标无响应'}`);
    }
    await loadAll();
  } catch (e: any) {
    ElMessage.error(e.message || '测试发送失败');
  } finally {
    testingId.value = '';
  }
}

function formatTime(ts: number): string {
  if (!ts) return '-';
  const d = new Date(ts);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

async function loadAll() {
  loading.value = true;
  try {
    const [cfg, hist] = await Promise.all([
      platformApi.getAlertConfig().catch(() => null),
      platformApi.listAlertHistory().catch(() => []),
    ]);
    if (cfg) Object.assign(config, cfg);
    history.value = Array.isArray(hist) ? hist : [];
  } finally {
    loading.value = false;
  }
}

onMounted(loadAll);
</script>

<style scoped>
.alert-section {
  padding: 16px;
  border-radius: var(--dsp-radius-sm);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}

.section-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 12px;
  flex-wrap: wrap;
}

.section-head h3 {
  margin: 0;
  font-size: 14px;
  font-weight: 600;
}

.muted-meta {
  font-size: 12px;
  color: var(--dsp-text-muted);
  margin: 3px 0 0;
}

.rules-grid {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.rule-item {
  display: flex;
  align-items: center;
  justify-content: space-between;
  max-width: 460px;
  font-size: 13px;
}

.rule-label {
  color: var(--dsp-text-secondary);
}

.rule-checks {
  display: flex;
  flex-wrap: wrap;
  gap: 18px;
  padding-top: 6px;
  border-top: 1px solid var(--dsp-border);
}
</style>
