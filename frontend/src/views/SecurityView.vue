<template>
  <div>
    <div class="dsp-page-header">
      <div>
        <h1 class="dsp-page-title">账号与安全审计</h1>
        <p class="dsp-page-subtitle">管理平台用户角色、查询导出操作审计日志以及配置备份恢复</p>
      </div>
    </div>

    <div class="dsp-card sec-card">
      <el-tabs v-model="activeTab">
        <!-- Users Tab -->
        <el-tab-pane label="用户与权限" name="users">
          <div class="dsp-toolbar">
            <div class="dsp-toolbar-left">
              <el-input v-model="userKeyword" clearable placeholder="搜索用户名 / 姓名" style="width: 220px" />
            </div>
            <div class="dsp-toolbar-right">
              <el-button :loading="usersLoading" @click="loadUsers">刷新</el-button>
              <el-button
                v-if="auth.isAdmin"
                type="primary"
                :disabled="auth.isStandby"
                @click="userDialogOpen = true"
              >
                新建账号
              </el-button>
            </div>
          </div>

          <el-table :data="pagedUsers" stripe style="width: 100%" empty-text="暂无用户数据">
            <el-table-column prop="username" label="用户名" width="160" />
            <el-table-column prop="displayName" label="显示名称" min-width="160" />
            <el-table-column label="角色" width="130">
              <template #default="{ row }">
                <el-tag size="small" :type="row.role === 'ADMIN' ? 'primary' : 'info'" effect="plain">
                  {{ row.role }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column label="操作" width="120" align="right">
              <template #default="{ row }">
                <el-popconfirm
                  v-if="auth.isAdmin && row.username !== auth.user?.username && row.username !== 'admin'"
                  title="确认删除该用户？"
                  @confirm="deleteUser(row.username)"
                >
                  <template #reference>
                    <el-button link type="danger" size="small" :disabled="auth.isStandby">删除</el-button>
                  </template>
                </el-popconfirm>
                <span v-else class="muted-text">-</span>
              </template>
            </el-table-column>
          </el-table>

          <div class="dsp-pagination-bar">
            <span class="page-meta tabular-nums">共 {{ filteredUsers.length }} 个账号</span>
            <el-pagination
              v-model:current-page="userPage"
              v-model:page-size="userPageSize"
              :page-sizes="[10, 20, 50]"
              :total="filteredUsers.length"
              layout="sizes, prev, pager, next"
              small
              background
            />
            <div class="backup-box">
              <h3>跨环境配置迁移向导（推荐）</h3>
              <p>面向开发 → 测试 → 生产迁移：支持批量替换主机网段/库名、按需勾选任务、补填生产密码与 Dry-Run 差异预检。</p>
              <el-button type="primary" plain :disabled="auth.isStandby" @click="migrationOpen = true">
                打开跨环境迁移向导
              </el-button>
            </div>
          </div>
        </el-tab-pane>

        <!-- Audit Log Tab -->
        <el-tab-pane label="安全审计日志" name="audit">
          <div class="dsp-toolbar">
            <div class="dsp-toolbar-left">
              <el-input
                v-model="auditQuery.username"
                clearable
                placeholder="按操作人筛选"
                style="width: 160px"
              />
              <el-date-picker
                v-model="auditRange"
                type="datetimerange"
                range-separator="至"
                start-placeholder="开始时间"
                end-placeholder="结束时间"
                value-format="x"
                style="width: 340px"
              />
              <el-button type="primary" :loading="auditLoading" @click="loadAudit">查询</el-button>
            </div>
            <div class="dsp-toolbar-right">
              <el-button @click="exportAudit">导出 JSON</el-button>
            </div>
          </div>

          <el-table :data="pagedAudit" stripe style="width: 100%" empty-text="暂无审计记录">
            <el-table-column label="时间" width="175">
              <template #default="{ row }">
                <span class="tabular-nums mono">{{ formatTime(row.timestamp) }}</span>
              </template>
            </el-table-column>
            <el-table-column prop="username" label="操作人" width="120" />
            <el-table-column label="方法" width="84">
              <template #default="{ row }">
                <el-tag size="small" effect="plain" :type="methodTag(row.method)">{{ row.method }}</el-tag>
              </template>
            </el-table-column>
            <el-table-column prop="resource" label="接口资源" min-width="220" show-overflow-tooltip>
              <template #default="{ row }">
                <span class="mono">{{ row.resource }}</span>
              </template>
            </el-table-column>
            <el-table-column label="状态码" width="90" align="center">
              <template #default="{ row }">
                <el-tag size="small" :type="row.status < 400 ? 'success' : 'danger'" effect="plain">
                  {{ row.status }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column prop="clientIp" label="来源 IP" width="140">
              <template #default="{ row }">
                <span class="mono">{{ row.clientIp || '-' }}</span>
              </template>
            </el-table-column>
          </el-table>

          <div class="dsp-pagination-bar">
            <span class="page-meta tabular-nums">共 {{ auditEntries.length }} 条记录</span>
            <el-pagination
              v-model:current-page="auditPage"
              v-model:page-size="auditPageSize"
              :page-sizes="[15, 30, 50, 100]"
              :total="auditEntries.length"
              layout="sizes, prev, pager, next"
              small
              background
            />
            <div class="backup-box">
              <h3>跨环境配置迁移向导（推荐）</h3>
              <p>面向开发 → 测试 → 生产迁移：支持批量替换主机网段/库名、按需勾选任务、补填生产密码与 Dry-Run 差异预检。</p>
              <el-button type="primary" plain :disabled="auth.isStandby" @click="migrationOpen = true">
                打开跨环境迁移向导
              </el-button>
            </div>
          </div>
        </el-tab-pane>

        <!-- Config Backup Tab -->
        <el-tab-pane label="配置备份与恢复" name="backup">
          <div class="backup-grid">
            <div class="backup-box">
              <h3>导出平台配置备份</h3>
              <p>导出全部数据源与同步任务配置（脱敏/加密格式）为本地 JSON 文件，便于灾备与跨环境迁移。</p>
              <el-button type="primary" @click="exportBackup">下载配置备份 JSON</el-button>
            </div>

            <div class="backup-box">
              <h3>预览并导入配置备份</h3>
              <p>上传备份 JSON 文件后先执行 Dry-Run 差异预览，确认无误再导入覆盖。</p>
              <input ref="backupFileRef" type="file" accept=".json" style="display: none" @change="onBackupFile" />
              <div class="dsp-toolbar-left">
                <el-button :disabled="auth.isStandby" @click="backupFileRef?.click()">选择备份 JSON</el-button>
                <el-button
                  v-if="backupPayload"
                  type="warning"
                  :loading="backupImporting"
                  :disabled="auth.isStandby"
                  @click="confirmImportBackup"
                >
                  确认导入
                </el-button>
              </div>
              <pre v-if="backupPreviewText" class="backup-preview mono">{{ backupPreviewText }}</pre>
            </div>
            <div class="backup-box">
              <h3>跨环境配置迁移向导（推荐）</h3>
              <p>面向开发 → 测试 → 生产迁移：支持批量替换主机网段/库名、按需勾选任务、补填生产密码与 Dry-Run 差异预检。</p>
              <el-button type="primary" plain :disabled="auth.isStandby" @click="migrationOpen = true">
                打开跨环境迁移向导
              </el-button>
            </div>
          </div>
        </el-tab-pane>

        <!-- Worker Nodes Tab -->
        <el-tab-pane label="Worker 节点管理" name="workers">
          <PlatformGovernancePanel v-if="activeTab === 'workers'" mode="workers" />
        </el-tab-pane>

        <!-- Source Table Coverage Audit Tab -->
        <el-tab-pane label="源库表覆盖审计" name="coverage">
          <PlatformGovernancePanel v-if="activeTab === 'coverage'" mode="coverage" />
        </el-tab-pane>

        <!-- History Retention Policy Tab -->
        <el-tab-pane v-if="auth.isAdmin" label="历史留存策略" name="retention">
          <PlatformGovernancePanel v-if="activeTab === 'retention'" mode="retention" />
        </el-tab-pane>

        <!-- AI Assistant Settings Tab -->
        <el-tab-pane v-if="auth.isAdmin" label="AI 助理设置" name="ai">
          <AiSettingsPanel v-if="activeTab === 'ai'" />
        </el-tab-pane>
      </el-tabs>
    </div>

    <el-dialog v-model="userDialogOpen" title="新建平台账号" width="420px" destroy-on-close>
      <el-form :model="newUser" label-position="top">
        <el-form-item label="用户名" required>
          <el-input v-model="newUser.username" placeholder="字母/数字/下划线" />
        </el-form-item>
        <el-form-item label="显示名称">
          <el-input v-model="newUser.displayName" placeholder="例如：运维值班员" />
        </el-form-item>
        <el-form-item label="角色" required>
          <el-select v-model="newUser.role" style="width: 100%">
            <el-option label="管理员 (ADMIN)" value="ADMIN" />
            <el-option label="只读/运维操作员 (OPERATOR)" value="OPERATOR" />
          </el-select>
        </el-form-item>
        <el-form-item label="初始密码（至少 12 位）" required>
          <el-input v-model="newUser.password" type="password" show-password autocomplete="new-password" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="userDialogOpen = false">取消</el-button>
        <el-button type="primary" :loading="creatingUser" @click="submitCreateUser">创建</el-button>
      </template>
    </el-dialog>

    <ConfigMigrationWizard v-model="migrationOpen" />
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue';
import { useRoute } from 'vue-router';
import { ElMessage } from 'element-plus';
import { AuditEntry, platformApi, SafeUserItem } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';
import PlatformGovernancePanel from '@/components/PlatformGovernancePanel.vue';
import ConfigMigrationWizard from '@/components/ConfigMigrationWizard.vue';
import AiSettingsPanel from '@/components/AiSettingsPanel.vue';

const route = useRoute();
const auth = useAuthStore();
const activeTab = ref(typeof route.query.tab === 'string' ? route.query.tab : 'users');
const migrationOpen = ref(false);

// Users
const usersLoading = ref(false);
const users = ref<SafeUserItem[]>([]);
const userKeyword = ref('');
const userPage = ref(1);
const userPageSize = ref(10);
const userDialogOpen = ref(false);
const creatingUser = ref(false);
const newUser = reactive({ username: '', displayName: '', role: 'OPERATOR', password: '' });

const filteredUsers = computed(() => {
  const kw = userKeyword.value.trim().toLowerCase();
  if (!kw) return users.value;
  return users.value.filter(
    (u) => u.username.toLowerCase().includes(kw) || (u.displayName || '').toLowerCase().includes(kw)
  );
});

const pagedUsers = computed(() => {
  const start = (userPage.value - 1) * userPageSize.value;
  return filteredUsers.value.slice(start, start + userPageSize.value);
});

async function loadUsers() {
  if (!auth.isAdmin) return;
  usersLoading.value = true;
  try {
    users.value = await platformApi.listUsers();
  } catch (e: any) {
    ElMessage.error(e.message || '加载用户失败');
  } finally {
    usersLoading.value = false;
  }
}

async function submitCreateUser() {
  if (!newUser.username.trim() || newUser.password.length < 12) {
    ElMessage.warning('请填写用户名且密码不少于 12 位');
    return;
  }
  creatingUser.value = true;
  try {
    await platformApi.createUser({
      username: newUser.username.trim(),
      displayName: newUser.displayName.trim() || newUser.username.trim(),
      role: newUser.role,
      password: newUser.password,
    });
    ElMessage.success('用户已创建');
    userDialogOpen.value = false;
    Object.assign(newUser, { username: '', displayName: '', role: 'OPERATOR', password: '' });
    await loadUsers();
  } catch (e: any) {
    ElMessage.error(e.message || '创建失败');
  } finally {
    creatingUser.value = false;
  }
}

async function deleteUser(username: string) {
  try {
    await platformApi.deleteUser(username);
    ElMessage.success('已删除用户');
    await loadUsers();
  } catch (e: any) {
    ElMessage.error(e.message || '删除失败');
  }
}

// Audit
const auditLoading = ref(false);
const auditEntries = ref<AuditEntry[]>([]);
const auditQuery = reactive({ username: '' });
const auditRange = ref<[string, string] | null>(null);
const auditPage = ref(1);
const auditPageSize = ref(15);

const pagedAudit = computed(() => {
  const start = (auditPage.value - 1) * auditPageSize.value;
  return auditEntries.value.slice(start, start + auditPageSize.value);
});

function auditParams() {
  return {
    username: auditQuery.username.trim() || undefined,
    from: auditRange.value?.[0] ? Number(auditRange.value[0]) : undefined,
    to: auditRange.value?.[1] ? Number(auditRange.value[1]) : undefined,
  };
}

async function loadAudit() {
  if (!auth.isAdmin) return;
  auditLoading.value = true;
  try {
    auditEntries.value = await platformApi.queryAudit(auditParams());
    auditPage.value = 1;
  } catch (e: any) {
    ElMessage.error(e.message || '查询审计日志失败');
  } finally {
    auditLoading.value = false;
  }
}

async function exportAudit() {
  try {
    await platformApi.exportAudit(auditParams());
  } catch (e: any) {
    ElMessage.error(e.message || '导出失败');
  }
}

function formatTime(ts: number): string {
  if (!ts) return '-';
  const d = new Date(ts);
  const pad = (n: number) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

function methodTag(method: string): 'primary' | 'success' | 'warning' | 'danger' | 'info' {
  if (method === 'DELETE') return 'danger';
  if (method === 'POST') return 'primary';
  if (method === 'PUT') return 'warning';
  return 'info';
}

// Config Backup
const backupFileRef = ref<HTMLInputElement | null>(null);
const backupPayload = ref<unknown>(null);
const backupPreviewText = ref('');
const backupImporting = ref(false);

async function exportBackup() {
  try {
    await platformApi.exportConfigBackup();
  } catch (e: any) {
    ElMessage.error(e.message || '导出配置失败');
  }
}

async function onBackupFile(ev: Event) {
  const input = ev.target as HTMLInputElement;
  const file = input.files?.[0];
  if (!file) return;
  try {
    const parsed = JSON.parse(await file.text());
    const preview = await platformApi.previewConfigBackup(parsed);
    backupPayload.value = parsed;
    backupPreviewText.value = JSON.stringify(preview, null, 2);
    ElMessage.success('备份文件预检通过，请确认后导入');
  } catch (e: any) {
    backupPayload.value = null;
    backupPreviewText.value = '';
    ElMessage.error(e.message || '解析或预览备份失败');
  } finally {
    input.value = '';
  }
}

async function confirmImportBackup() {
  if (!backupPayload.value) return;
  backupImporting.value = true;
  try {
    await platformApi.importConfigBackup(backupPayload.value);
    ElMessage.success('配置备份导入成功');
    backupPayload.value = null;
    backupPreviewText.value = '';
  } catch (e: any) {
    ElMessage.error(e.message || '导入失败');
  } finally {
    backupImporting.value = false;
  }
}

watch(activeTab, (tab) => {
  if (tab === 'audit' && auditEntries.value.length === 0) {
    loadAudit();
  }
});

onMounted(() => {
  loadUsers();
});
</script>

<style scoped>
.sec-card {
  padding: 18px 20px;
}

.page-meta,
.muted-text {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.backup-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 16px;
}

@media (max-width: 900px) {
  .backup-grid {
    grid-template-columns: 1fr;
  }
}

.backup-box {
  padding: 18px;
  border-radius: 8px;
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface-2);
}

.backup-box h3 {
  margin: 0 0 6px;
  font-size: 15px;
  color: var(--dsp-text);
}

.backup-box p {
  margin: 0 0 14px;
  font-size: 13px;
  color: var(--dsp-text-secondary);
}

.backup-preview {
  margin-top: 12px;
  padding: 12px;
  border-radius: 6px;
  background: var(--dsp-code-bg);
  border: 1px solid var(--dsp-border);
  font-size: 12px;
  max-height: 260px;
  overflow: auto;
  color: var(--dsp-text-secondary);
}
</style>
