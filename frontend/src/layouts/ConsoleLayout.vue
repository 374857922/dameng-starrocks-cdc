<template>
  <div class="dsp-shell">
    <aside class="dsp-sidebar" :class="{ collapsed }">
      <div class="dsp-brand" @click="router.push('/dashboard')">
        <div class="dsp-brand-mark">DS</div>
        <div v-if="!collapsed" class="dsp-brand-meta">
          <div class="dsp-brand-name">DataSyncPilot</div>
          <div class="dsp-brand-sub">异构数据同步平台</div>
        </div>
      </div>

      <el-menu
        :default-active="route.path"
        :collapse="collapsed"
        :collapse-transition="false"
        router
        class="dsp-nav-menu"
      >
        <el-menu-item index="/dashboard">
          <el-icon><Odometer /></el-icon>
          <template #title>平台概览</template>
        </el-menu-item>
        <el-menu-item index="/datasources">
          <el-icon><Coin /></el-icon>
          <template #title>数据源与体检</template>
        </el-menu-item>
        <el-menu-item index="/tasks">
          <el-icon><Connection /></el-icon>
          <template #title>实时同步任务</template>
        </el-menu-item>
        <el-menu-item v-if="auth.isAdmin" index="/tidb-mirror">
          <el-icon><Switch /></el-icon>
          <template #title>TiDB 跨库同步</template>
        </el-menu-item>
        <el-menu-item index="/non-cdc">
          <el-icon><Timer /></el-icon>
          <template #title>离线与定时同步</template>
        </el-menu-item>
        <el-menu-item index="/monitor">
          <el-icon><Monitor /></el-icon>
          <template #title>日志与数据核验</template>
        </el-menu-item>
        <el-menu-item index="/security">
          <el-icon><Lock /></el-icon>
          <template #title>账号与安全审计</template>
        </el-menu-item>
      </el-menu>

      <div class="dsp-sidebar-footer">
        <el-tooltip :content="collapsed ? '展开侧栏' : '折叠侧栏'" placement="right">
          <el-button text class="dsp-collapse-btn" @click="collapsed = !collapsed">
            <el-icon>
              <Expand v-if="collapsed" />
              <Fold v-else />
            </el-icon>
            <span v-if="!collapsed" style="margin-left: 8px">收起导航</span>
          </el-button>
        </el-tooltip>
      </div>
    </aside>

    <div class="dsp-main-wrap">
      <header class="dsp-topbar">
        <div class="dsp-topbar-left">
          <span class="dsp-breadcrumb-root">控制台</span>
          <span class="dsp-breadcrumb-sep">/</span>
          <span class="dsp-breadcrumb-curr">{{ route.meta.title || '平台概览' }}</span>
        </div>

        <div class="dsp-topbar-right">
          <el-button size="small" plain @click="copilot.openDrawer()">
            <el-icon style="margin-right: 4px"><ChatDotRound /></el-icon>
            AI 助理
          </el-button>

          <el-tag
            v-if="auth.health"
            size="small"
            effect="plain"
            :type="auth.health.edition === 'core' ? 'info' : 'primary'"
          >
            {{ auth.health.edition === 'core' ? 'CORE 精简版' : 'FULL 完整版' }}
          </el-tag>

          <el-tooltip
            v-if="auth.health?.haEnabled"
            :content="`节点: ${auth.health.controllerNodeId || '-'} · Epoch: ${auth.health.controllerEpoch ?? 0}`"
            placement="bottom"
          >
            <el-tag
              size="small"
              :type="auth.isStandby ? 'warning' : 'success'"
              effect="dark"
            >
              HA · {{ auth.health.controllerRole }}
            </el-tag>
          </el-tooltip>

          <el-tooltip
            :content="theme.mode === 'dark' ? '切换为浅色主题' : '切换为炭黑深色主题'"
            placement="bottom"
          >
            <el-button circle size="small" @click="theme.toggle()">
              <el-icon>
                <Sunny v-if="theme.mode === 'dark'" />
                <Moon v-else />
              </el-icon>
            </el-button>
          </el-tooltip>

          <el-dropdown trigger="click" @command="handleUserCommand">
            <div class="dsp-user-trigger">
              <el-avatar :size="26" class="dsp-avatar">
                {{ (auth.user?.displayName || auth.user?.username || 'A').slice(0, 1).toUpperCase() }}
              </el-avatar>
              <span class="dsp-user-name">{{ auth.user?.displayName || auth.user?.username }}</span>
              <el-icon class="dsp-user-caret"><ArrowDown /></el-icon>
            </div>
            <template #dropdown>
              <el-dropdown-menu>
                <el-dropdown-item disabled>
                  角色：{{ auth.user?.role || 'OPERATOR' }}
                </el-dropdown-item>
                <el-dropdown-item divided command="password">修改密码</el-dropdown-item>
                <el-dropdown-item command="logout">退出登录</el-dropdown-item>
              </el-dropdown-menu>
            </template>
          </el-dropdown>
        </div>
      </header>

      <div v-if="auth.isStandby" class="dsp-standby-banner">
        <el-alert
          type="warning"
          :closable="false"
          show-icon
          title="当前控制器处于备节点（STANDBY）只读状态，写操作将由主节点（LEADER）承接。"
        />
      </div>

      <main class="dsp-content">
        <router-view v-slot="{ Component }">
          <transition name="dsp-fade" mode="out-in">
            <component :is="Component" />
          </transition>
        </router-view>
      </main>
    </div>

    <el-dialog v-model="pwdDialogVisible" title="修改登录密码" width="420px" destroy-on-close>
      <el-form :model="pwdForm" label-position="top" @submit.prevent="submitPassword">
        <el-form-item label="当前密码" required>
          <el-input v-model="pwdForm.oldPassword" type="password" show-password autocomplete="current-password" />
        </el-form-item>
        <el-form-item label="新密码（至少 12 位）" required>
          <el-input v-model="pwdForm.newPassword" type="password" show-password autocomplete="new-password" />
        </el-form-item>
        <el-form-item label="确认新密码" required>
          <el-input v-model="pwdForm.confirmPassword" type="password" show-password autocomplete="new-password" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="pwdDialogVisible = false">取消</el-button>
        <el-button type="primary" :loading="pwdSubmitting" @click="submitPassword">确认修改</el-button>
      </template>
    </el-dialog>

    <AiCopilotDrawer />
  </div>
</template>

<script setup lang="ts">
import { onMounted, onUnmounted, reactive, ref } from 'vue';
import { useRoute, useRouter } from 'vue-router';
import { ElMessage } from 'element-plus';
import {
  ArrowDown,
  ChatDotRound,
  Coin,
  Connection,
  Expand,
  Fold,
  Lock,
  Monitor,
  Moon,
  Odometer,
  Sunny,
  Switch,
  Timer,
} from '@element-plus/icons-vue';
import { useAuthStore } from '@/stores/auth';
import { useThemeStore } from '@/stores/theme';
import { useAiCopilotStore } from '@/stores/aiCopilot';
import { platformApi } from '@/api/platform';
import AiCopilotDrawer from '@/components/AiCopilotDrawer.vue';

const route = useRoute();
const router = useRouter();
const auth = useAuthStore();
const theme = useThemeStore();
const copilot = useAiCopilotStore();

const collapsed = ref(false);
const pwdDialogVisible = ref(false);
const pwdSubmitting = ref(false);
const pwdForm = reactive({
  oldPassword: '',
  newPassword: '',
  confirmPassword: '',
});

let healthTimer: number | undefined;

onMounted(() => {
  healthTimer = window.setInterval(() => {
    auth.refreshHealth();
  }, 15_000);
});

onUnmounted(() => {
  if (healthTimer) window.clearInterval(healthTimer);
});

async function handleUserCommand(cmd: string) {
  if (cmd === 'password') {
    pwdForm.oldPassword = '';
    pwdForm.newPassword = '';
    pwdForm.confirmPassword = '';
    pwdDialogVisible.value = true;
    return;
  }
  if (cmd === 'logout') {
    await auth.logout();
    router.replace({ name: 'login' });
  }
}

async function submitPassword() {
  if (!pwdForm.oldPassword || !pwdForm.newPassword) {
    ElMessage.warning('请完整填写原密码与新密码');
    return;
  }
  if (pwdForm.newPassword.length < 12) {
    ElMessage.warning('新密码长度不能少于 12 位');
    return;
  }
  if (pwdForm.newPassword !== pwdForm.confirmPassword) {
    ElMessage.warning('两次输入的新密码不一致');
    return;
  }
  pwdSubmitting.value = true;
  try {
    const res = await platformApi.changePassword({
      oldPassword: pwdForm.oldPassword,
      newPassword: pwdForm.newPassword,
    });
    ElMessage.success(res.message || '密码修改成功');
    pwdDialogVisible.value = false;
  } catch (e: any) {
    ElMessage.error(e.message || '修改密码失败');
  } finally {
    pwdSubmitting.value = false;
  }
}
</script>

<style scoped>
.dsp-shell {
  display: flex;
  min-height: 100vh;
  background: var(--dsp-bg);
}

.dsp-sidebar {
  width: var(--dsp-sidebar-w);
  flex-shrink: 0;
  display: flex;
  flex-direction: column;
  background: var(--dsp-sidebar-bg);
  border-right: 1px solid var(--dsp-border);
  transition: width 0.2s var(--dsp-ease);
  position: sticky;
  top: 0;
  height: 100vh;
}

.dsp-sidebar.collapsed {
  width: var(--dsp-sidebar-collapsed-w);
}

.dsp-brand {
  height: var(--dsp-topbar-h);
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 0 16px;
  border-bottom: 1px solid var(--dsp-border);
  cursor: pointer;
  user-select: none;
}

.dsp-brand-mark {
  width: 30px;
  height: 30px;
  border-radius: 7px;
  background: var(--dsp-accent);
  color: #ffffff;
  font-size: 13px;
  font-weight: 700;
  letter-spacing: 0.02em;
  display: flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
}

.dsp-brand-meta {
  min-width: 0;
}

.dsp-brand-name {
  font-size: 14px;
  font-weight: 600;
  color: var(--dsp-text);
  line-height: 1.2;
}

.dsp-brand-sub {
  font-size: 11px;
  color: var(--dsp-text-muted);
  line-height: 1.3;
}

.dsp-nav-menu {
  flex: 1;
  border-right: none !important;
  background: transparent !important;
  padding: 10px 8px;
}

.dsp-nav-menu :deep(.el-menu-item) {
  height: 40px;
  line-height: 40px;
  margin-bottom: 4px;
  border-radius: 6px;
  color: var(--dsp-text-secondary);
  transition: background-color 0.16s var(--dsp-ease), color 0.16s var(--dsp-ease);
}

.dsp-nav-menu :deep(.el-menu-item:hover) {
  background: var(--dsp-surface-2);
  color: var(--dsp-text);
}

.dsp-nav-menu :deep(.el-menu-item.is-active) {
  background: var(--dsp-accent-soft);
  color: var(--dsp-accent);
  font-weight: 600;
}

.dsp-sidebar-footer {
  padding: 10px 8px;
  border-top: 1px solid var(--dsp-border);
}

.dsp-collapse-btn {
  width: 100%;
  justify-content: flex-start;
  color: var(--dsp-text-muted);
}

.dsp-main-wrap {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
}

.dsp-topbar {
  height: var(--dsp-topbar-h);
  position: sticky;
  top: 0;
  z-index: 20;
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 0 24px;
  background: var(--dsp-topbar-bg);
  backdrop-filter: blur(8px);
  border-bottom: 1px solid var(--dsp-border);
}

.dsp-topbar-left {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 13px;
}

.dsp-breadcrumb-root {
  color: var(--dsp-text-muted);
}

.dsp-breadcrumb-sep {
  color: var(--dsp-border-hover);
}

.dsp-breadcrumb-curr {
  color: var(--dsp-text);
  font-weight: 500;
}

.dsp-topbar-right {
  display: flex;
  align-items: center;
  gap: 12px;
}

.dsp-user-trigger {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 4px 8px;
  border-radius: 6px;
  cursor: pointer;
  transition: background-color 0.16s var(--dsp-ease);
}

.dsp-user-trigger:hover {
  background: var(--dsp-surface-2);
}

.dsp-avatar {
  background: var(--dsp-surface-2);
  color: var(--dsp-text);
  font-size: 12px;
  font-weight: 600;
  border: 1px solid var(--dsp-border);
}

.dsp-user-name {
  font-size: 13px;
  color: var(--dsp-text);
}

.dsp-user-caret {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.dsp-standby-banner {
  padding: 12px 24px 0;
}

.dsp-content {
  flex: 1;
  padding: 24px;
  max-width: 1480px;
  width: 100%;
  margin: 0 auto;
}
</style>
