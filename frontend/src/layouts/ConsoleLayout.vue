<template>
  <div class="dsp-shell">
    <aside class="dsp-sidebar dsp-glass" :class="{ collapsed }" aria-label="主导航">
      <div
        class="dsp-brand"
        role="button"
        tabindex="0"
        @click="router.push('/dashboard')"
        @keydown.enter="router.push('/dashboard')"
      >
        <div class="dsp-brand-mark" aria-hidden="true">
          <svg viewBox="0 0 20 20" width="15" height="15" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
            <circle cx="5" cy="6" r="2.2" />
            <circle cx="15" cy="14" r="2.2" />
            <path d="M7.2 6h3.3a2.5 2.5 0 0 1 2.5 2.5v3.3" />
            <path d="M12.8 14H9.5A2.5 2.5 0 0 1 7 11.5V8.2" opacity="0.45" />
          </svg>
        </div>
        <span v-if="!collapsed" class="dsp-brand-name">DataSyncPilot</span>
      </div>

      <nav class="dsp-nav-scroll">
        <div v-if="!collapsed" class="dsp-nav-section-label">概览</div>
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

          <li v-if="!collapsed" class="dsp-nav-section-label dsp-nav-section-gap">同步管道</li>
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

          <li v-if="!collapsed" class="dsp-nav-section-label dsp-nav-section-gap">核验与治理</li>
          <el-menu-item index="/monitor">
            <el-icon><Monitor /></el-icon>
            <template #title>日志与数据核验</template>
          </el-menu-item>
          <el-menu-item index="/security">
            <el-icon><Lock /></el-icon>
            <template #title>系统与安全</template>
          </el-menu-item>
        </el-menu>
      </nav>
    </aside>

    <div class="dsp-main-wrap">
      <header class="dsp-topbar dsp-glass">
        <div class="dsp-topbar-left">
          <el-tooltip :content="collapsed ? '显示侧边栏' : '隐藏侧边栏'" placement="bottom">
            <button
              type="button"
              class="dsp-icon-btn"
              :aria-label="collapsed ? '显示侧边栏' : '隐藏侧边栏'"
              @click="collapsed = !collapsed"
            >
              <el-icon :size="15">
                <Expand v-if="collapsed" />
                <Fold v-else />
              </el-icon>
            </button>
          </el-tooltip>
          <span class="dsp-topbar-title">{{ route.meta.title || '平台概览' }}</span>
        </div>

        <div class="dsp-topbar-right">
          <button
            type="button"
            class="dsp-tool-pill"
            aria-label="打开 AI 配置助理"
            @click="copilot.openDrawer()"
          >
            <el-icon :size="13"><ChatDotRound /></el-icon>
            <span>AI 助理</span>
          </button>

          <span
            v-if="auth.health"
            class="dsp-env-label"
            :title="`节点 ${auth.health.controllerNodeId || 'local'}`"
          >
            <span class="dsp-dot" :class="auth.isStandby ? 'dsp-dot-warn' : 'dsp-dot-ok'" aria-hidden="true" />
            <span>{{ auth.health.edition === 'core' ? 'Core' : 'Full' }}</span>
            <template v-if="auth.health.haEnabled">· {{ auth.health.controllerRole }}</template>
          </span>

          <el-tooltip
            :content="theme.mode === 'dark' ? '浅色外观' : '深色外观'"
            placement="bottom"
          >
            <button
              type="button"
              class="dsp-icon-btn"
              :aria-label="theme.mode === 'dark' ? '切换浅色外观' : '切换深色外观'"
              @click="theme.toggle()"
            >
              <el-icon :size="15">
                <Sunny v-if="theme.mode === 'dark'" />
                <Moon v-else />
              </el-icon>
            </button>
          </el-tooltip>

          <el-dropdown trigger="click" @command="handleUserCommand">
            <button type="button" class="dsp-user-trigger" aria-label="账号菜单">
              <span class="dsp-avatar" aria-hidden="true">
                {{ (auth.user?.displayName || auth.user?.username || 'A').slice(0, 1).toUpperCase() }}
              </span>
              <span class="dsp-user-name">{{ auth.user?.displayName || auth.user?.username }}</span>
            </button>
            <template #dropdown>
              <el-dropdown-menu>
                <el-dropdown-item disabled>
                  {{ auth.user?.role || 'OPERATOR' }}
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
          title="当前控制器处于备节点（STANDBY）只读状态，写操作由主节点（LEADER）承接。"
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
  border-right: 0.5px solid var(--dsp-separator);
  transition: width 0.22s var(--dsp-ease);
  position: sticky;
  top: 0;
  height: 100vh;
  z-index: 25;
}

.dsp-sidebar.collapsed {
  width: var(--dsp-sidebar-collapsed-w);
}

.dsp-brand {
  height: var(--dsp-topbar-h);
  display: flex;
  align-items: center;
  gap: 9px;
  padding: 0 16px;
  cursor: pointer;
  user-select: none;
  flex-shrink: 0;
}

.dsp-brand-mark {
  width: 26px;
  height: 26px;
  border-radius: 7px;
  background: var(--dsp-text);
  color: var(--dsp-bg);
  display: flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
}

.dsp-brand-name {
  font-size: 13.5px;
  font-weight: 600;
  letter-spacing: -0.02em;
  color: var(--dsp-text);
}

.dsp-nav-scroll {
  flex: 1;
  overflow-y: auto;
  padding: 4px 10px 18px;
}

.dsp-nav-section-label {
  list-style: none;
  padding: 8px 10px 4px;
  font-size: 11px;
  font-weight: 600;
  color: var(--dsp-text-muted);
  user-select: none;
}

.dsp-nav-section-gap {
  margin-top: 12px;
}

.dsp-nav-menu {
  border-right: none !important;
  background: transparent !important;
  width: 100%;
}

.dsp-nav-menu :deep(.el-menu-item) {
  height: 33px;
  line-height: 33px;
  margin-bottom: 2px;
  padding: 0 10px !important;
  border-radius: 8px;
  font-size: 13px;
  font-weight: 450;
  color: var(--dsp-text-secondary);
  transition: background-color 0.14s var(--dsp-ease-fast), color 0.14s var(--dsp-ease-fast);
}

.dsp-sidebar.collapsed .dsp-nav-menu :deep(.el-menu-item) {
  justify-content: center;
  padding: 0 !important;
}

.dsp-nav-menu :deep(.el-menu-item .el-icon) {
  font-size: 15px;
  margin-right: 9px;
  color: var(--dsp-text-muted);
}

.dsp-sidebar.collapsed .dsp-nav-menu :deep(.el-menu-item .el-icon) {
  margin-right: 0;
}

.dsp-nav-menu :deep(.el-menu-item:hover) {
  background: var(--dsp-hover);
  color: var(--dsp-text);
}

/* Authentic macOS Finder / Settings selection — neutral elevated fill, zero loud blue wash */
.dsp-nav-menu :deep(.el-menu-item.is-active) {
  background: var(--dsp-active-nav);
  color: var(--dsp-text);
  font-weight: 600;
}

.dsp-nav-menu :deep(.el-menu-item.is-active .el-icon) {
  color: var(--dsp-accent-text);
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
  padding: 0 24px 0 14px;
  background: var(--dsp-topbar-bg);
  border-bottom: 0.5px solid var(--dsp-separator);
}

.dsp-topbar-left {
  display: flex;
  align-items: center;
  gap: 10px;
}

.dsp-topbar-title {
  font-size: 13.5px;
  font-weight: 600;
  letter-spacing: -0.012em;
  color: var(--dsp-text);
}

.dsp-topbar-right {
  display: flex;
  align-items: center;
  gap: 8px;
}

.dsp-icon-btn {
  width: 30px;
  height: 30px;
  border-radius: 7px;
  border: none;
  background: transparent;
  color: var(--dsp-text-secondary);
  display: inline-flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
  transition: background-color 0.14s var(--dsp-ease-fast), color 0.14s var(--dsp-ease-fast);
}

.dsp-icon-btn:hover {
  background: var(--dsp-hover);
  color: var(--dsp-text);
}

.dsp-tool-pill {
  height: 28px;
  padding: 0 10px;
  border-radius: 7px;
  border: none;
  background: var(--dsp-fill-2);
  color: var(--dsp-text-secondary);
  font-size: 12.5px;
  font-weight: 500;
  display: inline-flex;
  align-items: center;
  gap: 5px;
  cursor: pointer;
  transition: background-color 0.14s var(--dsp-ease-fast), color 0.14s var(--dsp-ease-fast);
}

.dsp-tool-pill:hover {
  background: var(--dsp-fill);
  color: var(--dsp-text);
}

.dsp-env-label {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 0 8px;
  font-size: 12px;
  color: var(--dsp-text-muted);
  user-select: none;
}

.dsp-user-trigger {
  height: 30px;
  display: inline-flex;
  align-items: center;
  gap: 7px;
  padding: 0 8px 0 4px;
  border-radius: 8px;
  border: none;
  background: transparent;
  color: var(--dsp-text);
  cursor: pointer;
  transition: background-color 0.14s var(--dsp-ease-fast);
}

.dsp-user-trigger:hover {
  background: var(--dsp-hover);
}

.dsp-avatar {
  width: 22px;
  height: 22px;
  border-radius: 50%;
  background: var(--dsp-fill);
  color: var(--dsp-text);
  font-size: 11px;
  font-weight: 600;
  display: inline-flex;
  align-items: center;
  justify-content: center;
}

.dsp-user-name {
  font-size: 12.5px;
  font-weight: 500;
  color: var(--dsp-text-secondary);
}

.dsp-standby-banner {
  padding: 12px 28px 0;
}

.dsp-content {
  flex: 1;
  padding: 24px 28px 36px;
  max-width: 1440px;
  width: 100%;
  margin: 0 auto;
}
</style>
