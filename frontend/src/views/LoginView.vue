<template>
  <div class="login-page">
    <header class="login-topbar">
      <div class="login-brand-inline">
        <span class="login-mark" aria-hidden="true">
          <svg viewBox="0 0 20 20" width="13" height="13" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round">
            <circle cx="5" cy="6" r="2.2" />
            <circle cx="15" cy="14" r="2.2" />
            <path d="M7.2 6h3.3a2.5 2.5 0 0 1 2.5 2.5v3.3" />
          </svg>
        </span>
        <span class="login-brand-title">DataSyncPilot</span>
      </div>
      <button
        type="button"
        class="login-theme-btn"
        :aria-label="theme.mode === 'dark' ? '切换浅色外观' : '切换深色外观'"
        @click="theme.toggle()"
      >
        <el-icon :size="14">
          <Sunny v-if="theme.mode === 'dark'" />
          <Moon v-else />
        </el-icon>
        <span>{{ theme.mode === 'dark' ? '浅色外观' : '深色外观' }}</span>
      </button>
    </header>

    <main class="login-stage">
      <section class="login-card dsp-card" aria-labelledby="login-heading">
        <div class="login-head">
          <div class="login-emblem" aria-hidden="true">
            <svg viewBox="0 0 24 24" width="22" height="22" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round">
              <circle cx="6" cy="7" r="2.6" />
              <circle cx="18" cy="17" r="2.6" />
              <path d="M8.6 7h4.2a3.2 3.2 0 0 1 3.2 3.2v4.2" />
              <path d="M15.4 17h-4.2A3.2 3.2 0 0 1 8 13.8V9.6" opacity="0.4" />
            </svg>
          </div>
          <h1 id="login-heading">登录 DataSyncPilot</h1>
        </div>

        <el-form :model="form" label-position="top" size="large" @submit.prevent="handleLogin">
          <el-form-item label="账号">
            <el-input
              v-model="form.username"
              placeholder="管理员或运维账号"
              :prefix-icon="User"
              autocomplete="username"
            />
          </el-form-item>

          <el-form-item label="密码">
            <el-input
              v-model="form.password"
              type="password"
              placeholder="登录密码"
              :prefix-icon="Lock"
              show-password
              autocomplete="current-password"
            />
          </el-form-item>

          <el-form-item label="安全验证码">
            <div class="captcha-row">
              <el-input
                v-model="form.captchaAnswer"
                placeholder="输入算式结果"
                autocomplete="off"
              />
              <button
                type="button"
                class="captcha-box"
                title="点击刷新验证码"
                aria-label="点击刷新安全验证码"
                @click="loadCaptcha"
              >
                <img v-if="captchaDataUrl" :src="captchaDataUrl" alt="安全验证码" />
                <span v-else class="captcha-loading">加载中</span>
              </button>
            </div>
          </el-form-item>

          <el-button
            type="primary"
            native-type="submit"
            :loading="submitting"
            class="login-submit"
          >
            登录
          </el-button>
        </el-form>

        <footer class="login-footer">
          <span>内网离线部署</span>
          <span v-if="auth.health" class="tabular-nums">
            {{ auth.health.edition === 'core' ? 'Core' : 'Full' }}
          </span>
        </footer>
      </section>
    </main>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue';
import { useRoute, useRouter } from 'vue-router';
import { ElMessage } from 'element-plus';
import { Lock, Moon, Sunny, User } from '@element-plus/icons-vue';
import { platformApi } from '@/api/platform';
import { useAuthStore } from '@/stores/auth';
import { useThemeStore } from '@/stores/theme';

const route = useRoute();
const router = useRouter();
const auth = useAuthStore();
const theme = useThemeStore();

const form = reactive({
  username: 'admin',
  password: '',
  captchaId: '',
  captchaAnswer: '',
});

const captchaDataUrl = ref('');
const submitting = ref(false);

async function loadCaptcha() {
  try {
    const res = await platformApi.captcha();
    form.captchaId = res.captchaId;
    form.captchaAnswer = '';
    captchaDataUrl.value =
      res.image || (res.svg ? `data:image/svg+xml;charset=utf-8,${encodeURIComponent(res.svg)}` : '');
  } catch (e: any) {
    ElMessage.error(e.message || '获取验证码失败');
  }
}

async function handleLogin() {
  if (submitting.value) return;
  if (!form.username.trim() || !form.password || !form.captchaAnswer.trim()) {
    ElMessage.warning('请填写账号、密码和验证码');
    return;
  }
  submitting.value = true;
  try {
    await auth.login({
      username: form.username.trim(),
      password: form.password,
      captchaId: form.captchaId,
      captchaAnswer: form.captchaAnswer.trim(),
    });
    ElMessage.success('登录成功');
    const redirect = typeof route.query.redirect === 'string' ? route.query.redirect : '/dashboard';
    router.replace(redirect);
  } catch (e: any) {
    ElMessage.error(e.message || '登录失败');
    await loadCaptcha();
  } finally {
    submitting.value = false;
  }
}

onMounted(() => {
  loadCaptcha();
});
</script>

<style scoped>
.login-page {
  min-height: 100vh;
  background: var(--dsp-bg);
  display: flex;
  flex-direction: column;
}

.login-topbar {
  height: var(--dsp-topbar-h);
  padding: 0 24px;
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.login-brand-inline {
  display: flex;
  align-items: center;
  gap: 8px;
}

.login-brand-title {
  font-size: 13.5px;
  font-weight: 600;
  letter-spacing: -0.02em;
  color: var(--dsp-text);
}

.login-mark {
  width: 24px;
  height: 24px;
  border-radius: 6px;
  background: var(--dsp-text);
  color: var(--dsp-bg);
  display: inline-flex;
  align-items: center;
  justify-content: center;
}

.login-theme-btn {
  height: 28px;
  padding: 0 10px;
  border-radius: 7px;
  border: none;
  background: transparent;
  color: var(--dsp-text-muted);
  font-size: 12.5px;
  font-weight: 500;
  display: inline-flex;
  align-items: center;
  gap: 5px;
  cursor: pointer;
  transition: background-color 0.14s var(--dsp-ease-fast), color 0.14s var(--dsp-ease-fast);
}

.login-theme-btn:hover {
  background: var(--dsp-hover);
  color: var(--dsp-text);
}

.login-stage {
  flex: 1;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 20px 20px 64px;
}

.login-card {
  width: 100%;
  max-width: 392px;
  padding: 36px 32px 26px;
  border-radius: 20px;
}

.login-head {
  text-align: center;
  margin-bottom: 28px;
}

.login-emblem {
  width: 46px;
  height: 46px;
  margin: 0 auto 14px;
  border-radius: 12px;
  background: var(--dsp-text);
  color: var(--dsp-bg);
  display: flex;
  align-items: center;
  justify-content: center;
}

.login-head h1 {
  margin: 0;
  font-size: 20px;
  font-weight: 600;
  letter-spacing: -0.024em;
  color: var(--dsp-text);
}

.captcha-row {
  display: flex;
  align-items: center;
  gap: 10px;
  width: 100%;
}

.captcha-box {
  height: 40px;
  width: 128px;
  flex-shrink: 0;
  border: none;
  border-radius: 9px;
  background: var(--dsp-fill-2);
  padding: 2px;
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  overflow: hidden;
  transition: background-color 0.14s var(--dsp-ease-fast);
}

.captcha-box:hover {
  background: var(--dsp-fill);
}

.captcha-box img {
  width: 100%;
  height: 100%;
  object-fit: contain;
}

.captcha-loading {
  font-size: 12px;
  color: var(--dsp-text-muted);
}

.login-submit {
  width: 100%;
  height: 42px;
  margin-top: 8px;
  font-size: 14px;
  border-radius: 10px !important;
}

.login-footer {
  margin-top: 22px;
  padding-top: 14px;
  border-top: 0.5px solid var(--dsp-separator);
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: 12px;
  color: var(--dsp-text-muted);
}
</style>
