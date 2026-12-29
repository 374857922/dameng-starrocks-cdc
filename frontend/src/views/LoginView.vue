<template>
  <div class="login-page">
    <div class="login-topbar">
      <div class="login-brand-inline">
        <span class="login-mark">DS</span>
        <span>DataSyncPilot</span>
      </div>
      <el-button text size="small" @click="theme.toggle()">
        <el-icon style="margin-right: 4px">
          <Sunny v-if="theme.mode === 'dark'" />
          <Moon v-else />
        </el-icon>
        {{ theme.mode === 'dark' ? '浅色模式' : '炭黑模式' }}
      </el-button>
    </div>

    <div class="login-card dsp-card">
      <div class="login-head">
        <h1>控制台登录</h1>
        <p>企业级异构数据实时同步与批调度平台</p>
      </div>

      <el-form :model="form" label-position="top" size="large" @submit.prevent="handleLogin">
        <el-form-item label="用户名">
          <el-input
            v-model="form.username"
            placeholder="请输入管理员或运维账号"
            :prefix-icon="User"
            autocomplete="username"
          />
        </el-form-item>

        <el-form-item label="密码">
          <el-input
            v-model="form.password"
            type="password"
            placeholder="请输入登录密码"
            :prefix-icon="Lock"
            show-password
            autocomplete="current-password"
          />
        </el-form-item>

        <el-form-item label="安全验证码">
          <div class="captcha-row">
            <el-input
              v-model="form.captchaAnswer"
              placeholder="输入右侧算式结果"
              autocomplete="off"
            />
            <button
              type="button"
              class="captcha-box"
              title="点击刷新验证码"
              @click="loadCaptcha"
            >
              <img v-if="captchaDataUrl" :src="captchaDataUrl" alt="captcha" />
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
          登 录
        </el-button>
      </el-form>

      <div class="login-footer">
        <span>纯内网离线部署 · 无外部依赖</span>
        <span v-if="auth.health" class="tabular-nums">
          {{ auth.health.edition === 'core' ? 'CORE' : 'FULL' }}
        </span>
      </div>
    </div>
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
    ElMessage.warning('请填写用户名、密码和验证码');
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
  align-items: center;
  justify-content: center;
  padding: 24px;
  position: relative;
}

.login-topbar {
  position: fixed;
  top: 0;
  left: 0;
  right: 0;
  height: 56px;
  padding: 0 28px;
  display: flex;
  align-items: center;
  justify-content: space-between;
  border-bottom: 1px solid var(--dsp-border);
  background: var(--dsp-topbar-bg);
}

.login-brand-inline {
  display: flex;
  align-items: center;
  gap: 10px;
  font-weight: 600;
  color: var(--dsp-text);
}

.login-mark {
  width: 26px;
  height: 26px;
  border-radius: 6px;
  background: var(--dsp-accent);
  color: #ffffff;
  font-size: 12px;
  font-weight: 700;
  display: inline-flex;
  align-items: center;
  justify-content: center;
}

.login-card {
  width: 100%;
  max-width: 400px;
  padding: 32px 28px 24px;
}

.login-head {
  margin-bottom: 24px;
}

.login-head h1 {
  margin: 0;
  font-size: 20px;
  font-weight: 600;
  color: var(--dsp-text);
}

.login-head p {
  margin: 6px 0 0;
  font-size: 13px;
  color: var(--dsp-text-muted);
}

.captcha-row {
  display: flex;
  align-items: center;
  gap: 10px;
  width: 100%;
}

.captcha-box {
  height: 40px;
  width: 126px;
  flex-shrink: 0;
  border: 1px solid var(--dsp-border);
  border-radius: 6px;
  background: var(--dsp-surface-2);
  padding: 2px;
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  overflow: hidden;
  transition: border-color 0.16s var(--dsp-ease);
}

.captcha-box:hover {
  border-color: var(--dsp-border-hover);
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
  margin-top: 8px;
}

.login-footer {
  margin-top: 22px;
  padding-top: 14px;
  border-top: 1px solid var(--dsp-border);
  display: flex;
  justify-content: space-between;
  font-size: 12px;
  color: var(--dsp-text-muted);
}
</style>
