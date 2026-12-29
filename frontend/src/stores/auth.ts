import { defineStore } from 'pinia';
import { computed, ref } from 'vue';
import { getAuthToken, setAuthToken } from '@/api/http';
import { HealthInfo, platformApi, UserProfile } from '@/api/platform';

export const useAuthStore = defineStore('auth', () => {
  const token = ref<string>(getAuthToken());
  const user = ref<UserProfile | null>(null);
  const health = ref<HealthInfo | null>(null);
  const initialized = ref(false);

  const isAuthenticated = computed(() => Boolean(token.value && user.value));
  const isAdmin = computed(() => user.value?.role?.toUpperCase() === 'ADMIN');
  const isStandby = computed(() => health.value?.controllerRole === 'STANDBY');

  async function refreshHealth() {
    try {
      health.value = await platformApi.health();
    } catch {
      // Keep previous health state if transient network hiccup occurs
    }
  }

  async function bootstrap() {
    await refreshHealth();
    if (!token.value) {
      user.value = null;
      initialized.value = true;
      return;
    }
    try {
      user.value = await platformApi.me();
    } catch {
      clearSession();
    } finally {
      initialized.value = true;
    }
  }

  async function login(payload: {
    username: string;
    password: string;
    captchaId: string;
    captchaAnswer: string;
  }) {
    const res = await platformApi.login(payload);
    token.value = res.token;
    setAuthToken(res.token);
    user.value = {
      username: res.username,
      displayName: res.displayName,
      role: res.role,
    };
    initialized.value = true;
    await refreshHealth();
  }

  async function logout() {
    try {
      if (token.value) {
        await platformApi.logout();
      }
    } catch {
      // Ignore logout network failures
    } finally {
      clearSession();
    }
  }

  function clearSession() {
    token.value = '';
    user.value = null;
    setAuthToken('');
  }

  return {
    token,
    user,
    health,
    initialized,
    isAuthenticated,
    isAdmin,
    isStandby,
    refreshHealth,
    bootstrap,
    login,
    logout,
    clearSession,
  };
});
