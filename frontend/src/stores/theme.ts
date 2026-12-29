import { defineStore } from 'pinia';
import { ref } from 'vue';

export type ThemeMode = 'dark' | 'light';

const THEME_KEY = 'dsp_theme_mode';

export const useThemeStore = defineStore('theme', () => {
  const saved = localStorage.getItem(THEME_KEY);
  const mode = ref<ThemeMode>(saved === 'light' ? 'light' : 'dark');

  function apply(next: ThemeMode) {
    mode.value = next;
    localStorage.setItem(THEME_KEY, next);
    const root = document.documentElement;
    if (next === 'dark') {
      root.classList.add('dark');
      root.setAttribute('data-theme', 'dark');
    } else {
      root.classList.remove('dark');
      root.setAttribute('data-theme', 'light');
    }
  }

  function toggle() {
    apply(mode.value === 'dark' ? 'light' : 'dark');
  }

  apply(mode.value);

  return { mode, apply, toggle };
});
