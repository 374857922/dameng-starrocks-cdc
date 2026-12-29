import { createRouter, createWebHistory } from 'vue-router';
import { useAuthStore } from '@/stores/auth';
import ConsoleLayout from '@/layouts/ConsoleLayout.vue';

const router = createRouter({
  history: createWebHistory(),
  routes: [
    {
      path: '/login',
      name: 'login',
      component: () => import('@/views/LoginView.vue'),
      meta: { public: true, title: '登录' },
    },
    {
      path: '/',
      component: ConsoleLayout,
      redirect: '/dashboard',
      children: [
        {
          path: 'dashboard',
          name: 'dashboard',
          component: () => import('@/views/DashboardView.vue'),
          meta: { title: '平台概览' },
        },
        {
          path: 'datasources',
          name: 'datasources',
          component: () => import('@/views/DataSourcesView.vue'),
          meta: { title: '数据源与 CDC 体检' },
        },
        {
          path: 'tasks',
          name: 'tasks',
          component: () => import('@/views/TasksView.vue'),
          meta: { title: '同步任务配置' },
        },
        {
          path: 'tidb-mirror',
          name: 'tidb-mirror',
          component: () => import('@/views/TiDbMirrorView.vue'),
          meta: { title: 'TiDB 跨库增量同步' },
        },
        {
          path: 'non-cdc',
          name: 'non-cdc',
          component: () => import('@/views/NonCdcView.vue'),
          meta: { title: '离线与定时同步' },
        },
        {
          path: 'monitor',
          name: 'monitor',
          component: () => import('@/views/MonitorView.vue'),
          meta: { title: '实时日志与数据核验' },
        },
        {
          path: 'security',
          name: 'security',
          component: () => import('@/views/SecurityView.vue'),
          meta: { title: '账号与安全审计' },
        },
      ],
    },
    {
      path: '/:pathMatch(.*)*',
      redirect: '/dashboard',
    },
  ],
});

router.beforeEach(async (to) => {
  const auth = useAuthStore();
  if (!auth.initialized) {
    await auth.bootstrap();
  }
  if (!to.meta.public && !auth.isAuthenticated) {
    return { name: 'login', query: { redirect: to.fullPath } };
  }
  if (to.name === 'login' && auth.isAuthenticated) {
    return { name: 'dashboard' };
  }
  return true;
});

export default router;
