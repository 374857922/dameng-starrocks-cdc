<template>
  <div class="trend-card">
    <div class="trend-head">
      <span class="trend-title">{{ title }}</span>
      <span v-if="activePoint" class="trend-hover mono tabular-nums">
        {{ activePoint.label }} · <strong>{{ activePoint.value.toLocaleString() }}{{ unit }}</strong>
      </span>
      <span v-else-if="points.length > 0" class="trend-hover muted tabular-nums">
        最新 {{ points[points.length - 1].value.toLocaleString() }}{{ unit }} · 峰值 {{ maxVal.toLocaleString() }}{{ unit }}
      </span>
    </div>

    <div v-if="points.length === 0" class="trend-empty">暂无足够采样点</div>

    <svg v-else :viewBox="`0 0 ${W} ${H}`" class="trend-svg" preserveAspectRatio="none">
      <defs>
        <linearGradient :id="gradId" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" :stop-color="color" stop-opacity="0.26" />
          <stop offset="100%" :stop-color="color" stop-opacity="0.01" />
        </linearGradient>
      </defs>

      <!-- Horizontal gridlines -->
      <line
        v-for="(g, i) in gridLines"
        :key="i"
        :x1="PAD_L"
        :x2="W - PAD_R"
        :y1="g.y"
        :y2="g.y"
        stroke="var(--dsp-border)"
        stroke-dasharray="3 3"
        stroke-width="1"
      />
      <text
        v-for="(g, i) in gridLines"
        :key="`t-${i}`"
        :x="PAD_L - 6"
        :y="g.y + 3"
        text-anchor="end"
        fill="var(--dsp-text-muted)"
        font-size="10"
      >
        {{ formatCompact(g.val) }}
      </text>

      <!-- Area & line -->
      <path :d="areaPath" :fill="`url(#${gradId})`" />
      <polyline :points="linePoints" fill="none" :stroke="color" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" />

      <!-- Interactive points -->
      <g v-for="(p, idx) in coords" :key="idx">
        <circle
          :cx="p.x"
          :cy="p.y"
          :r="hoverIdx === idx ? 4.5 : 2.8"
          :fill="color"
          stroke="var(--dsp-surface)"
          stroke-width="1.5"
          style="cursor: pointer"
          @mouseenter="hoverIdx = idx"
          @mouseleave="hoverIdx = -1"
        />
      </g>

      <!-- X-axis start / end labels -->
      <text :x="PAD_L" :y="H - 4" fill="var(--dsp-text-muted)" font-size="10">{{ points[0]?.label }}</text>
      <text v-if="points.length > 1" :x="W - PAD_R" :y="H - 4" text-anchor="end" fill="var(--dsp-text-muted)" font-size="10">
        {{ points[points.length - 1]?.label }}
      </text>
    </svg>
  </div>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue';

export interface TrendPoint {
  label: string;
  value: number;
}

const props = withDefaults(
  defineProps<{
    title: string;
    points: TrendPoint[];
    unit?: string;
    color?: string;
    height?: number;
  }>(),
  { unit: '', color: 'var(--el-color-primary)', height: 150 }
);

const W = 520;
const H = computed(() => props.height);
const PAD_L = 44;
const PAD_R = 14;
const PAD_T = 12;
const PAD_B = 22;

const gradId = `dsp-trend-${Math.random().toString(36).slice(2, 9)}`;
const hoverIdx = ref(-1);

const maxVal = computed(() => {
  const m = Math.max(0, ...props.points.map((p) => Number(p.value) || 0));
  return m <= 0 ? 10 : m;
});

const coords = computed(() => {
  const n = props.points.length;
  if (n === 0) return [];
  const plotW = W - PAD_L - PAD_R;
  const plotH = H.value - PAD_T - PAD_B;
  return props.points.map((p, i) => {
    const x = n === 1 ? PAD_L + plotW / 2 : PAD_L + (i / (n - 1)) * plotW;
    const y = PAD_T + plotH - ((Number(p.value) || 0) / maxVal.value) * plotH;
    return { x, y };
  });
});

const linePoints = computed(() => coords.value.map((c) => `${c.x.toFixed(1)},${c.y.toFixed(1)}`).join(' '));

const areaPath = computed(() => {
  if (coords.value.length === 0) return '';
  const base = H.value - PAD_B;
  const first = coords.value[0];
  const last = coords.value[coords.value.length - 1];
  const segs = coords.value.map((c) => `L ${c.x.toFixed(1)} ${c.y.toFixed(1)}`).join(' ');
  return `M ${first.x.toFixed(1)} ${base} ${segs} L ${last.x.toFixed(1)} ${base} Z`;
});

const gridLines = computed(() => {
  const plotH = H.value - PAD_T - PAD_B;
  return [0, 0.5, 1].map((r) => ({
    y: PAD_T + plotH * (1 - r),
    val: Math.round(maxVal.value * r),
  }));
});

const activePoint = computed(() => (hoverIdx.value >= 0 ? props.points[hoverIdx.value] : null));

function formatCompact(v: number): string {
  if (v >= 1_000_000) return `${(v / 1_000_000).toFixed(1)}M`;
  if (v >= 1_000) return `${(v / 1_000).toFixed(1)}k`;
  return String(v);
}
</script>

<style scoped>
.trend-card {
  padding: 12px 14px;
  border-radius: var(--dsp-radius-sm);
  border: 1px solid var(--dsp-border);
  background: var(--dsp-surface);
}

.trend-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  margin-bottom: 8px;
  font-size: 12.5px;
}

.trend-title {
  font-weight: 600;
  color: var(--dsp-text);
}

.trend-hover {
  font-size: 11.5px;
  color: var(--dsp-text-secondary);
}

.trend-hover.muted {
  color: var(--dsp-text-muted);
}

.trend-svg {
  width: 100%;
  height: auto;
  display: block;
}

.trend-empty {
  height: 90px;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 12px;
  color: var(--dsp-text-muted);
}
</style>
