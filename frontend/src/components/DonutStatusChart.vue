<template>
  <div class="donut-wrap">
    <div class="donut-svg-box">
      <svg viewBox="0 0 120 120" class="donut-svg">
        <circle cx="60" cy="60" r="44" fill="none" stroke="var(--dsp-border)" stroke-width="13" />
        <circle
          v-for="(seg, idx) in computedSegments"
          :key="idx"
          cx="60"
          cy="60"
          r="44"
          fill="none"
          :stroke="seg.color"
          stroke-width="13"
          :stroke-dasharray="`${seg.dash} ${circumference - seg.dash}`"
          :stroke-dashoffset="seg.offset"
          stroke-linecap="butt"
          transform="rotate(-90 60 60)"
          class="donut-seg"
          @mouseenter="hovered = idx"
          @mouseleave="hovered = -1"
        />
      </svg>
      <div class="donut-center">
        <strong class="tabular-nums">{{ hovered >= 0 ? items[hovered].value : total }}</strong>
        <span>{{ hovered >= 0 ? items[hovered].label : centerLabel }}</span>
      </div>
    </div>

    <div class="donut-legend">
      <div
        v-for="(item, idx) in items"
        :key="item.label"
        class="legend-row"
        :class="{ active: hovered === idx }"
        @mouseenter="hovered = idx"
        @mouseleave="hovered = -1"
      >
        <span class="legend-dot" :style="{ background: item.color }" />
        <span class="legend-label">{{ item.label }}</span>
        <strong class="legend-val tabular-nums">{{ item.value }}</strong>
        <span class="legend-pct tabular-nums">{{ total > 0 ? Math.round((item.value / total) * 100) : 0 }}%</span>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue';

export interface DonutItem {
  label: string;
  value: number;
  color: string;
}

const props = withDefaults(
  defineProps<{
    items: DonutItem[];
    centerLabel?: string;
  }>(),
  { centerLabel: '总计' }
);

const hovered = ref(-1);
const circumference = 2 * Math.PI * 44;

const total = computed(() => props.items.reduce((acc, x) => acc + Math.max(0, x.value || 0), 0));

const computedSegments = computed(() => {
  if (total.value <= 0) return [];
  let acc = 0;
  return props.items
    .filter((x) => x.value > 0)
    .map((x) => {
      const ratio = x.value / total.value;
      const dash = ratio * circumference;
      const offset = -acc;
      acc += dash;
      return { ...x, dash, offset };
    });
});
</script>

<style scoped>
.donut-wrap {
  display: flex;
  align-items: center;
  gap: 18px;
}

.donut-svg-box {
  position: relative;
  width: 112px;
  height: 112px;
  flex-shrink: 0;
}

.donut-svg {
  width: 100%;
  height: 100%;
}

.donut-seg {
  transition: stroke-width 0.16s var(--dsp-ease), opacity 0.16s var(--dsp-ease);
  cursor: pointer;
}

.donut-seg:hover {
  stroke-width: 15;
}

.donut-center {
  position: absolute;
  inset: 0;
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  pointer-events: none;
}

.donut-center strong {
  font-size: 20px;
  line-height: 1.1;
  color: var(--dsp-text);
}

.donut-center span {
  font-size: 11px;
  color: var(--dsp-text-muted);
  margin-top: 2px;
}

.donut-legend {
  flex: 1;
  min-width: 0;
  display: flex;
  flex-direction: column;
  gap: 7px;
}

.legend-row {
  display: flex;
  align-items: center;
  gap: 8px;
  font-size: 12.5px;
  padding: 2px 6px;
  border-radius: 5px;
  transition: background-color 0.14s var(--dsp-ease);
}

.legend-row.active {
  background: var(--dsp-surface-2);
}

.legend-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  flex-shrink: 0;
}

.legend-label {
  flex: 1;
  color: var(--dsp-text-secondary);
}

.legend-val {
  color: var(--dsp-text);
}

.legend-pct {
  width: 34px;
  text-align: right;
  font-size: 11.5px;
  color: var(--dsp-text-muted);
}
</style>
