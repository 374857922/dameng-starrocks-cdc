import { defineStore } from 'pinia';
import { ref } from 'vue';

export interface AiPendingDraft {
  type: 'CREATE_CDC_TASK' | 'CREATE_JDBC_BATCH' | 'CREATE_TIDB_MIRROR' | 'RUN_PARITY_CHECK';
  draft: Record<string, any>;
}

export const useAiCopilotStore = defineStore('ai-copilot', () => {
  const drawerOpen = ref(false);
  const contextSourceId = ref('');
  const contextTaskId = ref('');
  const pendingPrompt = ref('');
  const pendingDraft = ref<AiPendingDraft | null>(null);

  function openDrawer(opts?: { sourceId?: string; taskId?: string; prompt?: string }) {
    if (opts?.sourceId !== undefined) contextSourceId.value = opts.sourceId;
    if (opts?.taskId !== undefined) contextTaskId.value = opts.taskId;
    if (opts?.prompt) pendingPrompt.value = opts.prompt;
    drawerOpen.value = true;
  }

  function consumePrompt(): string {
    const p = pendingPrompt.value;
    pendingPrompt.value = '';
    return p;
  }

  function setPendingDraft(draft: AiPendingDraft) {
    pendingDraft.value = draft;
  }

  function consumeDraft(type: AiPendingDraft['type']): Record<string, any> | null {
    if (pendingDraft.value?.type !== type) return null;
    const d = pendingDraft.value.draft;
    pendingDraft.value = null;
    return d;
  }

  return {
    drawerOpen,
    contextSourceId,
    contextTaskId,
    pendingPrompt,
    pendingDraft,
    openDrawer,
    consumePrompt,
    setPendingDraft,
    consumeDraft,
  };
});
