/**
 * 多层弹窗动态层级管理器（原生 ES Module，零外部依赖）。
 *
 * <p>解决多个 {@code .modal} 共享固定 {@code z-index: 100} 时，DOM 位置靠后的旧弹窗遮挡新打开弹窗的问题：
 * <ul>
 *   <li>通过 {@link MutationObserver} 自动监听所有 {@code .modal} 的 {@code hidden} 类变化；
 *   <li>后打开的弹窗始终压入栈顶并分配严格递增的 {@code z-index}（1000, 1010, 1020...）；
 *   <li>关闭弹窗时自动出栈并恢复，按 {@code Escape} 仅关闭当前最顶层弹窗。
 * </ul>
 */
const BASE_Z_INDEX = 1000;
const STEP_Z_INDEX = 10;
const openStack = [];

function syncZIndices() {
    openStack.forEach((modal, idx) => {
        modal.style.zIndex = String(BASE_Z_INDEX + idx * STEP_Z_INDEX);
        modal.classList.toggle('modal-stacked-top', idx === openStack.length - 1);
    });
    document.body.classList.toggle('modal-open', openStack.length > 0);
}

export function bringToFront(modal) {
    if (!modal) return;
    const existingIdx = openStack.indexOf(modal);
    if (existingIdx >= 0) {
        openStack.splice(existingIdx, 1);
    }
    openStack.push(modal);
    syncZIndices();
}

export function removeFromStack(modal) {
    if (!modal) return;
    const existingIdx = openStack.indexOf(modal);
    if (existingIdx >= 0) {
        openStack.splice(existingIdx, 1);
    }
    modal.style.zIndex = '';
    modal.classList.remove('modal-stacked-top');
    syncZIndices();
}

function handleModalMutation(modal) {
    const isHidden = modal.classList.contains('hidden');
    // Ignore class changes caused by our own stack updates.
    const inStack = openStack.includes(modal);
    if (isHidden !== inStack) return;
    if (isHidden) {
        removeFromStack(modal);
    } else {
        bringToFront(modal);
    }
}

function initModalStack() {
    const modals = document.querySelectorAll('.modal');
    const observer = new MutationObserver(mutations => {
        for (const m of mutations) {
            if (m.type === 'attributes' && m.attributeName === 'class' && m.target instanceof HTMLElement) {
                handleModalMutation(m.target);
            }
        }
    });

    modals.forEach(modal => {
        observer.observe(modal, { attributes: true, attributeFilter: ['class'] });
        if (!modal.classList.contains('hidden')) {
            bringToFront(modal);
        }
    });

    // 按 Escape 时仅关闭栈顶最上层弹窗
    document.addEventListener('keydown', event => {
        if (event.key !== 'Escape' || openStack.length === 0) return;
        const top = openStack[openStack.length - 1];
        const closeBtn = top.querySelector('[data-action="close-modal"]');
        if (closeBtn instanceof HTMLElement) {
            closeBtn.click();
        } else {
            top.classList.add('hidden');
        }
    });
}

if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initModalStack);
} else {
    initModalStack();
}

window.DataSyncModules = {
    ...(window.DataSyncModules || {}),
    bringModalToFront: bringToFront,
    removeModalFromStack: removeFromStack
};
