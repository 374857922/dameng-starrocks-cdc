import { badge, clear, el } from './dom-safe.js';

/**
 * 渲染顶栏多控制器 HA 状态徽章与备节点只读提示条（纯 textContent，零 innerHTML）。
 */
export function renderControllerHaStatus(health) {
    const pill = document.getElementById('ha-status-pill');
    const banner = document.getElementById('standby-readonly-banner');
    if (!pill || !health) return;

    const haEnabled = Boolean(health.haEnabled);
    const role = String(health.controllerRole || 'LEADER').toUpperCase();
    const nodeId = health.controllerNodeId || 'standalone';
    const epoch = health.controllerEpoch ?? 1;

    pill.classList.remove('hidden', 'status-pill-leader', 'status-pill-standby');
    if (!haEnabled) {
        pill.textContent = `单机控制器 (${nodeId})`;
        pill.classList.add('status-pill-leader');
        if (banner) banner.classList.add('hidden');
        return;
    }

    if (role === 'LEADER') {
        pill.textContent = `HA 主节点 LEADER · ${nodeId} · Epoch ${epoch}`;
        pill.classList.add('status-pill-leader');
        if (banner) banner.classList.add('hidden');
    } else {
        pill.textContent = `HA 备节点 STANDBY · ${nodeId}`;
        pill.classList.add('status-pill-standby');
        if (banner) {
            banner.textContent = `当前控制台节点（${nodeId}）处于 HA 备节点（STANDBY）状态，所有写操作将被拒绝（HTTP 503），请通过内网负载均衡访问当前主节点。`;
            banner.classList.remove('hidden');
        }
    }
}

/**
 * 打开 StarRocks 导入回执核对与过期 Epoch 清理运维弹窗（管理员专属）。
 */
export function openStarRocksLoadOpsModal(taskId, taskName, apiFn, showToastFn) {
    const modal = document.getElementById('starrocks-load-ops-modal');
    if (!modal) return;
    modal.dataset.taskId = taskId;

    const titleEl = document.getElementById('sr-load-ops-title');
    if (titleEl) titleEl.textContent = `StarRocks 导入回执与过期 Epoch 清理 · ${taskName || taskId}`;

    const prefixInput = document.getElementById('sr-load-label-prefix');
    const currentEpochInput = document.getElementById('sr-load-current-epoch');
    const staleEpochInput = document.getElementById('sr-load-stale-epoch');
    const confirmBox = document.getElementById('sr-load-confirm-stopped');
    const resultBox = document.getElementById('sr-load-ops-result');
    if (prefixInput) prefixInput.value = '';
    if (currentEpochInput) currentEpochInput.value = '';
    if (staleEpochInput) staleEpochInput.value = '';
    if (confirmBox) confirmBox.checked = false;
    if (resultBox) {
        clear(resultBox);
        resultBox.append(el('p', { className: 'muted', textContent: '点击“查询导入回执”从 StarRocks FE 拉取最近 100 条导入记录。' }));
    }

    const inspectBtn = document.getElementById('sr-load-inspect-btn');
    const cancelBtn = document.getElementById('sr-load-cancel-btn');

    if (inspectBtn) {
        inspectBtn.onclick = async () => {
            inspectBtn.disabled = true;
            clear(resultBox);
            resultBox.append(el('p', { textContent: '正在连接 StarRocks FE 执行 SHOW LOAD...' }));
            try {
                const payload = {};
                if (prefixInput?.value.trim()) payload.labelPrefix = prefixInput.value.trim();
                const cur = Number(currentEpochInput?.value);
                if (Number.isInteger(cur) && cur > 0) payload.currentEpoch = cur;
                const res = await apiFn(`/api/tasks/${encodeURIComponent(taskId)}/starrocks-loads/inspect`, {
                    method: 'POST',
                    body: JSON.stringify(payload)
                });
                renderInspectResult(resultBox, res);
            } catch (err) {
                clear(resultBox);
                resultBox.append(el('div', { className: 'alert-error', textContent: `查询失败: ${err.message}` }));
            } finally {
                inspectBtn.disabled = false;
            }
        };
    }

    if (cancelBtn) {
        cancelBtn.onclick = async () => {
            const staleEpoch = Number(staleEpochInput?.value);
            if (!Number.isInteger(staleEpoch) || staleEpoch <= 0) {
                showToastFn('请输入有效的过期 Epoch（正整数）');
                return;
            }
            if (!confirmBox?.checked) {
                showToastFn('请先勾选“确认旧实例已停止”');
                return;
            }
            if (!confirm(`确认向 StarRocks 执行 CANCEL LOAD 清理任务 ${taskName || taskId} 的 Epoch ${staleEpoch} 在途导入？`)) {
                return;
            }
            cancelBtn.disabled = true;
            try {
                const res = await apiFn(`/api/tasks/${encodeURIComponent(taskId)}/starrocks-loads/cancel-stale`, {
                    method: 'POST',
                    body: JSON.stringify({ staleEpoch, confirmStopped: true })
                });
                showToastFn(`已向库 ${res.database} 提交 Epoch ${res.staleEpoch} 清理指令`);
                clear(resultBox);
                resultBox.append(
                    el('div', { className: 'config-panel' },
                        el('strong', { textContent: '清理指令已执行' }),
                        el('p', { textContent: `SQL: ${res.sql}` })
                    )
                );
            } catch (err) {
                showToastFn(`清理失败: ${err.message}`);
            } finally {
                cancelBtn.disabled = false;
            }
        };
    }

    modal.classList.remove('hidden');
}

function renderInspectResult(container, res) {
    clear(container);
    const receipts = Array.isArray(res?.receipts) ? res.receipts : [];
    container.append(
        el('p', {
            className: 'muted',
            textContent: `库: ${res?.database || '-'} · 匹配前缀: ${res?.labelPrefix || '-'} · 共 ${receipts.length} 条记录`
        })
    );
    if (!receipts.length) {
        container.append(el('p', { textContent: '未查询到匹配的 StarRocks 导入记录。' }));
        return;
    }
    const tbody = el('tbody');
    for (const r of receipts) {
        const epochCell = el('td', {}, r.epoch != null ? `e${r.epoch}` : '-');
        if (r.stale) {
            epochCell.append(' ', badge('过期 Epoch', 'badge badge-danger'));
        }
        tbody.append(
            el('tr', {},
                el('td', {}, el('code', { textContent: r.label || '-' })),
                epochCell,
                el('td', { textContent: r.state || '-' }),
                el('td', { textContent: r.progress || '-' }),
                el('td', { textContent: r.createTime || '-' }),
                el('td', { textContent: r.errorMsg || '-' })
            )
        );
    }
    const table = el('div', { className: 'table-wrap' },
        el('table', { className: 'data-table' },
            el('thead', {},
                el('tr', {},
                    el('th', { textContent: '导入标签 (Label)' }),
                    el('th', { textContent: 'Epoch' }),
                    el('th', { textContent: '状态' }),
                    el('th', { textContent: '进度' }),
                    el('th', { textContent: '创建时间' }),
                    el('th', { textContent: '异常信息' })
                )
            ),
            tbody
        )
    );
    container.append(table);
}

window.DataSyncModules = {
    ...(window.DataSyncModules || {}),
    renderControllerHaStatus,
    openStarRocksLoadOpsModal
};
