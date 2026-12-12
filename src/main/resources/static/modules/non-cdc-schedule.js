import { clear, el } from './dom-safe.js';

const OVERVIEW_PATH = '/api/schedules/non-cdc';
const CRON_PREVIEW_PATH = '/api/schedules/cron-preview';
const BATCH_CREATE_PATH = '/api/schedules/non-cdc/batch-create';
const BULK_ACTION_PATH = '/api/schedules/non-cdc/bulk-action';

function authHeaders() {
    const token = sessionStorage.getItem('cdc_token') || localStorage.getItem('cdc_token') || '';
    return {
        'Content-Type': 'application/json',
        ...(token ? { Authorization: `Bearer ${token}` } : {})
    };
}

async function reqJson(url, options = {}) {
    const resp = await fetch(url, { ...options, headers: { ...authHeaders(), ...(options.headers || {}) } });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
        throw new Error(data.error || `HTTP ${resp.status}`);
    }
    return data;
}

async function refreshOverview() {
    const box = document.getElementById('non-cdc-overview-summary');
    if (!box) return;
    try {
        const data = await reqJson(OVERVIEW_PATH);
        const nextStr = data.nextFireAt ? new Date(data.nextFireAt).toLocaleString() : '无待触发计划';
        box.textContent =
            `非 CDC 定时任务总览：共 ${data.total} 项（已启用 ${data.enabled} · 运行中 ${data.running} · 异常 ${data.failed}） · 最近触发：${nextStr}`;
    } catch {
        // ignore before admin login
    }
}

async function previewCronExpression(expression) {
    const out = document.getElementById('jb-cron-preview-output');
    if (!out) return;
    const expr = (expression || '').trim();
    if (!expr) {
        clear(out);
        out.classList.add('hidden');
        return;
    }
    out.classList.remove('hidden');
    clear(out);
    out.append(el('p', { className: 'muted', textContent: '正在校验 Cron 表达式...' }));
    try {
        const res = await reqJson(CRON_PREVIEW_PATH, {
            method: 'POST',
            body: JSON.stringify({ expression: expr, count: 5 })
        });
        clear(out);
        out.append(
            el('strong', { textContent: `Cron 有效（${res.expression}，按 UTC 计算）：未来 5 次触发时间` }),
            el(
                'ul',
                { style: 'margin: 6px 0 0 18px; padding: 0; font-size: 12.5px;' },
                ...(res.nextLocalTimes || []).map((local, i) =>
                    el('li', { textContent: `${local}  /  ${res.nextUtcTimes?.[i] || ''}` })
                )
            )
        );
    } catch (err) {
        clear(out);
        out.append(el('div', { className: 'alert-error', textContent: `Cron 校验失败: ${err.message}` }));
    }
}

function initNonCdcScheduleCenter() {
    document.querySelectorAll('[data-cron-preset]').forEach(btn => {
        btn.addEventListener('click', () => {
            const cronInput = document.getElementById('jb-cron');
            if (cronInput) {
                cronInput.value = btn.dataset.cronPreset || '';
                previewCronExpression(cronInput.value);
            }
        });
    });

    const cronPreviewBtn = document.getElementById('jb-cron-preview-btn');
    cronPreviewBtn?.addEventListener('click', () => {
        const cronInput = document.getElementById('jb-cron');
        previewCronExpression(cronInput?.value || '');
    });

    const refreshOverviewBtn = document.getElementById('non-cdc-overview-refresh');
    refreshOverviewBtn?.addEventListener('click', () => refreshOverview());

    const bindBulk = (btnId, action, confirmMsg) => {
        const btn = document.getElementById(btnId);
        if (!btn) return;
        btn.addEventListener('click', async () => {
            if (!confirm(confirmMsg)) return;
            btn.disabled = true;
            try {
                const res = await reqJson(BULK_ACTION_PATH, {
                    method: 'POST',
                    body: JSON.stringify({ action })
                });
                const status = document.getElementById('jb-message');
                if (status) status.textContent = `维护操作完成：影响 ${res.affected} 项，跳过 ${res.skipped} 项。`;
                await refreshOverview();
                document.getElementById('jb-refresh')?.click();
            } catch (err) {
                const status = document.getElementById('jb-message');
                if (status) status.textContent = `维护操作失败: ${err.message}`;
            } finally {
                btn.disabled = false;
            }
        });
    };
    bindBulk('non-cdc-pause-all', 'pause-all', '确认进入维护窗口并暂停全部非 CDC 定时同步任务？');
    bindBulk('non-cdc-resume-all', 'resume-all', '确认恢复全部已配置周期且无故障的非 CDC 定时同步任务？');

    const bulkBtn = document.getElementById('jb-bulk-create-btn');
    bulkBtn?.addEventListener('click', async () => {
        const rawTables = (document.getElementById('jb-bulk-tables')?.value || '')
            .split(/[\r\n,]+/)
            .map(s => s.trim())
            .filter(Boolean);
        if (!rawTables.length) {
            const status = document.getElementById('jb-message');
            if (status) status.textContent = '请在批量源表框中填写至少一张源表（每行一张）。';
            return;
        }
        bulkBtn.disabled = true;
        try {
            const payload = {
                namePrefix: document.getElementById('jb-name')?.value.trim() || '批量定时同步',
                sourceId: document.getElementById('jb-source')?.value || '',
                targetId: document.getElementById('jb-target')?.value || '',
                sourceTables: rawTables,
                targetPrefix: document.getElementById('jb-bulk-prefix')?.value.trim() || '',
                lowerCaseTableName: Boolean(document.getElementById('jb-bulk-lower')?.checked),
                targetNamespace: document.getElementById('jb-namespace')?.value.trim() || null,
                mode: document.getElementById('jb-mode')?.value || 'FULL',
                timeColumn: document.getElementById('jb-time')?.value.trim() || null,
                intervalMinutes: document.getElementById('jb-cron')?.value.trim()
                    ? 0
                    : Number(document.getElementById('jb-interval')?.value || 0),
                cron: document.getElementById('jb-cron')?.value.trim() || null,
                batchSize: Number(document.getElementById('jb-size')?.value || 500),
                lookbackMinutes: Number(document.getElementById('jb-lookback')?.value || 0),
                autoCreate: Boolean(document.getElementById('jb-auto-create')?.checked),
                starStreamLoad: Boolean(document.getElementById('jb-stream-load')?.checked),
                maxRetries: Number(document.getElementById('jb-retries')?.value || 0),
                pageDelayMs: Number(document.getElementById('jb-page-delay')?.value || 0),
                startEnabled: Boolean(document.getElementById('jb-bulk-start')?.checked)
            };
            const res = await reqJson(BATCH_CREATE_PATH, {
                method: 'POST',
                body: JSON.stringify(payload)
            });
            const status = document.getElementById('jb-message');
            if (status) status.textContent = `批量创建成功：已生成 ${res.created} 个非 CDC 定时同步任务。`;
            await refreshOverview();
            document.getElementById('jb-refresh')?.click();
        } catch (err) {
            const status = document.getElementById('jb-message');
            if (status) status.textContent = `批量创建失败: ${err.message}`;
        } finally {
            bulkBtn.disabled = false;
        }
    });

    const navBtn = document.querySelector('[data-tab="jdbc-batch"]');
    navBtn?.addEventListener('click', () => refreshOverview());
}

if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initNonCdcScheduleCenter);
} else {
    initNonCdcScheduleCenter();
}
