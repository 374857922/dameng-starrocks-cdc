import { readWorkbookAsBase64, downloadBase64Workbook } from './tidb-workbook.js';
import { taskControls } from './task-controls.js';
import { badge, clear, el } from './dom-safe.js';

const FIXED_TIME_COLUMN = 'sync_update_time';
function byId(id) {
    return document.getElementById(id);
}

function formatEpochMillis(value) {
    if (value === null || value === undefined || value === '') return '-';
    const num = Number(value);
    if (!Number.isFinite(num) || num <= 0) return '-';
    const date = new Date(num);
    if (Number.isNaN(date.getTime())) return '-';
    return date.toLocaleString();
}

function formatNumber(value) {
    if (value === null || value === undefined || value === '') return '-';
    const num = Number(value);
    return Number.isFinite(num) ? num.toLocaleString() : String(value);
}

function parseTablesInput(raw) {
    const tokens = String(raw || '')
        .split(/[\r\n,，;；\s]+/)
        .map(s => s.trim())
        .filter(Boolean);
    const seen = new Set();
    const tables = [];
    for (const item of tokens) {
        if (!seen.has(item)) {
            seen.add(item);
            tables.push(item);
        }
    }
    return tables;
}

function formatListOrMap(value) {
    if (value === null || value === undefined) return [];
    if (Array.isArray(value)) {
        return value.map(item => {
            if (item && typeof item === 'object') {
                const src = item.source ?? item.sourceColumn ?? item.from ?? item.name ?? '';
                const dst = item.target ?? item.targetColumn ?? item.to ?? '';
                if (src && dst) return `${src} -> ${dst}`;
                return JSON.stringify(item);
            }
            return String(item);
        });
    }
    if (typeof value === 'object') {
        return Object.entries(value).map(([k, v]) => `${k} -> ${v}`);
    }
    return [String(value)];
}

function statusBadgeClass(status) {
    const normalized = String(status || '').trim().toLowerCase();
    if (!normalized) return 'badge';
    if (normalized.includes('fail') || normalized.includes('error') || normalized.includes('失败') || normalized.includes('异常')) {
        return 'badge badge-danger';
    }
    if (normalized.includes('pause') || normalized.includes('stop') || normalized.includes('interrupt') || normalized.includes('暂停') || normalized.includes('停止') || normalized.includes('中断') || normalized.includes('warn') || normalized.includes('告警')) {
        return 'badge badge-warning';
    }
    if (normalized.includes('run') || normalized.includes('ok') || normalized.includes('success') || normalized.includes('ready') || normalized.includes('运行') || normalized.includes('成功') || normalized.includes('正常') || normalized.includes('完成')) {
        return 'badge badge-success';
    }
    return 'badge badge-info';
}

export function createTiDbMirrorController({ getState, api, showToast }) {
    let bound = false;
    let workbookBase64 = '';
    let workbookFileName = '';
    let previewFingerprint = '';
    let sourceVersion;
    let busy = false;
    let reading;
    let revision = 0;
    const cards = new Map();
    const { load, reset: resetRequests, lock, perform } = taskControls({
        getState, api, path: '/api/tidb-mirror/tasks', render: renderTasks
    });

    function isActive(user, token) {
        const current = getState();
        return current.user === user && current.token === token && user?.role === 'ADMIN';
    }

    function getTiDbDataSources() {
        const list = getState().dataSources || [];
        return list.filter(ds => String(ds?.type || '').toLowerCase() === 'tidb');
    }

    function findDataSourceLabel(sourceId) {
        const list = getState().dataSources || [];
        const matched = list.find(ds => String(ds.id) === String(sourceId));
        if (!matched) return `数据源 #${sourceId ?? '-'}`;
        const dbPart = matched.databaseName ? ` (${matched.databaseName})` : '';
        return `${matched.name || 'TiDB'}${dbPart}`;
    }

    function setMessage(text, isError = false) {
        const node = byId('tm-message');
        if (!node) return;
        node.textContent = text || '';
        node.classList.toggle('tm-msg-error', Boolean(isError));
    }

    function syncDeleteModeWarning() {
        const mode = byId('tm-delete-mode')?.value || 'REPORT';
        const box = byId('tm-delete-confirm-box');
        if (box) {
            box.classList.toggle('hidden', mode !== 'DELETE');
        }
        if (mode !== 'DELETE') {
            const check = byId('tm-delete-confirm');
            if (check) check.checked = false;
        }
        updateCreateButtonState();
    }

    function readRawPayload() {
        const sourceVal = byId('tm-source')?.value ?? '';
        const sources = getTiDbDataSources();
        const matched = sources.find(ds => String(ds.id) === String(sourceVal));
        const sourceId = matched ? String(matched.id) : String(sourceVal);
        const targetDatabase = (byId('tm-target-db')?.value || '').trim();
        const tables = parseTablesInput(byId('tm-tables')?.value || '');
        const intervalSeconds = Number(byId('tm-interval')?.value || 30);
        const pageSize = Number(byId('tm-page-size')?.value || 2000);
        const delaySeconds = Number(byId('tm-delay')?.value || 10);
        const lookbackSeconds = Number(byId('tm-lookback')?.value || 120);
        const deleteMode = byId('tm-delete-mode')?.value === 'DELETE' ? 'DELETE' : 'REPORT';
        const constants = Object.create(null);
        for (const line of (byId('tm-constants')?.value || '').split(/\r?\n/)) {
            if (!line.trim()) continue;
            const m = line.trim().match(/^([A-Za-z_]\w*)\.([A-Za-z_]\w*)=(.*)$/);
            if (!m) throw new Error('固定值请按 源表.目标列=字符串 填写');
            const group = constants[m[1]] ??= Object.create(null);
            if (m[2] in group) throw new Error('固定值目标列重复');
            group[m[2]] = m[3];
        }
        return {
            constants,
            sourceId,
            targetDatabase,
            tables,
            intervalSeconds,
            pageSize,
            delaySeconds,
            lookbackSeconds,
            deleteMode,
            workbook: workbookBase64 || ''
        };
    }

    function payloadFingerprint(payload) {
        // File changes always invalidate the preview. Avoid copying megabytes on each edit.
        return JSON.stringify({ ...payload, workbook: revision, sourceVersion });
    }

    function validatePayload(payload, { requireDeleteConfirm = false, requireTargetDb = true } = {}) {
        if (payload.sourceId === '' || payload.sourceId === null || payload.sourceId === undefined) {
            throw new Error('请先选择 TiDB 源数据源');
        }
        if (requireTargetDb && !payload.targetDatabase) {
            throw new Error('请填写目标库名（targetDatabase）');
        }
        if (!payload.tables.length) {
            throw new Error('请至少填写一张表名（不带库名）');
        }
        if (payload.tables.length > 100) {
            throw new Error('单次最多填写 100 张表');
        }
        const dotted = payload.tables.find(t => t.includes('.'));
        if (dotted) {
            throw new Error(`表名请不要带库名前缀：${dotted}`);
        }
        if (!Number.isInteger(payload.intervalSeconds) || payload.intervalSeconds < 5 || payload.intervalSeconds > 86400) {
            throw new Error('轮询间隔需为 5 到 86400 之间的整数');
        }
        if (!Number.isInteger(payload.pageSize) || payload.pageSize < 1 || payload.pageSize > 10000) {
            throw new Error('分页大小需为 1 到 10000 之间的整数');
        }
        if (!Number.isInteger(payload.delaySeconds) || payload.delaySeconds < 0 || payload.delaySeconds > 3600) {
            throw new Error('安全延迟需为 0 到 3600 之间的整数');
        }
        if (!Number.isInteger(payload.lookbackSeconds) || payload.lookbackSeconds < 1 || payload.lookbackSeconds > 86400) {
            throw new Error('回看窗口需为 1 到 86400 之间的整数');
        }
        if (requireDeleteConfirm && payload.deleteMode === 'DELETE') {
            if (!byId('tm-delete-confirm')?.checked) {
                throw new Error('启用 DELETE 删除模式前，请先勾选确认：目标表独占、两轮复核、删除阈值 10% 且最多 1000 行');
            }
        }
    }

    function updateCreateButtonState() {
        const createBtn = byId('tm-create-btn');
        if (!createBtn) return;
        let current;
        try { current = readRawPayload(); } catch { createBtn.disabled = true; return; }
        const previewMatches = Boolean(previewFingerprint) && previewFingerprint === payloadFingerprint(current);
        const deleteConfirmed = current.deleteMode !== 'DELETE' || Boolean(byId('tm-delete-confirm')?.checked);
        createBtn.disabled = busy || !!reading || !previewMatches || !deleteConfirmed;
    }

    function invalidatePreview() {
        revision++;
        previewFingerprint = '';
        const box = byId('tm-preview-box');
        if (box) {
            clear(box);
            box.classList.add('hidden');
        }
        updateCreateButtonState();
    }

    function setActionButtonsDisabled(disabled) {
        busy = disabled;
        for (const id of ['tm-ddl-btn', 'tm-export-btn', 'tm-preview-btn', 'tm-refresh-btn']) {
            const btn = byId(id);
            if (btn) btn.disabled = disabled || !!reading;
        }
        updateCreateButtonState();
    }

    function renderSourceOptions() {
        const select = byId('tm-source');
        const hint = byId('tm-source-db-hint');
        if (!select) return;
        const prev = select.value;
        const tidbSources = getTiDbDataSources();
        const selected = tidbSources.find(ds => String(ds.id) === prev) || tidbSources[0];
        const version = selected && JSON.stringify([selected.id, selected.host, selected.port, selected.databaseName, selected.updatedAt]);
        if (sourceVersion !== version) {
            sourceVersion = version;
            invalidatePreview();
        }
        clear(select);
        if (!tidbSources.length) {
            select.append(el('option', { value: '' }, '暂无可用 TiDB 数据源（请先在数据源管理中配置）'));
            if (hint) hint.textContent = '未检测到类型为 tidb 的数据源';
            return;
        }
        tidbSources.forEach(ds => {
            const dbLabel = ds.databaseName ? ` | 源库: ${ds.databaseName}` : '';
            const addrLabel = ds.host ? ` (${ds.host}${ds.port ? ':' + ds.port : ''})` : '';
            select.append(el('option', { value: String(ds.id) }, `${ds.name || 'TiDB'}${dbLabel}${addrLabel}`));
        });
        if (prev && tidbSources.some(ds => String(ds.id) === String(prev))) {
            select.value = prev;
        }
        updateSourceDbHint();
    }

    function updateSourceDbHint() {
        const select = byId('tm-source');
        const hint = byId('tm-source-db-hint');
        if (!select || !hint) return;
        const matched = getTiDbDataSources().find(ds => String(ds.id) === String(select.value));
        if (!matched) {
            hint.textContent = '';
            return;
        }
        const dbName = matched.databaseName || '(未设置默认库名)';
        hint.textContent = `当前源库：${dbName} ｜ 固定增量时间列：${FIXED_TIME_COLUMN}`;
    }

    function updateWorkbookStatus() {
        const label = byId('tm-workbook-status');
        const clearBtn = byId('tm-workbook-clear');
        if (label) {
            label.textContent = workbookBase64
                ? `已加载映射表：${workbookFileName}`
                : '未上传映射表（将按同名映射生成）';
        }
        if (clearBtn) {
            clearBtn.classList.toggle('hidden', !workbookBase64);
        }
    }

    function renderDdlOutput(sqlText) {
        const box = byId('tm-ddl-box');
        if (!box) return;
        clear(box);
        const content = String(sqlText || '').trim();
        if (!content) {
            box.classList.add('hidden');
            return;
        }
        box.classList.remove('hidden');
        const copyBtn = el('button', {
            type: 'button',
            className: 'btn btn-outline btn-sm',
            onClick: async () => {
                try {
                    await navigator.clipboard.writeText(content);
                    showToast('加列 DDL 已复制到剪贴板');
                } catch {
                    showToast('复制失败，请手动选中复制');
                }
            }
        }, '复制 DDL');
        box.append(
            el('div', { className: 'tm-panel-head' },
                el('div', {},
                    el('strong', {}, `加列 DDL 预览（固定列 ${FIXED_TIME_COLUMN}，仅预览不自动执行）`)
                ),
                copyBtn
            ),
            el('pre', { className: 'code-box' }, content)
        );
    }

    function renderPreviewList(items) {
        const box = byId('tm-preview-box');
        if (!box) return;
        clear(box);
        if (!items.length) {
            box.classList.add('hidden');
            return;
        }
        box.classList.remove('hidden');
        box.append(
            el('div', { className: 'tm-panel-head' },
                el('strong', {}, `预检结果（共 ${items.length} 张表，核对无误后可点击「创建任务（默认暂停）」）`),
                badge(`时间列: ${FIXED_TIME_COLUMN}`, 'badge badge-info')
            )
        );
        items.forEach((item, idx) => {
            const cols = formatListOrMap(item.columns);
            const colSummary = cols.length ? cols.join(', ') : '-';
            const sqlText = String(item.sql || '').trim();
            const card = el('div', { className: 'tm-preview-item' },
                el('div', { className: 'tm-preview-item-head' },
                    el('strong', {}, `${idx + 1}. ${item.table || '-'} → ${item.target || '-'}`),
                    badge(`${cols.length} 列`, 'badge')
                ),
                el('div', { className: 'tm-meta-line' }, `列映射：${colSummary}`),
                sqlText
                    ? el('details', { className: 'tm-details' },
                        el('summary', {}, '查看生成 SQL'),
                        el('pre', { className: 'code-box' }, sqlText)
                    )
                    : el('div', { className: 'tm-meta-line' }, 'SQL：无')
            );
            box.append(card);
        });
    }

    async function runTaskAction(task, action, confirmMessage) {
        if (confirmMessage && !window.confirm(confirmMessage)) {
            return;
        }
        const { user, token } = getState();
        try {
            setMessage(`正在对任务 #${task.id} 执行 ${action}...`);
            await api(`/api/tidb-mirror/tasks/${encodeURIComponent(task.id)}/${action}`, {
                method: 'POST',
                body: JSON.stringify({})
            });
            if (!isActive(user, token)) return;
            const labels = {
                run: '已触发手动执行一次',
                pause: '已暂停定时调度',
                resume: '已启动定时调度',
                delete: '已删除任务（目标表数据未受影响）',
                audit: '已触发对账检查',
                repair: '已触发全量修复写入'
            };
            const msg = `任务 #${task.id} ${labels[action] || '操作成功'}`;
            setMessage(msg);
            showToast(msg);
            await load(true);
        } catch (error) {
            if (!isActive(user, token)) return;
            setMessage(error.message, true);
            showToast(error.message);
        }
    }

    function taskButtons(task) {
        const group = el('div', { className: 'tm-task-actions' });
        const name = task.row?.table + ' → ' + task.row?.target;
        const actions = [
            ['run', '手动执行一次'],
            task.enabled ? ['pause', '暂停定时'] : ['resume', '启动定时'],
            ['audit', '只对账'],
            ['repair', '全量修复写入', '确认对 ' + name + ' 全量修复写入吗？'],
            ['delete', '删除任务', '确认删除 ' + name + ' 的任务配置吗？目标数据将保留。']
        ];
        for (const [action, label, question] of actions) {
            const button = el('button', {
                type: 'button',
                className: 'btn btn-sm ' + ({resume:'btn-primary', delete:'btn-danger'}[action] || 'btn-outline'),
                disabled: (task.status === 'RUNNING' && action !== 'pause') || (action === 'delete' && task.enabled),
                onClick: () => perform(task.id, group, () => runTaskAction(task, action, question))
            }, label);
            lock(task.id, button);
            group.append(button);
        }
        return group;
    }

    function renderTasks(tasks) {
        const host = byId('tm-list');
        if (!host) return;
        const openDetails = new Set(
            Array.from(host.querySelectorAll('details[open][data-tm-detail]'))
                .map(node => node.getAttribute('data-tm-detail'))
        );
        if (!Array.isArray(tasks) || !tasks.length) {
            if (!cards.size && host.querySelector('.tm-empty')) return;
            cards.clear();
            clear(host);
            host.append(el('p', { className: 'tm-empty' }, '暂无 TiDB 跨库同步任务'));
            return;
        }
        host.querySelector('.tm-empty')?.remove();
        const ids = new Set(tasks.map(task => task.id));
        for (const [id, card] of cards) {
            if (!ids.has(id)) {
                card.node.remove();
                cards.delete(id);
            }
        }
        tasks.forEach(task => {
            const signature = JSON.stringify([task, findDataSourceLabel(task.config?.sourceId)]);
            const old = cards.get(task.id);
            if (old?.signature === signature) return;
            const cfg = task.config || {};
            const row = task.row || {};
            const enabled = Boolean(task.enabled);
            const rawStatus = task.status === null || task.status === undefined || task.status === ''
                ? '-'
                : String(task.status);
            const keys = formatListOrMap(row.keys);
            const columns = formatListOrMap(row.columns);

            const titleLine = el('div', { className: 'tm-task-head' },
                el('div', { className: 'tm-task-title' },
                    el('strong', {}, `#${task.id ?? '-'} ${row.table || '-'} → ${row.target || '-'}`),
                    badge(rawStatus, statusBadgeClass(rawStatus)),
                    badge(enabled ? '定时已启用' : '定时已暂停', enabled ? 'badge badge-success' : 'badge badge-warning'),
                    badge(`删除模式: ${cfg.deleteMode || 'REPORT'}`, cfg.deleteMode === 'DELETE' ? 'badge badge-danger' : 'badge')
                ),
                taskButtons(task)
            );

            const metricsLine = el('div', { className: 'tm-metrics-grid' },
                el('div', { className: 'tm-metric' }, el('span', {}, '水位 (watermark)'), el('strong', {}, task.watermark ?? '-')),
                el('div', { className: 'tm-metric' }, el('span', {}, '扫描 (scanned)'), el('strong', {}, formatNumber(task.scanned))),
                el('div', { className: 'tm-metric' }, el('span', {}, '写入影响 (affected)'), el('strong', {}, formatNumber(task.affected))),
                el('div', { className: 'tm-metric' }, el('span', {}, '目标多余行'), el('strong', {}, formatNumber(task.missing))),
                el('div', { className: 'tm-metric' }, el('span', {}, '最近对账缺行或值不同'), el('strong', {}, task.drift >= 0 ? formatNumber(task.drift) : '未对账')),
                el('div', { className: 'tm-metric' }, el('span', {}, '上次完成'), el('strong', {}, formatEpochMillis(task.finished))),
                el('div', { className: 'tm-metric' }, el('span', {}, '下次调度 (nextRun)'), el('strong', {}, formatEpochMillis(task.nextRun)))
            );

            const configLine = el('div', { className: 'tm-meta-line' },
                `数据源：${findDataSourceLabel(cfg.sourceId)} ｜ 间隔：${cfg.intervalSeconds ?? '-'}s ｜ 分页：${cfg.pageSize ?? '-'} ｜ 延迟：${cfg.delaySeconds ?? '-'}s ｜ 回看：${cfg.lookbackSeconds ?? '-'}s ｜ 固定时间列：${FIXED_TIME_COLUMN}`
            );

            const keysLine = el('div', { className: 'tm-meta-line' },
                `主键/唯一键：${keys.length ? keys.join(', ') : '-'}`
            );

            const children = [titleLine, metricsLine, configLine, keysLine];
            const history = task.history || [];
            if (history.length) {
                const histKey = `${task.id}:history`;
                const info = el('details', {
                    className: 'tm-details',
                    'data-tm-detail': histKey,
                    open: openDetails.has(histKey)
                }, el('summary', {}, '最近执行记录（' + history.length + '）'));
                for (const h of history) {
                    info.append(el('div', { className: 'tm-meta-line' },
                        [formatEpochMillis(h.finished), h.operation, h.status, '扫描 ' + h.scanned, '影响 ' + h.affected, '删除 ' + h.deleted, h.error].filter(Boolean).join('  ')));
                }
                children.push(info);
            }
            if (Object.keys(task.constants || {}).length) children.push(el('div', { className: 'tm-meta-line' }, '固定值 ' + JSON.stringify(task.constants)));

            if (columns.length) {
                const colKey = `${task.id}:columns`;
                children.push(
                    el('details', {
                        className: 'tm-details',
                        'data-tm-detail': colKey,
                        open: openDetails.has(colKey)
                    },
                        el('summary', {}, `列映射明细（${columns.length} 列）`),
                        el('div', { className: 'tm-columns-wrap' }, columns.join(', '))
                    )
                );
            }

            if (task.error) {
                children.push(
                    el('div', { className: 'tm-task-error' }, `最近错误：${String(task.error)}`)
                );
            }

            const node = el('div', { className: 'tm-task-card' }, ...children);
            if (old) old.node.replaceWith(node);
            else host.append(node);
            cards.set(task.id, { node, signature });
        });
    }

    async function submit(operation) {
        if (busy || reading) return;
        const { user, token } = getState();
        const version = revision;
        const creating = operation === 'tasks';
        try {
            const payload = readRawPayload();
            validatePayload(payload, {requireDeleteConfirm: creating, requireTargetDb: operation !== 'ddl'});
            if (creating && previewFingerprint !== payloadFingerprint(payload)) {
                throw new Error('配置已变更，请重新预检');
            }
            setActionButtonsDisabled(true);
            setMessage({ddl:'正在生成 DDL…', export:'正在导出工作簿…', preview:'正在预检…', tasks:'正在创建任务…'}[operation]);
            const result = await api('/api/tidb-mirror/' + operation, {
                method: 'POST', body: JSON.stringify(payload)
            });
            if (!isActive(user, token) || (!creating && revision !== version)) return;
            switch (operation) {
                case 'ddl':
                    renderDdlOutput(result.sql);
                    setMessage(result.sql?.trim() ? 'DDL 仅供预览，未执行' : '无需新增列或索引');
                    break;
                case 'export':
                    downloadBase64Workbook(result.workbook, 'tidb-mirror-' + payload.targetDatabase.replace(/[^a-zA-Z0-9_-]/g, '_') + '.xlsx');
                    setMessage('映射工作簿已导出');
                    break;
                case 'preview':
                    if (!Array.isArray(result) || !result.length) throw new Error('未返回表映射，请检查表名或工作簿');
                    previewFingerprint = payloadFingerprint(payload);
                    renderPreviewList(result);
                    setMessage('预检通过，共 ' + result.length + ' 张表。创建后默认暂停。');
                    break;
                case 'tasks':
                    invalidatePreview();
                    setMessage('已创建 ' + result.length + ' 个暂停任务，请手动执行或启动定时');
                    await load(true);
                    break;
            }
        } catch (error) {
            if (!isActive(user, token) || (!creating && revision !== version)) return;
            if (operation === 'preview') invalidatePreview();
            setMessage(error.message, true);
            showToast(error.message);
        } finally {
            if (isActive(user, token)) setActionButtonsDisabled(false);
        }
    }

    async function open() {
        const { user, token } = getState();
        if (!user || user.role !== 'ADMIN') return;
        renderSourceOptions();
        updateWorkbookStatus();
        syncDeleteModeWarning();
        await load();
        if (!isActive(user, token)) return;
        updateCreateButtonState();
    }

    function reset() {
        sourceVersion = undefined;
        resetRequests();
        cards.clear();
        reading?.abort();
        reading = null;
        workbookBase64 = '';
        workbookFileName = '';
        revision++;
        previewFingerprint = '';
        setActionButtonsDisabled(false);
        byId('tidb-mirror-form')?.reset();
        const source = byId('tm-source');
        if (source) clear(source);
        const hint = byId('tm-source-db-hint');
        if (hint) hint.textContent = '';
        const list = byId('tm-list');
        if (list) clear(list);
        const ddlBox = byId('tm-ddl-box');
        if (ddlBox) {
            clear(ddlBox);
            ddlBox.classList.add('hidden');
        }
        const previewBox = byId('tm-preview-box');
        if (previewBox) {
            clear(previewBox);
            previewBox.classList.add('hidden');
        }
        setMessage('');
        updateWorkbookStatus();
        syncDeleteModeWarning();
        updateCreateButtonState();
    }

    function bindEvents() {
        if (bound) return;
        bound = true;

        const form = byId('tidb-mirror-form');
        if (form) {
            form.addEventListener('submit', e => {
                e.preventDefault();
                submit('tasks');
            });
            form.addEventListener('input', e => {
                if (e.target?.id === 'tm-delete-confirm') {
                    updateCreateButtonState();
                    return;
                }
                invalidatePreview();
            });
            form.addEventListener('change', e => {
                const id = e.target?.id;
                if (id === 'tm-source') {
                    renderSourceOptions();
                } else if (id === 'tm-delete-mode') {
                    syncDeleteModeWarning();
                    invalidatePreview();
                } else if (id === 'tm-delete-confirm') {
                    updateCreateButtonState();
                } else if (id !== 'tm-workbook') {
                    invalidatePreview();
                }
            });
        }

        const input = byId('tm-workbook');
        async function selectWorkbook(file) {
            reading?.abort();
            const request = reading = file ? new AbortController() : null;
            workbookBase64 = '';
            workbookFileName = '';
            invalidatePreview();
            updateWorkbookStatus();
            setActionButtonsDisabled(busy);
            if (!file) {
                setMessage('已清除映射工作簿，恢复同名映射');
                return;
            }
            byId('tm-workbook-clear').classList.remove('hidden');
            setMessage('正在读取 ' + file.name);
            try {
                const data = await readWorkbookAsBase64(file, request.signal);
                if (reading !== request) return;
                workbookBase64 = data;
                workbookFileName = file.name;
                setMessage('已加载映射工作簿：' + file.name);
            } catch (error) {
                if (reading !== request) return;
                input.value = '';
                setMessage(error.message, true);
                showToast(error.message);
            } finally {
                if (reading === request) {
                    reading = null;
                    updateWorkbookStatus();
                    setActionButtonsDisabled(busy);
                }
            }
        }
        input.addEventListener('change', () => selectWorkbook(input.files?.[0]));
        byId('tm-workbook-clear').addEventListener('click', () => {
            input.value = '';
            selectWorkbook(null);
        });
        for (const op of ['ddl', 'export', 'preview']) {
            byId('tm-' + op + '-btn').addEventListener('click', () => submit(op));
        }
        byId('tm-refresh-btn')?.addEventListener('click', () => {
            load().catch(err => {
                setMessage(err.message, true);
                showToast(err.message);
            });
        });
    }

    return {
        bindEvents,
        open,
        load,
        reset,
        refreshSources: renderSourceOptions
    };
}

window.DataSyncModules = {
    ...(window.DataSyncModules || {}),
    createTiDbMirrorController
};
