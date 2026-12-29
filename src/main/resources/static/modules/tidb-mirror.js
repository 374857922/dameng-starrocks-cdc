import { badge, clear, el } from './dom-safe.js';

const FIXED_TIME_COLUMN = 'sync_update_time';
const MAX_WORKBOOK_BYTES = 8 * 1024 * 1024;
const XLSX_MIME = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet';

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

function stripBase64Prefix(dataUrl) {
    const raw = String(dataUrl || '');
    const comma = raw.indexOf(',');
    return comma >= 0 ? raw.slice(comma + 1) : raw;
}

function readWorkbookAsBase64(file) {
    return new Promise((resolve, reject) => {
        if (!file) {
            resolve('');
            return;
        }
        if (!file.name.toLowerCase().endsWith('.xlsx')) {
            reject(new Error('仅支持 .xlsx 格式的映射工作簿'));
            return;
        }
        if (file.size > MAX_WORKBOOK_BYTES) {
            reject(new Error('映射工作簿文件不能超过 8MB'));
            return;
        }
        const reader = new FileReader();
        reader.onload = () => resolve(stripBase64Prefix(reader.result));
        reader.onerror = () => reject(new Error('读取 Excel 文件失败'));
        reader.readAsDataURL(file);
    });
}

function downloadBase64Workbook(base64, filename) {
    const clean = stripBase64Prefix(base64).replace(/\s+/g, '');
    if (!clean) {
        throw new Error('后端未返回可下载的工作簿内容');
    }
    const binary = atob(clean);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i += 1) {
        bytes[i] = binary.charCodeAt(i);
    }
    const blob = new Blob([bytes], { type: XLSX_MIME });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = filename;
    document.body.appendChild(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
}

export function createTiDbMirrorController({ getState, api, showToast }) {
    let bound = false;
    let workbookBase64 = '';
    let workbookFileName = '';
    let previewFingerprint = '';
    let previewItems = [];
    let busy = false;
    let lastTasks = '';
    let loadSeq = 0;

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
        return JSON.stringify(payload);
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
        const previewMatches = Boolean(previewFingerprint) && previewFingerprint === payloadFingerprint(current) && previewItems.length > 0;
        const deleteConfirmed = current.deleteMode !== 'DELETE' || Boolean(byId('tm-delete-confirm')?.checked);
        createBtn.disabled = busy || !previewMatches || !deleteConfirmed;
    }

    function invalidatePreview() {
        previewFingerprint = '';
        previewItems = [];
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
            if (btn) btn.disabled = disabled;
        }
        updateCreateButtonState();
    }

    function renderSourceOptions() {
        const select = byId('tm-source');
        const hint = byId('tm-source-db-hint');
        if (!select) return;
        const prev = select.value;
        const tidbSources = getTiDbDataSources();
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
            await load();
        } catch (error) {
            if (!isActive(user, token)) return;
            setMessage(error.message, true);
            showToast(error.message);
        }
    }

    function renderTasks(tasks) {
        const host = byId('tm-list');
        if (!host) return;
        const openDetails = new Set(
            Array.from(host.querySelectorAll('details[open][data-tm-detail]'))
                .map(node => node.getAttribute('data-tm-detail'))
        );
        clear(host);
        if (!Array.isArray(tasks) || !tasks.length) {
            host.append(el('p', { className: 'tm-empty' }, '暂无 TiDB 跨库同步任务'));
            return;
        }
        tasks.forEach(task => {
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
                el('div', { className: 'tm-task-actions' },
                    el('button', {
                        type: 'button',
                        className: 'btn btn-outline btn-sm',
                        onClick: () => runTaskAction(task, 'run')
                    }, '手动执行一次'),
                    enabled
                        ? el('button', {
                            type: 'button',
                            className: 'btn btn-outline btn-sm',
                            onClick: () => runTaskAction(task, 'pause')
                        }, '暂停定时')
                        : el('button', {
                            type: 'button',
                            className: 'btn btn-primary btn-sm',
                            onClick: () => runTaskAction(task, 'resume')
                        }, '启动定时'),
                    el('button', {
                        type: 'button',
                        className: 'btn btn-outline btn-sm',
                        onClick: () => runTaskAction(task, 'audit')
                    }, '只对账'),
                    el('button', {
                        type: 'button',
                        className: 'btn btn-outline btn-sm',
                        onClick: () => runTaskAction(
                            task,
                            'repair',
                            `确认对任务 #${task.id}（${row.table || '-'} → ${row.target || '-'}）执行全量修复写入（repair）吗？`
                        )
                    }, '全量修复写入'),
                    el('button', {
                        type: 'button',
                        className: 'btn btn-danger btn-sm',
                        onClick: () => runTaskAction(
                            task,
                            'delete',
                            `确认删除任务 #${task.id}（${row.table || '-'} → ${row.target || '-'}）吗？仅删除任务配置，不会删除目标表数据。`
                        )
                    }, '删除任务')
                )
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

            host.append(el('div', { className: 'tm-task-card' }, ...children));
        });
    }

    async function handleDdl() {
        const { user, token } = getState();
        const payload = readRawPayload();
        validatePayload(payload, { requireTargetDb: false });
        setActionButtonsDisabled(true);
        try {
            setMessage('正在生成加列 DDL 预览...');
            const res = await api('/api/tidb-mirror/ddl', {
                method: 'POST',
                body: JSON.stringify(payload)
            });
            if (!isActive(user, token)) return;
            renderDdlOutput(res?.sql || '');
            setMessage('已生成加列 DDL 预览（仅预览，不会自动执行）');
        } catch (error) {
            if (!isActive(user, token)) return;
            setMessage(error.message, true);
            showToast(error.message);
        } finally {
            setActionButtonsDisabled(false);
        }
    }

    async function handleExport() {
        const { user, token } = getState();
        const payload = readRawPayload();
        validatePayload(payload);
        setActionButtonsDisabled(true);
        try {
            setMessage('正在导出映射工作簿 (.xlsx)...');
            const res = await api('/api/tidb-mirror/export', {
                method: 'POST',
                body: JSON.stringify(payload)
            });
            if (!isActive(user, token)) return;
            const safeDb = payload.targetDatabase.replace(/[^a-zA-Z0-9_-]+/g, '_');
            downloadBase64Workbook(res?.workbook || '', `tidb-mirror-${safeDb || 'mapping'}.xlsx`);
            setMessage('映射工作簿已开始下载');
            showToast('映射工作簿已导出');
        } catch (error) {
            if (!isActive(user, token)) return;
            setMessage(error.message, true);
            showToast(error.message);
        } finally {
            setActionButtonsDisabled(false);
        }
    }

    async function handlePreview() {
        const { user, token } = getState();
        const payload = readRawPayload();
        validatePayload(payload);
        setActionButtonsDisabled(true);
        try {
            setMessage('正在执行预检与 SQL 预览...');
            const res = await api('/api/tidb-mirror/preview', {
                method: 'POST',
                body: JSON.stringify(payload)
            });
            if (!isActive(user, token)) return;
            const list = Array.isArray(res) ? res : [];
            if (!list.length) {
                invalidatePreview();
                setMessage('预检未返回任何表映射，请检查源库表名或映射工作簿', true);
                return;
            }
            previewItems = list;
            previewFingerprint = payloadFingerprint(payload);
            renderPreviewList(list);
            setMessage(`预检通过（${list.length} 张表），现在可以创建任务（默认暂停）`);
        } catch (error) {
            if (!isActive(user, token)) return;
            invalidatePreview();
            setMessage(error.message, true);
            showToast(error.message);
        } finally {
            setActionButtonsDisabled(false);
        }
    }

    async function handleCreate() {
        const { user, token } = getState();
        const payload = readRawPayload();
        validatePayload(payload, { requireDeleteConfirm: true });
        if (!previewFingerprint || previewFingerprint !== payloadFingerprint(payload)) {
            throw new Error('表单配置或映射表已变更，请先重新执行「预检与 SQL 预览」');
        }
        setActionButtonsDisabled(true);
        try {
            setMessage('正在创建暂停状态的同步任务...');
            const created = await api('/api/tidb-mirror/tasks', {
                method: 'POST',
                body: JSON.stringify(payload)
            });
            if (!isActive(user, token)) return;
            const count = Array.isArray(created) ? created.length : 1;
            const msg = `已创建 ${count} 个暂停状态的 TiDB 跨库同步任务，请在下方任务列表中手动执行或启动定时`;
            setMessage(msg);
            showToast(`已创建 ${count} 个同步任务（默认暂停）`);
            invalidatePreview();
            await load();
        } catch (error) {
            if (!isActive(user, token)) return;
            setMessage(error.message, true);
            showToast(error.message);
        } finally {
            setActionButtonsDisabled(false);
        }
    }

    async function load() {
        const { user, token } = getState();
        if (!user || user.role !== 'ADMIN') return;
        const seq = ++loadSeq;
        const tasks = await api('/api/tidb-mirror/tasks');
        if (!isActive(user, token) || seq !== loadSeq) return;
        const fingerprint = JSON.stringify(tasks);
        if (fingerprint !== lastTasks) {
            renderTasks(Array.isArray(tasks) ? tasks : []);
            lastTasks = fingerprint;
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
        lastTasks = '';
        loadSeq += 1;
        workbookBase64 = '';
        workbookFileName = '';
        previewFingerprint = '';
        previewItems = [];
        busy = false;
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
                handleCreate().catch(err => {
                    setMessage(err.message, true);
                    showToast(err.message);
                });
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
                    updateSourceDbHint();
                    invalidatePreview();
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

        const workbookInput = byId('tm-workbook');
        if (workbookInput) {
            workbookInput.addEventListener('change', async () => {
                const file = workbookInput.files?.[0];
                if (!file) {
                    workbookBase64 = '';
                    workbookFileName = '';
                    updateWorkbookStatus();
                    invalidatePreview();
                    return;
                }
                try {
                    workbookBase64 = await readWorkbookAsBase64(file);
                    workbookFileName = file.name;
                    updateWorkbookStatus();
                    invalidatePreview();
                    setMessage(`已加载映射工作簿：${file.name}`);
                } catch (error) {
                    workbookInput.value = '';
                    workbookBase64 = '';
                    workbookFileName = '';
                    updateWorkbookStatus();
                    invalidatePreview();
                    setMessage(error.message, true);
                    showToast(error.message);
                }
            });
        }

        byId('tm-workbook-clear')?.addEventListener('click', () => {
            const input = byId('tm-workbook');
            if (input) input.value = '';
            workbookBase64 = '';
            workbookFileName = '';
            updateWorkbookStatus();
            invalidatePreview();
            setMessage('已清除自定义映射工作簿，恢复同名映射');
        });

        byId('tm-ddl-btn')?.addEventListener('click', () => {
            handleDdl().catch(err => {
                setMessage(err.message, true);
                showToast(err.message);
            });
        });
        byId('tm-export-btn')?.addEventListener('click', () => {
            handleExport().catch(err => {
                setMessage(err.message, true);
                showToast(err.message);
            });
        });
        byId('tm-preview-btn')?.addEventListener('click', () => {
            handlePreview().catch(err => {
                setMessage(err.message, true);
                showToast(err.message);
            });
        });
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
