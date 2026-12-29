import { taskControls } from './task-controls.js';
import { clear, el } from './dom-safe.js';

const BATCH_PATH = '/api/jdbc-batch/tasks';
const PREVIEW_PATH = '/api/jdbc-batch/preview';
const ALLOWED_SOURCES = ['mysql', 'postgres', 'kingbase', 'dameng', 'sqlserver', 'oracle'];
const ALLOWED_TARGETS = ['mysql', 'postgres', 'kingbase', 'dameng', 'starrocks'];

const field = name => document.getElementById('jb-' + name);

/**
 * 创建无日志 JDBC 定时批同步前端控制器（原生 ES Module，使用 dom-safe.js 杜绝 innerHTML）。
 */
export function createJdbcBatchController({ getState, api, showToast }) {
    function isActive(user, token) {
        const current = getState();
        return current.user === user && current.token === token && user?.role === 'ADMIN';
    }

    const {load, reset, perform, lock} = taskControls({ getState, api, path: BATCH_PATH, render: renderJobs });

    function renderJobs(jobs) {
        const list = field('list');
        clear(list);
        if (!jobs.length) {
            list.textContent = '暂无定时任务';
            return;
        }
        for (const job of jobs) {
            const summaryText = [
                job.config.mode,
                `${job.config.sourceTable} → ${job.config.targetTable}`,
                job.status,
                job.enabled ? '定时已启用' : '定时已暂停',
                `本轮行数 ${job.lastRows}`,
                `水位 ${job.watermark ?? '无'}`,
                (job.enabled || job.requested) && job.nextAt ? `下次 ${new Date(job.nextAt).toLocaleString()}` : null,
                job.retryAttempt ? `重试 ${job.retryAttempt}/${job.config.maxRetries}` : null,
                job.error || null
            ].filter(Boolean).join(' · ');

            const actions = [
                ['run', '立即执行'],
                [job.enabled ? 'pause' : 'resume', job.enabled ? '暂停定时' : '启用定时'],
                ['delete', '删除任务']
            ].map(([action, label]) => {
                const disabled =
                    job.status === 'RUNNING' ||
                    (action === 'resume' && job.config.intervalMinutes === 0 && !job.config.cron);
                const button = el('button', {
                    className: 'btn btn-outline',
                    textContent: label,
                    disabled,
                    onClick: async event => {
                        if (action === 'delete' && !confirm('删除任务和位点？目标数据不会被删除。')) return;
                        if (
                            (action === 'run' || action === 'resume') &&
                            ['FAILED', 'INTERRUPTED'].includes(job.status) &&
                            !confirm('确认已核对目标数据，允许从旧水位重放？')
                        ) {
                            return;
                        }
                        const { user, token } = getState();
                        await perform(job.id, event.currentTarget.parentElement, async () => {
                            try {
                                await api(`${BATCH_PATH}/${encodeURIComponent(job.id)}/${action}`, { method: 'POST' });
                                if (isActive(user, token)) await load(true);
                            } catch (error) {
                                if (isActive(user, token)) showToast(error.message);
                            }
                        });
                    }
                });
                lock(job.id, button);
                return button;
            });

            const historyNode = job.history?.length
                ? el(
                      'details',
                      {},
                      el('summary', { textContent: `最近 ${job.history.length} 次执行` }),
                      ...[...job.history].reverse().map(run =>
                          el('p', {
                              textContent:
                                  `${new Date(run.started).toLocaleString()} · ${run.status} · ${run.committedRows} 行 · ` +
                                  `${Math.round((run.finished - run.started) / 1000)} 秒${run.error ? ' · ' + run.error : ''}`
                          })
                      )
                  )
                : null;

            list.append(
                el('div', { className: 'config-panel' }, el('h4', { textContent: job.config.name }), el('p', { textContent: summaryText }), ...actions, historyNode)
            );
        }
    }

    async function open() {
        const { user, token } = getState();
        const sources = await api('/api/datasources');
        if (!isActive(user, token)) return;
        for (const kind of ['source', 'target']) {
            const select = field(kind);
            const old = select.value;
            select.replaceChildren(new Option('请选择', ''));
            const allowed = kind === 'source' ? ALLOWED_SOURCES : ALLOWED_TARGETS;
            for (const ds of sources.filter(d => allowed.includes(String(d.type).toLowerCase()))) {
                select.add(new Option(`${ds.name} (${ds.type} / ${ds.databaseName})`, ds.id));
            }
            if ([...select.options].some(o => o.value === old)) select.value = old;
        }
        await load();
    }

    function readFormPayload() {
        return {
            name: field('name').value.trim(),
            sourceId: field('source').value,
            targetId: field('target').value,
            sourceTable: field('source-table').value.trim(),
            targetTable: field('target-table').value.trim(),
            mode: field('mode').value,
            timeColumn: field('time').value.trim() || null,
            intervalMinutes: field('cron').value.trim() ? 0 : Number(field('interval').value),
            batchSize: Number(field('size').value),
            lookbackMinutes: Number(field('lookback').value),
            targetNamespace: field('namespace').value.trim() || null,
            cron: field('cron').value.trim() || null,
            columnMapping: JSON.parse(field('mapping').value.trim() || '{}'),
            autoCreate: field('auto-create').checked,
            sourceQuery: field('query').value.trim() || null,
            starStreamLoad: field('stream-load').checked,
            maxRetries: Number(field('retries').value),
            pageDelayMs: Number(field('page-delay').value)
        };
    }

    function renderPreview(result) {
        const box = field('preview-box');
        if (!box) return;
        clear(box);
        box.classList.remove('hidden');
        box.append(
            el('h4', { textContent: `预检通过 · ${result.sourceType} (${result.sourceTable}) → ${result.targetType} (${result.targetTable})` }),
            el('p', { textContent: `识别主键: ${(result.primaryKeys || []).join(', ') || '无'} · 字段数: ${(result.columns || []).length}` })
        );
        for (const w of result.warnings || []) {
            box.append(el('p', { className: 'muted', textContent: `提示: ${w}` }));
        }
        if (result.autoCreateDdl) {
            box.append(
                el('strong', { textContent: '自动建表 DDL 预览:' }),
                el('pre', { textContent: result.autoCreateDdl })
            );
        }
        const tbody = el('tbody');
        for (const col of result.columns || []) {
            tbody.append(
                el('tr', {},
                    el('td', { textContent: col.sourceName }),
                    el('td', { textContent: col.targetName }),
                    el('td', { textContent: col.definition }),
                    el('td', { textContent: col.primaryKey ? 'PK' : '' }),
                    el('td', { textContent: col.nullable ? 'YES' : 'NO' })
                )
            );
        }
        box.append(
            el('div', { className: 'table-wrap' },
                el('table', { className: 'data-table' },
                    el('thead', {},
                        el('tr', {},
                            el('th', { textContent: '源列' }),
                            el('th', { textContent: '目标列' }),
                            el('th', { textContent: '归一化类型' }),
                            el('th', { textContent: '主键' }),
                            el('th', { textContent: '可空' })
                        )
                    ),
                    tbody
                )
            )
        );
    }

    let bound = false;
    function bindEvents() {
        if (bound) return;
        bound = true;
        const previewBtn = field('preview-btn');
        if (previewBtn) {
            previewBtn.addEventListener('click', async () => {
                previewBtn.disabled = true;
                const { user, token } = getState();
                try {
                    const res = await api(PREVIEW_PATH, {
                        method: 'POST',
                        body: JSON.stringify(readFormPayload())
                    });
                    if (isActive(user, token)) {
                        field('message').textContent = '预检通过，可安全创建任务。';
                        renderPreview(res);
                    }
                } catch (error) {
                    if (isActive(user, token)) {
                        field('message').textContent = `预检失败: ${error.message}`;
                        const box = field('preview-box');
                        if (box) box.classList.add('hidden');
                    }
                } finally {
                    previewBtn.disabled = false;
                }
            });
        }
        const form = document.getElementById('jdbc-batch-form');
        if (form) {
            form.addEventListener('submit', async e => {
                e.preventDefault();
                const button = e.currentTarget.querySelector('button[type="submit"]');
                if (button.disabled) return;
                button.disabled = true;
                const { user, token } = getState();
                try {
                    await api(BATCH_PATH, {
                        method: 'POST',
                        body: JSON.stringify(readFormPayload())
                    });
                    if (isActive(user, token)) {
                        field('message').textContent = '任务已创建，请选择立即执行或启用定时。';
                        await load(true);
                    }
                } catch (error) {
                    if (isActive(user, token)) field('message').textContent = error.message;
                } finally {
                    button.disabled = false;
                }
            });
        }
        const refreshBtn = field('refresh');
        if (refreshBtn) {
            refreshBtn.addEventListener('click', () => open().catch(error => showToast(error.message)));
        }
    }

    return { open, load, bindEvents, reset };
}

window.DataSyncModules = {
    ...(window.DataSyncModules || {}),
    createJdbcBatchController
};
