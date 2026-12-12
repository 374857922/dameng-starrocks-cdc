import { clear, el } from './dom-safe.js';

const INBOX_PATH = '/api/schedules/inbox/tasks';
const TARGET_TYPES = ['mysql', 'mariadb', 'postgres', 'postgresql', 'kingbase', 'dameng', 'sqlserver', 'tidb', 'starrocks'];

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
    if (!resp.ok) throw new Error(data.error || `HTTP ${resp.status}`);
    return data;
}

const f = name => document.getElementById('inbox-' + name);

async function populateSinks() {
    const sel = f('sink');
    if (!sel) return;
    try {
        const list = await reqJson('/api/datasources');
        const old = sel.value;
        sel.replaceChildren(new Option('请选择目标数据源', ''));
        for (const ds of list.filter(d => TARGET_TYPES.includes(String(d.type).toLowerCase()))) {
            sel.add(new Option(`${ds.name} (${ds.type} / ${ds.databaseName || '-'})`, ds.id));
        }
        if ([...sel.options].some(o => o.value === old)) sel.value = old;
    } catch {
        // ignore before admin login
    }
}

async function refreshList() {
    const listBox = f('list');
    if (!listBox) return;
    try {
        const jobs = await reqJson(INBOX_PATH);
        clear(listBox);
        if (!jobs.length) {
            listBox.textContent = '暂无容器目录定时扫描任务';
            return;
        }
        for (const job of jobs) {
            const sched = job.config.cron
                ? `CRON ${job.config.cron}`
                : job.config.intervalMinutes > 0
                  ? `每 ${job.config.intervalMinutes} 分钟`
                  : '手动扫描';
            const meta = [
                `目录: ${job.config.subDirectory}`,
                `目标: ${job.config.database || ''}.${job.config.table}`,
                sched,
                job.enabled ? '已启用' : '已暂停',
                `成功 ${job.processedCount} / 失败 ${job.failedCount}`,
                job.nextAt ? `下次 ${new Date(job.nextAt).toLocaleString()}` : null,
                job.lastError ? `最近异常: ${job.lastError}` : null
            ]
                .filter(Boolean)
                .join(' · ');

            const buttons = [
                ['scan', '立即扫描'],
                [job.enabled ? 'pause' : 'resume', job.enabled ? '暂停' : '启用'],
                ['delete', '删除']
            ].map(([act, label]) =>
                el('button', {
                    type: 'button',
                    className: 'btn btn-outline btn-sm',
                    textContent: label,
                    onClick: async event => {
                        if (act === 'delete' && !confirm('确认删除该目录监听任务？已归档文件不会被删除。')) return;
                        const btn = event.currentTarget;
                        btn.disabled = true;
                        try {
                            await reqJson(`${INBOX_PATH}/${encodeURIComponent(job.id)}/${act}`, { method: 'POST' });
                            await refreshList();
                        } catch (err) {
                            const msg = f('message');
                            if (msg) msg.textContent = err.message;
                            btn.disabled = false;
                        }
                    }
                })
            );

            const recent = job.recentFiles?.length
                ? el(
                      'details',
                      {},
                      el('summary', { textContent: `最近处理 ${job.recentFiles.length} 个文件` }),
                      ...[...job.recentFiles].reverse().map(file =>
                          el('p', {
                              textContent: `${new Date(file.processedAt).toLocaleString()} · ${file.fileName} · ${file.status} · ${file.message || ''}`
                          })
                      )
                  )
                : null;

            listBox.append(
                el(
                    'div',
                    { className: 'config-panel' },
                    el('h4', { textContent: job.config.name }),
                    el('p', { textContent: meta }),
                    el('div', { className: 'parity-inline-actions' }, ...buttons),
                    recent
                )
            );
        }
    } catch {
        // ignore before admin login
    }
}

function initInboxWatch() {
    const form = document.getElementById('inbox-watch-form');
    if (form) {
        form.addEventListener('submit', async e => {
            e.preventDefault();
            const submit = form.querySelector('button[type="submit"]');
            if (submit) submit.disabled = true;
            try {
                const cronVal = f('cron')?.value.trim() || null;
                await reqJson(INBOX_PATH, {
                    method: 'POST',
                    body: JSON.stringify({
                        name: f('name').value.trim(),
                        subDirectory: f('subdir').value.trim(),
                        sinkId: f('sink').value,
                        database: f('database').value.trim(),
                        table: f('table').value.trim(),
                        mapping: [],
                        writeMode: f('mode').value || 'INSERT',
                        intervalMinutes: cronVal ? 0 : Number(f('interval').value || 0),
                        cron: cronVal
                    })
                });
                const msg = f('message');
                if (msg) msg.textContent = '目录定时扫描任务已创建。';
                form.reset();
                await refreshList();
            } catch (err) {
                const msg = f('message');
                if (msg) msg.textContent = `创建失败: ${err.message}`;
            } finally {
                if (submit) submit.disabled = false;
            }
        });
    }

    f('refresh')?.addEventListener('click', () => {
        populateSinks();
        refreshList();
    });

    document.querySelector('[data-tab="csv-import"]')?.addEventListener('click', () => {
        populateSinks();
        refreshList();
    });
}

if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initInboxWatch);
} else {
    initInboxWatch();
}
