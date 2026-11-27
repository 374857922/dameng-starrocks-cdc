const state = {
    token: localStorage.getItem('cdc_token') || '',
    user: null,
    dataSources: [],
    tasks: [],
    discoveredTables: [],
    selectedTables: new Set(),
    editingTablePrimaryKeys: {},
    captchaId: '',
    logTimer: null
};

async function api(path, options = {}) {
    const headers = { 'Content-Type': 'application/json', ...(options.headers || {}) };
    if (state.token) {
        headers['Authorization'] = 'Bearer ' + state.token;
    }
    const resp = await fetch(path, { ...options, headers });
    const data = await resp.json().catch(() => ({}));
    if (resp.status === 401) {
        logoutLocal();
        throw new Error(data.error || '请重新登录');
    }
    if (!resp.ok) {
        throw new Error(data.error || ('请求失败: HTTP ' + resp.status));
    }
    return data;
}

function showToast(msg) {
    const el = document.getElementById('toast');
    el.textContent = msg;
    el.classList.remove('hidden');
    clearTimeout(el._timer);
    el._timer = setTimeout(() => el.classList.add('hidden'), 3200);
}

function esc(str) {
    if (str === null || str === undefined) return '';
    return String(str).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

function initTheme() {
    const saved = localStorage.getItem('cdc_theme') || 'dark';
    applyTheme(saved);
}

function applyTheme(theme) {
    const t = theme === 'light' ? 'light' : 'dark';
    document.documentElement.setAttribute('data-theme', t);
    localStorage.setItem('cdc_theme', t);
    const label = t === 'light' ? '🌙 深色主题' : '☀️ 浅色主题';
    document.querySelectorAll('[data-action="toggle-theme"]').forEach(btn => {
        btn.textContent = label;
    });
}

function toggleTheme() {
    const current = document.documentElement.getAttribute('data-theme') || 'dark';
    applyTheme(current === 'dark' ? 'light' : 'dark');
}

// ---- Auth ----

async function initAuth() {
    if (!state.token) {
        showLogin();
        return;
    }
    try {
        state.user = await api('/api/auth/me');
        showApp();
    } catch {
        showLogin();
    }
}

async function loadCaptcha() {
    try {
        const res = await fetch('/api/auth/captcha').then(r => r.json());
        state.captchaId = res.captchaId || '';
        const img = document.getElementById('captcha-img');
        if (img && res.image) {
            img.src = res.image;
        }
        const inp = document.getElementById('login-captcha');
        if (inp) inp.value = '';
    } catch { }
}

function showLogin() {
    document.getElementById('login-view').classList.remove('hidden');
    document.getElementById('app-view').classList.add('hidden');
    loadCaptcha();
}

function showApp() {
    document.getElementById('login-view').classList.add('hidden');
    document.getElementById('app-view').classList.remove('hidden');
    document.getElementById('current-user-label').textContent = state.user.displayName || state.user.username;
    document.getElementById('current-role-badge').textContent = state.user.role;
    document.getElementById('admin-operations-card').classList.toggle('hidden', state.user.role !== 'ADMIN');
    document.getElementById('user-mgmt-card').classList.toggle('hidden', state.user.role !== 'ADMIN');
    refreshAll();
    if (!state.logTimer) {
        state.logTimer = setInterval(() => {
            const monitorActive = !document.getElementById('tab-monitor').classList.contains('hidden');
            if (monitorActive && document.getElementById('auto-refresh-logs').checked) {
                loadGlobalLogs();
            }
            const tasksActive = !document.getElementById('tab-tasks').classList.contains('hidden');
            if (tasksActive) {
                loadTasks(true);
            }
        }, 3000);
    }
}

function logoutLocal() {
    state.token = '';
    state.user = null;
    localStorage.removeItem('cdc_token');
    showLogin();
}

document.getElementById('login-form').addEventListener('submit', async e => {
    e.preventDefault();
    const errEl = document.getElementById('login-error');
    errEl.classList.add('hidden');
    try {
        const res = await api('/api/auth/login', {
            method: 'POST',
            body: JSON.stringify({
                username: document.getElementById('login-username').value.trim(),
                password: document.getElementById('login-password').value,
                captchaId: state.captchaId,
                captchaAnswer: document.getElementById('login-captcha').value.trim()
            })
        });
        state.token = res.token;
        state.user = { username: res.username, displayName: res.displayName, role: res.role };
        localStorage.setItem('cdc_token', res.token);
        showApp();
    } catch (err) {
        errEl.textContent = err.message;
        errEl.classList.remove('hidden');
        loadCaptcha();
    }
});

document.getElementById('logout-btn').addEventListener('click', async () => {
    try { await api('/api/auth/logout', { method: 'POST' }); } catch { }
    logoutLocal();
});

// ---- Navigation ----

const tabTitles = {
    dashboard: '平台概览',
    datasources: '数据源与 CDC/Binlog 体检',
    tasks: '动态选表与同步任务配置',
    monitor: '实时日志与目标数据核验',
    security: '账号与安全管理'
};

document.querySelectorAll('.nav-item').forEach(btn => {
    btn.addEventListener('click', () => {
        const tab = btn.dataset.tab;
        document.querySelectorAll('.nav-item').forEach(b => b.classList.remove('active'));
        btn.classList.add('active');
        document.querySelectorAll('.tab-panel').forEach(p => p.classList.add('hidden'));
        document.getElementById('tab-' + tab).classList.remove('hidden');
        document.getElementById('page-title').textContent = tabTitles[tab] || tab;
        if (tab === 'monitor') {
            loadGlobalLogs();
            populateVerifySinks();
        } else if (tab === 'security') {
            loadUsers();
        }
    });
});

document.getElementById('refresh-btn').addEventListener('click', refreshAll);

async function refreshAll() {
    await Promise.all([loadDashboard(), loadDataSources(), loadTasks()]);
    populateVerifySinks();
}

async function loadDashboard() {
    const d = await api('/api/dashboard');
    document.getElementById('stat-dm').textContent = d.damengSources;
    document.getElementById('stat-sr').textContent = d.starrocksSinks;
    document.getElementById('stat-tasks').textContent = d.totalTasks;
    document.getElementById('stat-running').textContent = d.runningTasks;
}

// ---- DataSources & Pre-flight CDC Diagnostics ----

const DB_META = {
    dameng: { label: '达梦 8 (源/目标)', badge: 'badge-dm', port: 5236, user: 'SYSDBA', db: 'DAMENG', dbLabel: '数据库名 (默认 DAMENG)' },
    mysql: { label: 'MySQL (源/目标)', badge: 'badge-mysql', port: 3306, user: 'root', db: '', dbLabel: '默认库名 (留空扫描全部业务库)' },
    postgres: { label: 'PostgreSQL (源/目标)', badge: 'badge-pg', port: 5432, user: 'postgres', db: 'postgres', dbLabel: '数据库名 (如 postgres)' },
    sqlserver: { label: 'SQL Server (源/目标)', badge: 'badge-mssql', port: 1433, user: 'sa', db: 'master', dbLabel: '数据库名 (如 test_db)' },
    kingbase: { label: '人大金仓 KingbaseES (源/目标)', badge: 'badge-kb', port: 54321, user: 'system', db: 'test', dbLabel: '数据库名 (如 test)' },
    starrocks: { label: 'StarRocks (目标数仓)', badge: 'badge-sr', port: 9030, user: 'root', db: '', dbLabel: '数据库名' }
};

async function loadDataSources() {
    state.dataSources = await api('/api/datasources');
    const grid = document.getElementById('datasources-grid');
    if (state.dataSources.length === 0) {
        grid.innerHTML = '<div class="card">暂无数据源，请点击右上角「新增数据源」添加达梦8 / MySQL / PG / SQL Server / 金仓 / StarRocks。</div>';
        return;
    }
    grid.innerHTML = state.dataSources.map(ds => {
        const meta = DB_META[ds.type] || { label: ds.type, badge: 'badge-info' };
        const isSr = ds.type === 'starrocks';
        return `
        <div class="ds-card">
            <div class="ds-card-top">
                <div>
                    <strong>${esc(ds.name)}</strong>
                    <div style="margin-top:4px">
                        <span class="badge ${meta.badge}">${esc(meta.label)}</span>
                    </div>
                </div>
                <code>${esc(ds.id)}</code>
            </div>
            <div class="ds-meta">
                <div>地址: <code>${esc(ds.host)}:${ds.port}</code> ${isSr && ds.loadUrl ? ' | StreamLoad: <code>' + esc(ds.loadUrl) + '</code>' : ''}</div>
                <div>账号: <code>${esc(ds.username)}</code> ${!isSr && ds.databaseName ? ' | 库名: <code>' + esc(ds.databaseName) + '</code>' : ''}</div>
                <div>${esc(ds.description || '无备注')}</div>
            </div>
            <div class="ds-actions">
                <button class="btn btn-secondary btn-sm" data-action="diag-ds" data-id="${esc(ds.id)}">🩺 CDC/Binlog 参数体检</button>
                <button class="btn btn-outline btn-sm" data-action="edit-ds" data-id="${esc(ds.id)}">编辑</button>
                <button class="btn btn-danger btn-sm" data-action="delete-ds" data-id="${esc(ds.id)}">删除</button>
            </div>
        </div>`;
    }).join('');
}

function onDataSourceTypeChange(isEdit = false) {
    const type = document.getElementById('ds-type').value;
    const meta = DB_META[type] || DB_META.dameng;
    const isSr = type === 'starrocks';
    document.getElementById('ds-port-label').textContent = isSr ? 'StarRocks FE 查询端口 (默认 9030)' : `服务端口 (默认 ${meta.port})`;
    document.getElementById('ds-db-label').textContent = meta.dbLabel;
    document.getElementById('ds-dm-db-group').classList.toggle('hidden', isSr);
    document.getElementById('ds-sr-load-group').classList.toggle('hidden', !isSr);
    if (!isEdit) {
        document.getElementById('ds-port').value = meta.port;
        document.getElementById('ds-user').value = meta.user;
        document.getElementById('ds-dbname').value = meta.db;
    }
}

function openDataSourceModal(type, existing = null) {
    const selType = existing ? existing.type : (type || 'dameng');
    document.getElementById('ds-modal-title').textContent = existing ? '编辑数据源' : '新增数据源';
    document.getElementById('ds-id').value = existing ? existing.id : '';
    document.getElementById('ds-type').value = selType;
    document.getElementById('ds-type').disabled = !!existing;
    onDataSourceTypeChange(!!existing);
    document.getElementById('ds-name').value = existing ? existing.name : '';
    document.getElementById('ds-host').value = existing ? existing.host : '127.0.0.1';
    if (existing) {
        document.getElementById('ds-port').value = existing.port;
        document.getElementById('ds-dbname').value = existing.databaseName || '';
        document.getElementById('ds-loadurl').value = existing.loadUrl || '';
        document.getElementById('ds-user').value = existing.username;
    } else {
        document.getElementById('ds-loadurl').value = '127.0.0.1:8040';
    }
    document.getElementById('ds-pass').value = existing ? '******' : '';
    document.getElementById('ds-desc').value = existing ? (existing.description || '') : '';
    document.getElementById('ds-inline-diag').classList.add('hidden');
    document.getElementById('ds-modal').classList.remove('hidden');
}

function editDataSource(id) {
    const ds = state.dataSources.find(d => d.id === id);
    if (ds) openDataSourceModal(ds.type, ds);
}

function collectDataSourceForm() {
    return {
        id: document.getElementById('ds-id').value || null,
        type: document.getElementById('ds-type').value,
        name: document.getElementById('ds-name').value.trim(),
        host: document.getElementById('ds-host').value.trim(),
        port: parseInt(document.getElementById('ds-port').value, 10),
        databaseName: document.getElementById('ds-dbname').value.trim(),
        loadUrl: document.getElementById('ds-loadurl').value.trim(),
        username: document.getElementById('ds-user').value.trim(),
        password: document.getElementById('ds-pass').value,
        description: document.getElementById('ds-desc').value.trim()
    };
}

async function testDataSourceForm() {
    const box = document.getElementById('ds-inline-diag');
    box.classList.remove('hidden');
    box.innerHTML = '正在执行连通性与 CDC 参数体检，请稍候...';
    try {
        const report = await api('/api/datasources/test', {
            method: 'POST',
            body: JSON.stringify(collectDataSourceForm())
        });
        box.innerHTML = renderDiagnosticHtml(report);
    } catch (e) {
        box.innerHTML = `<div class="alert-error">${esc(e.message)}</div>`;
    }
}

document.getElementById('ds-form').addEventListener('submit', async e => {
    e.preventDefault();
    const payload = collectDataSourceForm();
    try {
        if (payload.id) {
            await api('/api/datasources/' + payload.id, { method: 'PUT', body: JSON.stringify(payload) });
        } else {
            await api('/api/datasources', { method: 'POST', body: JSON.stringify(payload) });
        }
        closeModal('ds-modal');
        showToast('数据源保存成功');
        await refreshAll();
    } catch (err) {
        showToast('保存失败: ' + err.message);
    }
});

async function deleteDataSource(id) {
    if (!confirm('确定删除该数据源配置吗？')) return;
    await api('/api/datasources/' + id, { method: 'DELETE' });
    showToast('已删除数据源');
    await refreshAll();
}

async function runDataSourceDiagnostic(id) {
    const ds = state.dataSources.find(d => d.id === id);
    document.getElementById('diag-modal-title').textContent = `CDC 参数体检报告 · ${ds ? ds.name : id}`;
    document.getElementById('diag-report-body').innerHTML = '正在连接数据库检测归档日志 / 逻辑附加日志 / LogMiner 权限...';
    document.getElementById('diag-modal').classList.remove('hidden');
    try {
        const report = await api('/api/datasources/test', {
            method: 'POST',
            body: JSON.stringify({ id, type: ds.type })
        });
        document.getElementById('diag-report-body').innerHTML = renderDiagnosticHtml(report);
    } catch (e) {
        document.getElementById('diag-report-body').innerHTML = `<div class="alert-error">${esc(e.message)}</div>`;
    }
}

function renderDiagnosticHtml(r) {
    const sumCls = r.cdcReady ? 'ok' : 'fail';
    const items = (r.checks || []).map(c => `
        <div class="diag-item">
            <div class="diag-item-head">
                <strong>${esc(c.title)}</strong>
                <span class="badge badge-${esc(c.status)}">${esc(c.status)}</span>
            </div>
            <div class="diag-val">${esc(c.value)}</div>
            <div class="diag-msg">${esc(c.message)}</div>
            ${c.fixSql ? `<div class="fix-sql">修复 SQL 参考：\n${esc(c.fixSql)}</div>` : ''}
        </div>
    `).join('');
    return `<div class="diag-summary ${sumCls}">${r.cdcReady ? '✅ ' : '❌ '}${esc(r.summary)}</div>${items}`;
}

// ---- Tasks & Dynamic Table Picker ----

async function loadTasks(silent = false) {
    state.tasks = await api('/api/tasks');
    const container = document.getElementById('tasks-list');
    if (state.tasks.length === 0) {
        container.innerHTML = '<div class="card">暂无同步任务，点击右上角「新建同步任务」开始配置。</div>';
        return;
    }
    container.innerHTML = state.tasks.map(t => {
        const rt = t.runtime || { status: 'STOPPED' };
        const running = ['RUNNING', 'STARTING', 'STOPPING'].includes(rt.status);
        const chips = (t.tables || []).slice(0, 12).map(tbl => `<span class="table-chip">${esc(tbl)}</span>`).join('')
            + ((t.tables || []).length > 12 ? `<span class="table-chip">+${t.tables.length - 12} 张表...</span>` : '');
        const cityBadge = t.cityTagColumn
            ? `<span class="badge badge-PASS">🏷️ ${esc(t.cityTagColumn)}=${esc(t.cityTagValue || '')}${t.appendCityTagToPrimaryKey ? ' (联合PK)' : ''}</span>`
            : '';
        return `
        <div class="task-card">
            <div class="task-head">
                <div class="task-title">
                    <span>${esc(t.name)}</span>
                    <span class="badge badge-${esc(rt.status)}">${esc(rt.status)}</span>
                    ${cityBadge}
                </div>
                <div class="task-actions">
                    ${running
                ? `<button class="btn btn-danger btn-sm" data-action="stop-task" data-id="${esc(t.id)}" ${rt.status === 'STOPPING' ? 'disabled' : ''}>⏹ 停止</button>`
                : `<button class="btn btn-secondary btn-sm" data-action="start-task" data-id="${esc(t.id)}">▶ 启动同步</button>`}
                    <button class="btn btn-outline btn-sm" data-action="clone-task" data-id="${esc(t.id)}">📋 克隆</button>
                    <button class="btn btn-outline btn-sm" data-action="yaml-task" data-id="${esc(t.id)}">📄 YAML</button>
                    <button class="btn btn-outline btn-sm" data-action="open-parity" data-id="${esc(t.id)}">对账</button>
                    <button class="btn btn-outline btn-sm" data-action="logs-task" data-id="${esc(t.id)}">📜 日志</button>
                    <button class="btn btn-outline btn-sm" data-action="edit-task" data-id="${esc(t.id)}" ${running ? 'disabled' : ''}>编辑</button>
                    <button class="btn btn-ghost btn-sm" data-action="delete-task" data-id="${esc(t.id)}">删除</button>
                </div>
            </div>
            <div class="task-meta">
                <span>源库: <strong>${esc(t.sourceName)}</strong></span>
                <span>目标库: <strong>${esc(t.sinkName)}</strong> / <code>${esc(t.targetDatabase)}</code></span>
                <span>同步表: <code>${(t.tables || []).length} 张</code></span>
                <span>模式: <code>${esc(t.startupMode)}</code></span>
                <span>DDL 演进: <code>${t.schemaChangeEnabled ? '开启' : '关闭'}</code></span>
                ${t.snapshotChunkSize > 0 ? `<span>快照分片: <code>${t.snapshotChunkSize} 行</code></span>` : ''}
                ${rt.flinkJobId ? `<span>作业 ID: <code>${esc(rt.flinkJobId)}</code></span>` : ''}
            </div>
            <div class="task-tables">${chips}</div>
            ${rt.errorMessage ? `<div class="alert-error">最近异常: ${esc(rt.errorMessage)}</div>` : ''}
        </div>`;
    }).join('');
    if (!silent) {
        await loadDashboard();
    }
}

async function openTaskModal(taskId) {
    const validSources = state.dataSources.filter(d => d.type !== 'starrocks');
    const validSinks = state.dataSources;
    if (validSources.length === 0 || validSinks.length === 0) {
        showToast('请先配置至少一个源数据源和一个目标数据源');
        return;
    }

    const srcSel = document.getElementById('task-source-id');
    const sinkSel = document.getElementById('task-sink-id');
    srcSel.innerHTML = validSources.map(d => `<option value="${esc(d.id)}">[${esc(d.type.toUpperCase())}] ${esc(d.name)}</option>`).join('');
    sinkSel.innerHTML = validSinks.map(d => `<option value="${esc(d.id)}">[${esc(d.type.toUpperCase())}] ${esc(d.name)}</option>`).join('');

    const existing = taskId ? state.tasks.find(t => t.id === taskId) : null;
    document.getElementById('task-modal-title').textContent = existing ? '编辑同步任务' : '新建实时同步任务';
    document.getElementById('task-id').value = existing ? existing.id : '';
    document.getElementById('task-name').value = existing ? existing.name : '达梦8实时同步任务';
    if (existing) {
        srcSel.value = existing.sourceId;
        sinkSel.value = existing.sinkId;
    }
    state.tableColumns = new Map(Object.entries(existing?.tableColumns || {}));
    state.customMappings = new Map(Object.entries(existing?.customMappings || {}));
    state.mappingList = [];
    document.getElementById('task-dlq').checked = !!existing?.dlqEnabled;
    state.selectedTables = new Set(existing ? (existing.tables || []) : []);
    state.editingTablePrimaryKeys = existing && existing.tablePrimaryKeys ? { ...existing.tablePrimaryKeys } : {};
    document.getElementById('task-prefix').value = existing ? (existing.tablePrefix || '') : 'dm8_';
    document.getElementById('task-startup-mode').value = existing ? (existing.startupMode || 'initial') : 'initial';
    document.getElementById('task-specific-scn').value = existing && existing.specificScn >= 0 ? existing.specificScn : '';
    document.getElementById('task-poll-ms').value = existing ? (existing.pollIntervalMs || 1000) : 1000;
    document.getElementById('task-flush-ms').value = existing ? (existing.flushIntervalMs || 2000) : 2000;
    document.getElementById('task-chunk-size').value = existing && existing.snapshotChunkSize !== undefined ? existing.snapshotChunkSize : 100000;
    document.getElementById('task-chunk-sleep-ms').value = existing && existing.snapshotChunkSleepMs !== undefined ? existing.snapshotChunkSleepMs : 0;
    document.getElementById('task-sink-batch-size').value = existing && existing.sinkBatchSize ? existing.sinkBatchSize : 1000;
    document.getElementById('task-replica').value = existing ? (existing.replicationNum || 1) : 1;
    document.getElementById('task-remote-flink').value = existing ? (existing.remoteFlinkCluster || '') : '';
    document.getElementById('task-city-col').value = existing ? (existing.cityTagColumn || '') : '';
    document.getElementById('task-city-val').value = existing ? (existing.cityTagValue || '') : '';
    document.getElementById('task-city-name-col').value = existing ? (existing.cityNameColumn || '') : '';
    document.getElementById('task-city-name-val').value = existing ? (existing.cityNameValue || '') : '';
    document.getElementById('task-city-pk').checked = existing ? existing.appendCityTagToPrimaryKey !== false : true;
    document.getElementById('task-custom-proj').value = existing ? (existing.customProjection || '') : '';
    document.getElementById('task-row-filter').value = existing ? (existing.rowFilter || '') : '';
    document.getElementById('task-schema-evolve').checked = existing ? !!existing.schemaChangeEnabled : true;
    document.getElementById('task-ignore-drop-col').checked = existing ? existing.ignoreDropColumn !== false : true;
    document.getElementById('task-auto-create-table').checked = existing ? existing.autoCreateTable !== false : true;
    document.getElementById('task-lower-case').checked = existing ? existing.lowerCaseTableName !== false : true;
    toggleSpecificScn();
    refreshMappingTables();
    displayMapping();

    document.getElementById('task-modal').classList.remove('hidden');
    await Promise.all([
        loadSourceTablesForTask(),
        loadSinkDatabasesForTask(existing ? existing.targetDatabase : 'ods_test')
    ]);
}

function toggleSpecificScn() {
    const mode = document.getElementById('task-startup-mode').value;
    document.getElementById('task-scn-group').classList.toggle('hidden', mode !== 'specific-offset');
}

async function loadSourceTablesForTask() {
    const sourceId = document.getElementById('task-source-id').value;
    const picker = document.getElementById('task-table-picker');
    picker.innerHTML = '正在连接达梦 8 实时拉取 Schema、表行数与主键信息...';
    try {
        const tables = await api(`/api/datasources/${sourceId}/tables`);
        if (document.getElementById('task-source-id').value !== sourceId) return;
        state.discoveredTables = tables;
        renderTaskTablePicker();
    } catch (e) {
        picker.innerHTML = `<div class="alert-error">拉取源表失败: ${esc(e.message)}</div>`;
    }
}

function renderTaskTablePicker() {
    refreshMappingTables();
    const q = (document.getElementById('table-search').value || '').trim().toLowerCase();
    const picker = document.getElementById('task-table-picker');
    const filtered = state.discoveredTables.filter(t => !q || t.fullName.toLowerCase().includes(q));
    if (filtered.length === 0) {
        picker.innerHTML = '<div style="padding:12px;color:var(--muted)">未匹配到表</div>';
    } else {
        picker.innerHTML = filtered.map(t => {
            const checked = state.selectedTables.has(t.fullName);
            const pkBadge = t.hasPrimaryKey
                ? `<span class="badge badge-PASS">PK: ${esc(t.primaryKeys.join(','))}</span>`
                : `<span class="badge badge-WARN">无主键</span>`;
            return `
            <label class="picker-item ${checked ? 'selected' : ''}">
                <input type="checkbox" ${checked ? 'checked' : ''} data-action="toggle-table" data-table="${esc(t.fullName)}">
                <div>
                    <div class="tbl-name">${esc(t.fullName)}</div>
                    <div class="tbl-sub">${t.columnCount} 列 · ${t.rowCount >= 0 ? t.rowCount + ' 行' : '-'} ${pkBadge}</div>
                </div>
            </label>`;
        }).join('');
    }
    document.getElementById('selected-table-count').textContent = state.selectedTables.size;
}

function toggleTablePick(fullName, checked) {
    if (checked) state.selectedTables.add(fullName);
    else state.selectedTables.delete(fullName);
    renderTaskTablePicker();
}

function selectTablesWithPk() {
    state.discoveredTables.forEach(t => {
        if (t.hasPrimaryKey && t.table !== 'LOG_MINING_FLUSH') {
            state.selectedTables.add(t.fullName);
        }
    });
    renderTaskTablePicker();
}

function clearSelectedTables() {
    state.selectedTables.clear();
    renderTaskTablePicker();
}

async function loadSinkDatabasesForTask(preferredDb = null) {
    const sinkId = document.getElementById('task-sink-id').value;
    const sel = document.getElementById('task-target-db');
    sel.innerHTML = '<option>加载中...</option>';
    try {
        const res = await api(`/api/datasources/${sinkId}/databases`);
        const dbs = res.databases || [];
        sel.innerHTML = dbs.map(db => `<option value="${esc(db)}">${esc(db)}</option>`).join('');
        if (preferredDb && dbs.includes(preferredDb)) {
            sel.value = preferredDb;
        }
        if (res.recommendedReplicationNum) {
            document.getElementById('task-replica').value = res.recommendedReplicationNum;
        }
    } catch (e) {
        sel.innerHTML = '<option value="ods_test">ods_test</option>';
    }
}

async function promptCreateSrDb() {
    const name = prompt('请输入新建的 StarRocks 目标数据库名（仅字母数字下划线）:');
    if (!name) return;
    const sinkId = document.getElementById('task-sink-id').value;
    try {
        await api(`/api/datasources/${sinkId}/databases`, {
            method: 'POST',
            body: JSON.stringify({ database: name.trim() })
        });
        showToast('数据库创建成功: ' + name.trim());
        await loadSinkDatabasesForTask(name.trim());
    } catch (e) {
        showToast('建库失败: ' + e.message);
    }
}

function collectTaskForm() {
    const scnRaw = document.getElementById('task-specific-scn').value;
    const chunkRaw = parseInt(document.getElementById('task-chunk-size').value, 10);
    const chunkSleepRaw = parseInt(document.getElementById('task-chunk-sleep-ms').value, 10);
    const sinkBatchRaw = parseInt(document.getElementById('task-sink-batch-size').value, 10);
    const tables = Array.from(state.selectedTables);
    const tablePrimaryKeys = {};
    const discoveredMap = new Map(state.discoveredTables.map(t => [t.fullName, t.primaryKeys || []]));
    tables.forEach(tbl => {
        if (discoveredMap.has(tbl) && discoveredMap.get(tbl).length > 0) {
            tablePrimaryKeys[tbl] = discoveredMap.get(tbl);
        } else if (state.editingTablePrimaryKeys && state.editingTablePrimaryKeys[tbl]) {
            tablePrimaryKeys[tbl] = state.editingTablePrimaryKeys[tbl];
        }
    });
    return {
        id: document.getElementById('task-id').value || null,
        name: document.getElementById('task-name').value.trim(),
        sourceId: document.getElementById('task-source-id').value,
        sinkId: document.getElementById('task-sink-id').value,
        tables,
        tablePrimaryKeys,
        tableColumns: Object.fromEntries([...state.tableColumns].filter(([table]) => state.selectedTables.has(table))),
        customMappings: Object.fromEntries([...state.customMappings].filter(([table]) => state.selectedTables.has(table))),
        dlqEnabled: document.getElementById('task-dlq').checked,
        targetDatabase: document.getElementById('task-target-db').value,
        tablePrefix: document.getElementById('task-prefix').value.trim(),
        lowerCaseTableName: document.getElementById('task-lower-case').checked,
        startupMode: document.getElementById('task-startup-mode').value,
        specificScn: scnRaw ? parseInt(scnRaw, 10) : -1,
        pollIntervalMs: parseInt(document.getElementById('task-poll-ms').value, 10) || 1000,
        flushIntervalMs: parseInt(document.getElementById('task-flush-ms').value, 10) || 2000,
        snapshotChunkSize: isNaN(chunkRaw) ? 100000 : Math.max(0, chunkRaw),
        snapshotChunkSleepMs: isNaN(chunkSleepRaw) ? 0 : Math.max(0, chunkSleepRaw),
        sinkBatchSize: isNaN(sinkBatchRaw) || sinkBatchRaw <= 0 ? 1000 : sinkBatchRaw,
        autoCreateTable: document.getElementById('task-auto-create-table').checked,
        ignoreDropColumn: document.getElementById('task-ignore-drop-col').checked,
        replicationNum: parseInt(document.getElementById('task-replica').value, 10) || 1,
        schemaChangeEnabled: document.getElementById('task-schema-evolve').checked,
        cityTagColumn: document.getElementById('task-city-col').value.trim(),
        cityTagValue: document.getElementById('task-city-val').value.trim(),
        cityNameColumn: document.getElementById('task-city-name-col').value.trim(),
        cityNameValue: document.getElementById('task-city-name-val').value.trim(),
        appendCityTagToPrimaryKey: document.getElementById('task-city-pk').checked,
        customProjection: document.getElementById('task-custom-proj').value.trim(),
        rowFilter: document.getElementById('task-row-filter').value.trim(),
        parallelism: 1,
        remoteFlinkCluster: document.getElementById('task-remote-flink').value.trim()
    };
}

async function previewTaskYaml() {
    const payload = collectTaskForm();
    if (payload.tables.length === 0) {
        showToast('请至少勾选一张源表');
        return;
    }
    const res = await api('/api/tasks/preview-yaml', { method: 'POST', body: JSON.stringify(payload) });
    openTextModal('实时管道 YAML 配置预览', res.yaml);
}

document.getElementById('task-form').addEventListener('submit', async e => {
    e.preventDefault();
    const payload = collectTaskForm();
    if (payload.tables.length === 0) {
        showToast('请至少勾选一张需要同步的达梦 8 表');
        return;
    }
    try {
        if (payload.id) {
            await api('/api/tasks/' + payload.id, { method: 'PUT', body: JSON.stringify(payload) });
        } else {
            await api('/api/tasks', { method: 'POST', body: JSON.stringify(payload) });
        }
        closeModal('task-modal');
        showToast('同步任务已保存');
        await refreshAll();
    } catch (err) {
        showToast('保存失败: ' + err.message);
    }
});

async function startTask(id) {
    try {
        await api(`/api/tasks/${id}/start`, { method: 'POST' });
        showToast('同步作业已提交启动');
        await loadTasks();
    } catch (e) {
        showToast('启动失败: ' + e.message);
    }
}

async function stopTask(id) {
    try {
        const result = await api(`/api/tasks/${id}/stop`, { method: 'POST' });
        showToast(result.status === 'STOPPING' ? '已提交停止请求' : '同步作业已结束');
        await loadTasks();
    } catch (e) {
        showToast('停止失败: ' + e.message);
    }
}

async function deleteTask(id) {
    if (!confirm('确定删除该同步任务吗？（运行中的作业将先被停止）')) return;
    await api('/api/tasks/' + id, { method: 'DELETE' });
    showToast('任务已删除');
    await refreshAll();
}

function showTaskYaml(id) {
    const t = state.tasks.find(x => x.id === id);
    if (t) openTextModal(`管道 YAML 配置 · ${t.name}`, t.generatedYaml || '无 YAML');
}

function openCloneTaskModal(id) {
    const t = state.tasks.find(x => x.id === id);
    if (!t) return;
    const validSources = state.dataSources.filter(d => d.type !== 'starrocks');
    const srcSel = document.getElementById('clone-source-id');
    srcSel.innerHTML = validSources.map(d => `<option value="${esc(d.id)}">[${esc(d.type.toUpperCase())}] ${esc(d.name)}</option>`).join('');
    srcSel.value = t.sourceId;
    document.getElementById('clone-source-task-id').value = t.id;
    document.getElementById('clone-template-name').value = `${t.name} (${(t.tables || []).length} 张表)`;
    document.getElementById('clone-task-name').value = `${t.name} - 副本`;
    document.getElementById('clone-city-val').value = '';
    document.getElementById('clone-city-name-val').value = '';
    document.getElementById('clone-target-db').value = '';
    document.getElementById('clone-table-prefix').value = '';
    document.getElementById('clone-modal').classList.remove('hidden');
}

document.getElementById('clone-form').addEventListener('submit', async e => {
    e.preventDefault();
    const id = document.getElementById('clone-source-task-id').value;
    try {
        await api(`/api/tasks/${id}/clone`, {
            method: 'POST',
            body: JSON.stringify({
                name: document.getElementById('clone-task-name').value.trim(),
                sourceId: document.getElementById('clone-source-id').value,
                cityTagValue: document.getElementById('clone-city-val').value.trim(),
                cityNameValue: document.getElementById('clone-city-name-val').value.trim(),
                targetDatabase: document.getElementById('clone-target-db').value.trim(),
                tablePrefix: document.getElementById('clone-table-prefix').value.trim()
            })
        });
        closeModal('clone-modal');
        showToast('已成功克隆同步任务');
        await refreshAll();
    } catch (err) {
        showToast('克隆失败: ' + err.message);
    }
});

async function showTaskLogs(id) {
    const rt = await api(`/api/tasks/${id}/logs`);
    const lines = (rt.logs && rt.logs.length) ? rt.logs.join('\n') : '暂无该任务日志';
    openTextModal(`任务日志 · ${rt.status}`, lines);
}

// ---- Monitor & StarRocks Verification ----

async function loadGlobalLogs() {
    try {
        const res = await api('/api/logs/recent');
        const box = document.getElementById('global-log-box');
        box.textContent = (res.logs && res.logs.length) ? res.logs.join('\n') : '暂无引擎日志，启动任意同步任务后将实时输出...';
        box.scrollTop = box.scrollHeight;
    } catch { }
}

function populateVerifySinks() {
    const sinks = state.dataSources;
    const sel = document.getElementById('verify-sink-id');
    const prev = sel.value;
    sel.innerHTML = sinks.map(d => `<option value="${esc(d.id)}">[${esc(d.type.toUpperCase())}] ${esc(d.name)}</option>`).join('');
    if (prev && sinks.some(d => d.id === prev)) sel.value = prev;
    if (sinks.length > 0) loadVerifyDatabases();
}

async function loadVerifyDatabases() {
    const sinkId = document.getElementById('verify-sink-id').value;
    if (!sinkId) return;
    try {
        const res = await api(`/api/datasources/${sinkId}/databases`);
        const sel = document.getElementById('verify-db');
        const prev = sel.value;
        sel.innerHTML = (res.databases || []).map(db => `<option value="${esc(db)}">${esc(db)}</option>`).join('');
        if (prev && res.databases.includes(prev)) sel.value = prev;
    } catch { }
}

async function runStarRocksVerify() {
    const sinkId = document.getElementById('verify-sink-id').value;
    const db = document.getElementById('verify-db').value;
    const tbl = document.getElementById('verify-table').value.trim();
    if (!sinkId || !db || !tbl) {
        showToast('请选择目标库并输入目标表名');
        return;
    }
    const sumEl = document.getElementById('verify-summary');
    const tableEl = document.getElementById('verify-result-table');
    sumEl.textContent = '查询中...';
    try {
        const res = await api(`/api/datasources/${sinkId}/preview?database=${encodeURIComponent(db)}&table=${encodeURIComponent(tbl)}`);
        sumEl.textContent = `✅ 表 ${db}.${tbl} 当前总行数：${res.rowCount}（下方展示前 ${res.rows.length} 条记录）`;
        const thead = '<thead><tr>' + res.columns.map(c => `<th>${esc(c)}</th>`).join('') + '</tr></thead>';
        const tbody = '<tbody>' + res.rows.map(r => '<tr>' + r.map(v => `<td>${esc(v === null ? 'NULL' : v)}</td>`).join('') + '</tr>').join('') + '</tbody>';
        tableEl.innerHTML = thead + tbody;
    } catch (e) {
        sumEl.textContent = '❌ 查询失败: ' + e.message;
        tableEl.innerHTML = '';
    }
}

// ---- Security & Users ----

document.getElementById('change-pwd-form').addEventListener('submit', async e => {
    e.preventDefault();
    try {
        await api('/api/auth/password', {
            method: 'POST',
            body: JSON.stringify({
                oldPassword: document.getElementById('old-pwd').value,
                newPassword: document.getElementById('new-pwd').value
            })
        });
        document.getElementById('old-pwd').value = '';
        document.getElementById('new-pwd').value = '';
        showToast('密码修改成功');
    } catch (err) {
        showToast('修改失败: ' + err.message);
    }
});

async function loadUsers() {
    if (!state.user || state.user.role !== 'ADMIN') return;
    const users = await api('/api/users');
    const tbody = document.querySelector('#users-table tbody');
    tbody.innerHTML = users.map(u => `
        <tr>
            <td><code>${esc(u.username)}</code></td>
            <td>${esc(u.displayName)}</td>
            <td><span class="badge badge-info">${esc(u.role)}</span></td>
            <td>${u.username === 'admin' ? '<span style="color:var(--muted)">系统内置</span>' : `<button class="btn btn-danger btn-sm" data-action="delete-user" data-id="${esc(u.username)}">删除</button>`}</td>
        </tr>`).join('');
}

document.getElementById('create-user-form').addEventListener('submit', async e => {
    e.preventDefault();
    try {
        await api('/api/users', {
            method: 'POST',
            body: JSON.stringify({
                username: document.getElementById('new-user-name').value.trim(),
                displayName: document.getElementById('new-user-display').value.trim(),
                role: document.getElementById('new-user-role').value,
                password: document.getElementById('new-user-pwd').value
            })
        });
        e.target.reset();
        showToast('用户创建成功');
        await loadUsers();
    } catch (err) {
        showToast('创建失败: ' + err.message);
    }
});

async function deleteUser(username) {
    if (!confirm('确定删除用户 ' + username + ' 吗？')) return;
    await api('/api/users/' + encodeURIComponent(username), { method: 'DELETE' });
    showToast('用户已删除');
    await loadUsers();
}

function refreshMappingTables() {
    const select = document.getElementById('mapping-table');
    const previous = select.value;
    select.replaceChildren(...Array.from(state.selectedTables, table => new Option(table, table)));
    if (state.selectedTables.has(previous)) select.value = previous;
    if (select.value !== previous) displayMapping();
}

function displayMapping() {
    const table = document.getElementById('mapping-table').value;
    document.getElementById('mapping-target').value = state.customMappings.get(table) || '';
    state.mappingList = Object.keys(state.tableColumns.get(table) || {});
    renderMappingColumns(table);
}

function renderMappingColumns(table) {
    const container = document.getElementById('mapping-columns');
    container.replaceChildren();
    const mapped = state.tableColumns.get(table);
    const keys = state.discoveredTables.find(item => item.fullName === table)?.primaryKeys
        || state.editingTablePrimaryKeys[table] || [];
    for (const source of state.mappingList) {
        const line = document.createElement('div');
        line.className = 'form-row';
        const included = document.createElement('input');
        included.type = 'checkbox';
        included.checked = !mapped || Object.hasOwn(mapped, source);
        included.disabled = keys.includes(source);
        const label = document.createElement('label');
        label.append(included, ' ' + source + (included.disabled ? '（主键）' : ''));
        const target = document.createElement('input');
        target.type = 'text';
        target.value = mapped?.[source] ?? source;
        target.disabled = !included.checked;
        target.setAttribute('aria-label', source + ' 的目标字段名');
        const save = () => {
            target.disabled = !included.checked;
            const active = Array.from(container.querySelectorAll('.form-row')).map(row => {
                const [checkbox, name] = row.querySelectorAll('input');
                return [row.dataset.source, checkbox.checked, name.value.trim()];
            });
            state.tableColumns.set(table, Object.fromEntries(active
                .filter(([, keep]) => keep).map(([field, , name]) => [field, name])));
        };
        included.addEventListener('change', save);
        target.addEventListener('input', save);
        line.dataset.source = source;
        line.append(label, target);
        container.append(line);
    }
}

async function loadMappingColumns() {
    const select = document.getElementById('mapping-table');
    const sourceId = document.getElementById('task-source-id').value;
    const table = select.value;
    if (!table) throw new Error('请先选择源表');
    const columns = await api('/api/datasources/' + encodeURIComponent(sourceId)
        + '/columns?table=' + encodeURIComponent(table));
    if (select.value !== table || document.getElementById('task-source-id').value !== sourceId) return;
    state.mappingList = columns;
    renderMappingColumns(table);
}

document.getElementById('mapping-table').addEventListener('change', displayMapping);
document.getElementById('mapping-target').addEventListener('input', event => {
    const table = document.getElementById('mapping-table').value;
    if (table) state.customMappings.set(table, event.target.value.trim());
});

function openParity(id) {
    const task = state.tasks.find(item => item.id === id);
    state.parityTask = id;
    state.parityRun = null;
    document.getElementById('parity-table').replaceChildren(...task.tables.map(table => new Option(table, table)));
    for (const id of ['parity-time-column', 'parity-from', 'parity-to']) {
        document.getElementById(id).value = '';
    }
    document.getElementById('parity-result').textContent = '';
    document.getElementById('heal-parity').disabled = true;
    document.getElementById('heal-parity').classList.toggle('hidden', state.user.role !== 'ADMIN');
    document.getElementById('parity-modal').classList.remove('hidden');
}

function parityPayload() {
    return {
        table: document.getElementById('parity-table').value,
        timeColumn: document.getElementById('parity-time-column').value.trim(),
        from: document.getElementById('parity-from').value,
        to: document.getElementById('parity-to').value
    };
}

async function runParity(heal) {
    const task = state.parityTask;
    const payload = parityPayload();
    if (heal) {
        if (!state.parityRun || state.parityRun.task !== task
            || state.parityRun.scope !== JSON.stringify(payload)) {
            throw new Error('对账条件已变更，请重新对账');
        }
        payload.keys = state.parityRun.keys;
        if (!confirm('修复当前结果中的 ' + payload.keys.length + ' 条记录？')) return;
    }
    const checkButton = document.getElementById('check-parity');
    const healButton = document.getElementById('heal-parity');
    const result = document.getElementById('parity-result');
    checkButton.disabled = true;
    healButton.disabled = true;
    state.parityRun = null;
    result.textContent = heal ? '正在补数…' : '正在对账…';
    try {
        const data = await api('/api/tasks/' + encodeURIComponent(task) + (heal ? '/heal' : '/parity'),
            { method: 'POST', body: JSON.stringify(payload) });
        if (task !== state.parityTask) return;
        if (heal) {
            result.textContent = `已补齐 ${data.inserted} 条，更新 ${data.updated} 条，跳过 ${data.unchangedOrMissing} 条。可重新对账验证。`;
            return;
        }
        const keys = data.keys.filter(row => row.state !== 'TARGET_ONLY').map(row => row.key);
        state.parityRun = { task, scope: JSON.stringify(payload), keys };
        healButton.disabled = keys.length === 0;
        const labels = { TARGET_ONLY: '仅目标存在', MISSING_TARGET: '目标缺失', DIFFERENT: '内容差异' };
        const details = data.keys.map(row => `${row.key}  ${labels[row.state]}`);
        const checksums = data.segments.map(segment => `${segment.firstKey} ～ ${segment.lastKey}
  源 ${segment.sourceRows} 行  ${segment.sourceChecksum}
  目标 ${segment.targetRows} 行  ${segment.targetChecksum}`);
        result.textContent = [`源 ${data.sourceRows} 行 · 目标 ${data.targetRows} 行 · 差异 ${data.differences} 条`,
            data.differences > data.keys.length ? '仅展示前 500 个差异主键。' : '', ...details, ...checksums].filter(Boolean).join('\n');
    } catch (error) {
        result.textContent = error.message;
    } finally {
        checkButton.disabled = false;
    }
}

function downloadJson(name, value) {
    const link = document.createElement('a');
    link.href = URL.createObjectURL(new Blob([JSON.stringify(value, null, 2)], { type: 'application/json' }));
    link.download = name;
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}

async function queryAudit(exportResult) {
    const query = new URLSearchParams();
    const username = document.getElementById('audit-user').value.trim();
    if (username) query.set('username', username);
    for (const endpoint of ['from', 'to']) {
        const value = document.getElementById('audit-' + endpoint).value;
        if (value) query.set(endpoint, new Date(value).getTime());
    }
    if (exportResult) query.set('export', 'true');
    const entries = await api('/api/audit?' + query);
    if (exportResult) {
        downloadJson('audit.json', entries);
    } else {
        openTextModal('操作审计（最近 500 条）', entries.map(e =>
            `${new Date(e.timestamp).toLocaleString()}  ${e.username || '匿名'}  ${e.ip}  ${e.action} ${e.resource}  ${e.status}`).join('\n') || '无匹配记录');
    }
}

document.getElementById('backup-file').addEventListener('change', async event => {
    const file = event.target.files[0];
    event.target.value = '';
    if (!file || !confirm('导入为新配置，保留现有任务。导入后请为新数据源填写密码。继续？')) return;
    try {
        const payload = JSON.parse(await file.text());
        const result = await api('/api/config/backup', { method: 'POST', body: JSON.stringify(payload) });
        showToast(`已导入 ${result.dataSources} 个数据源和 ${result.tasks} 个任务`);
        await refreshAll();
    } catch (error) {
        showToast(error.message);
    }
});

// ---- Modals ----

function openTextModal(title, content) {
    document.getElementById('text-modal-title').textContent = title;
    document.getElementById('text-modal-content').textContent = content;
    document.getElementById('text-modal').classList.remove('hidden');
}

function copyTextModal() {
    navigator.clipboard.writeText(document.getElementById('text-modal-content').textContent);
    showToast('已复制到剪贴板');
}

function closeModal(id) {
    document.getElementById(id).classList.add('hidden');
}

// ---- CSP-safe 集中式事件委托（杜绝内联 onclick/onchange DOM XSS 风险） ----
document.addEventListener('click', e => {
    const btn = e.target.closest('[data-action]');
    if (!btn) return;
    const action = btn.dataset.action;
    const id = btn.dataset.id;
    switch (action) {
        case 'open-ds-modal': openDataSourceModal('dameng'); break;
        case 'load-mapping-columns': loadMappingColumns().catch(error => showToast(error.message)); break;
        case 'clear-mapping-columns':
            state.tableColumns.delete(document.getElementById('mapping-table').value);
            displayMapping();
            break;
        case 'open-parity': openParity(id); break;
        case 'check-parity': runParity(false).catch(error => showToast(error.message)); break;
        case 'heal-parity': runParity(true).catch(error => showToast(error.message)); break;
        case 'query-audit': queryAudit(false).catch(error => showToast(error.message)); break;
        case 'export-audit': queryAudit(true).catch(error => showToast(error.message)); break;
        case 'export-backup':
            api('/api/config/backup').then(data => downloadJson('cdc-config.json', data))
                .catch(error => showToast(error.message));
            break;
        case 'import-backup': document.getElementById('backup-file').click(); break;
        case 'open-task-modal': openTaskModal(null); break;
        case 'toggle-theme': toggleTheme(); break;
        case 'refresh-captcha': loadCaptcha(); break;
        case 'refresh-logs': loadGlobalLogs(); break;
        case 'run-verify': runStarRocksVerify(); break;
        case 'close-modal': closeModal(btn.dataset.modal); break;
        case 'test-ds-form': testDataSourceForm(); break;
        case 'select-pk-tables': selectTablesWithPk(); break;
        case 'clear-tables': clearSelectedTables(); break;
        case 'reload-source-tables': loadSourceTablesForTask(); break;
        case 'create-target-db': promptCreateSrDb(); break;
        case 'preview-yaml': previewTaskYaml(); break;
        case 'copy-text-modal': copyTextModal(); break;
        case 'diag-ds': runDataSourceDiagnostic(id); break;
        case 'edit-ds': editDataSource(id); break;
        case 'delete-ds': deleteDataSource(id); break;
        case 'start-task': startTask(id); break;
        case 'stop-task': stopTask(id); break;
        case 'clone-task': openCloneTaskModal(id); break;
        case 'yaml-task': showTaskYaml(id); break;
        case 'logs-task': showTaskLogs(id); break;
        case 'edit-task': openTaskModal(id); break;
        case 'delete-task': deleteTask(id); break;
        case 'delete-user': deleteUser(id); break;
        default: break;
    }
});

document.addEventListener('change', e => {
    const el = e.target;
    if (el.dataset && el.dataset.action === 'toggle-table') {
        toggleTablePick(el.dataset.table, el.checked);
    }
});

document.getElementById('verify-sink-id').addEventListener('change', loadVerifyDatabases);
document.getElementById('ds-type').addEventListener('change', () => onDataSourceTypeChange(false));
document.getElementById('task-source-id').addEventListener('change', () => {
    state.selectedTables.clear();
    state.editingTablePrimaryKeys = {};
    state.tableColumns.clear();
    state.customMappings.clear();
    state.discoveredTables = [];
    refreshMappingTables();
    loadSourceTablesForTask();
});
document.getElementById('task-sink-id').addEventListener('change', () => loadSinkDatabasesForTask());
document.getElementById('task-startup-mode').addEventListener('change', toggleSpecificScn);
document.getElementById('table-search').addEventListener('input', renderTaskTablePicker);

initTheme();
initAuth();
