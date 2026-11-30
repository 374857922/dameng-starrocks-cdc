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
    oceanbase: { label: 'OceanBase (MySQL 租户 · 源/目标)', badge: 'badge-sr', port: 2881, user: '', db: '', dbLabel: 'MySQL 租户数据库名' },
    tidb: { label: 'TiDB (CDC 源 / 目标)', badge: 'badge-sr', port: 4000, user: '', db: '', dbLabel: '数据库名' },
    mariadb: { label: 'MariaDB 10.x (源/目标)', badge: 'badge-sr', port: 3306, user: '', db: '', dbLabel: '数据库名' },
    mongodb: { label: 'MongoDB (CDC 源)', badge: 'badge-pg', port: 27017, user: '', db: '', dbLabel: 'MongoDB 数据库名' },
    oracle: { label: 'Oracle (源库)', badge: 'badge-dm', port: 1521, user: '', db: '', dbLabel: 'Oracle 服务名' },
    db2: { label: 'IBM Db2 (CDC 源)', badge: 'badge-dm', port: 50000, user: 'db2inst1', db: '', dbLabel: 'Db2 数据库名' },
    vitess: { label: 'Vitess (CDC 源)', badge: 'badge-mysql', port: 15306, portLabel: 'VTGate MySQL 端口 (默认 15306，用于选表)', user: '', db: '', dbLabel: 'Keyspace' },
    kafka: { label: 'Kafka (目标)', badge: 'badge-sr', port: 9092, user: '', db: '', dbLabel: 'Kafka Topic' },
    doris: { label: 'Apache Doris (目标)', badge: 'badge-sr', port: 9030, user: 'root', db: '', dbLabel: '数据库名' },
    starrocks: { label: 'StarRocks (目标数仓)', badge: 'badge-sr', port: 9030, user: 'root', db: '', dbLabel: '数据库名' },
    paimon: { label: 'Apache Paimon (湖仓目标)', badge: 'badge-sr', port: 9083, portLabel: 'Hive Metastore 端口 (默认 9083)', user: '', db: '', dbLabel: '' },
    iceberg: { label: 'Apache Iceberg (湖仓目标)', badge: 'badge-sr', port: 9083, portLabel: 'Hive Metastore 端口 (默认 9083)', user: '', db: '', dbLabel: '' },
    hudi: { label: 'Apache Hudi (湖仓目标)', badge: 'badge-sr', port: 0, user: '', db: '', dbLabel: '' },
    fluss: { label: 'Apache Fluss (目标)', badge: 'badge-sr', port: 9123, user: '', db: '', dbLabel: '' },
    elasticsearch: { label: 'Elasticsearch (目标)', badge: 'badge-sr', port: 9200, user: '', db: '7', dbLabel: 'Elasticsearch 主版本 (6/7/8)' },
    maxcompute: { label: '阿里云 MaxCompute (目标)', badge: 'badge-sr', port: 0, user: '', db: '', dbLabel: 'MaxCompute 项目名' }
};

const CAPTURE_ENGINES = {
    dameng: [['debezium', 'Debezium（需安装 DM8 适配器）']],
    tidb: [['', 'TiCDC + Kafka 全量交接'], ['tidb-cdc', '官方 TiDB CDC（TiKV 直连，单表）']]
};
const SINK_ONLY_TYPES = ['starrocks', 'kafka', 'doris', 'paimon', 'iceberg', 'hudi', 'fluss', 'elasticsearch', 'maxcompute'];
const SOURCE_ONLY_TYPES = ['oracle', 'mongodb', 'db2', 'vitess'];
const NON_JDBC_SINKS = ['kafka', 'paimon', 'iceberg', 'hudi', 'fluss', 'elasticsearch', 'maxcompute'];
const URI_TYPES = ['paimon', 'iceberg', 'hudi', 'maxcompute'];
const NO_HOST_TYPES = ['hudi', 'maxcompute'];

function filterList(container, search, count, status = '') {
    const terms = search.trim().toLowerCase().split(/\s+/).filter(Boolean);
    const cards = [...container.querySelectorAll('[data-list-search]')];
    let visible = 0;
    for (const card of cards) {
        card.hidden = (status !== '' && card.dataset.listStatus !== status)
            || !terms.every(term => card.dataset.listSearch.includes(term));
        if (!card.hidden) visible++;
    }
    const label = `显示 ${visible} / ${cards.length} 项`;
    if (count.textContent !== label) count.textContent = label;
    const empty = container.querySelector('.list-empty');
    if (empty) empty.hidden = visible !== 0;
}

function filterDataSources() {
    filterList(document.getElementById('datasources-grid'), document.getElementById('datasources-search').value,
        document.getElementById('datasources-count'));
}

function filterTasks() {
    filterList(document.getElementById('tasks-list'), document.getElementById('tasks-search').value,
        document.getElementById('tasks-count'), document.getElementById('tasks-status-filter').value);
}

async function loadDataSources() {
    state.dataSources = await api('/api/datasources');
    const grid = document.getElementById('datasources-grid');
    grid.innerHTML = state.dataSources.map(ds => {
        const meta = DB_META[ds.type] || { label: ds.type, badge: 'badge-info' };
        const isSr = ds.type === 'starrocks';
        return `
        <article class="ds-card" data-list-search="${esc([ds.name, ds.id, ds.host, ds.databaseName, meta.label, ds.type].join(' ').toLowerCase())}">
            <div class="ds-card-top">
                <h3>${esc(ds.name)}</h3>
                <span class="badge ${meta.badge}">${esc(meta.label)}</span>
            </div>
            <dl class="ds-meta">
                ${ds.host ? `<dt>地址</dt><dd><code>${esc(ds.host)}${ds.port ? ':' + esc(ds.port) : ''}</code></dd>` : ''}
                ${isSr && ds.loadUrl ? `<dt>Stream Load</dt><dd><code>${esc(ds.loadUrl)}</code></dd>` : ''}
                ${ds.username ? `<dt>账号</dt><dd>${esc(ds.username)}</dd>` : ''}
                ${!isSr && ds.databaseName ? `<dt>数据库</dt><dd>${esc(ds.databaseName)}</dd>` : ''}
                <dt>ID</dt><dd><code>${esc(ds.id)}</code></dd>
            </dl>
            ${ds.description ? `<p class="ds-description">${esc(ds.description)}</p>` : ''}
            <div class="ds-actions">
                <button class="btn btn-secondary btn-sm" data-action="diag-ds" data-id="${esc(ds.id)}">🩺 CDC/Binlog 参数体检</button>
                <button class="btn btn-outline btn-sm" data-action="edit-ds" data-id="${esc(ds.id)}">编辑</button>
                <button class="btn btn-danger btn-sm" data-action="delete-ds" data-id="${esc(ds.id)}">删除</button>
            </div>
        </article>`;
    }).join('') + `<p class="list-empty">${state.dataSources.length ? '未找到匹配的数据源' : '暂无数据源，点击「新增数据源」开始配置。'}</p>`;
    filterDataSources();
}

function refreshJdbcParameters(type) {
    const group = document.getElementById('ds-jdbc-group');
    const textarea = document.getElementById('ds-jdbc-parameters');
    const common = 'connectTimeout=5000\nsocketTimeout=30000';
    const example = {
        dameng: common,
        mysql: common + '\nsslMode=REQUIRED',
        postgres: 'connectTimeout=5\nsocketTimeout=30\nsslmode=require',
        kingbase: 'connectTimeout=5\nsocketTimeout=30',
        sqlserver: 'loginTimeout=5\nsocketTimeout=30000\nencrypt=true',
        oracle: 'oracle.net.CONNECT_TIMEOUT=5000\noracle.jdbc.ReadTimeout=30000',
        db2: 'loginTimeout=5'
    };
    const supported = type in example || ['mariadb', 'oceanbase', 'tidb', 'vitess', 'starrocks', 'doris'].includes(type);
    group.classList.toggle('hidden', !supported);
    if (textarea.dataset.type !== type) textarea.value = '';
    textarea.dataset.type = type;
    textarea.placeholder = supported ? (example[type] || common) : '';
    document.getElementById('ds-jdbc-hint').textContent =
        '留空使用默认配置。用于 JDBC 检查、查询和支持 JDBC URL 的写入。独立 CDC 采集器有自己的连接配置。';
}

function onDataSourceTypeChange(isEdit = false) {
    const type = document.getElementById('ds-type').value;
    const meta = DB_META[type] || DB_META.dameng;
    const engines = CAPTURE_ENGINES[type];
    document.getElementById('ds-capture-engine').innerHTML = (engines || [])
        .map(([value, label]) => `<option value="${value}">${esc(label)}</option>`).join('');
    document.getElementById('ds-capture-group').classList.toggle('hidden', !engines);
    const isSr = type === 'starrocks';
    const isKafka = type === 'kafka';
    const isUri = URI_TYPES.includes(type);
    const isMaxCompute = type === 'maxcompute';
    const noCredentials = isKafka || ['paimon', 'iceberg', 'hudi'].includes(type);
    document.getElementById('ds-host-row').classList.toggle('hidden', NO_HOST_TYPES.includes(type));
    document.getElementById('ds-host').required = !isUri;
    document.getElementById('ds-port').required = !isUri;
    document.getElementById('ds-host-label').textContent = isUri ? 'Hive Metastore 主机（留空使用文件系统 Catalog）' : '主机地址 (IP/域名)';
    document.getElementById('ds-user').required = !noCredentials && !['mongodb', 'vitess', 'elasticsearch', 'fluss'].includes(type);
    document.getElementById('ds-user').disabled = noCredentials;
    document.getElementById('ds-pass').disabled = noCredentials;
    document.getElementById('ds-user-label').textContent = isMaxCompute ? 'AccessKey ID' : '账号';
    document.getElementById('ds-pass-label').textContent = isMaxCompute ? 'AccessKey Secret (编辑留空保持不变)' : '密码 (编辑留空或 ****** 保持不变)';
    document.getElementById('ds-dbname').required = isKafka || ['oracle', 'mongodb', 'db2', 'vitess', 'maxcompute'].includes(type);
    document.getElementById('ds-port-label').textContent = isSr ? 'StarRocks FE 查询端口 (默认 9030)' : (meta.portLabel || `服务端口 (默认 ${meta.port})`);
    document.getElementById('ds-db-label').textContent = meta.dbLabel;
    document.getElementById('ds-dm-db-group').classList.toggle('hidden', isSr || !meta.dbLabel);
    document.getElementById('ds-uri-group').classList.toggle('hidden', !isUri);
    document.getElementById('ds-uri-label').textContent = isMaxCompute ? 'MaxCompute Endpoint（http(s):// 开头）' : '仓库路径（本地路径或 hdfs://、s3://、oss:// 等 URI）';
    document.getElementById('ds-uri').required = isUri;
    if (!isEdit) {
        document.getElementById('ds-host').value = isUri ? '' : (document.getElementById('ds-host').value || '127.0.0.1');
        document.getElementById('ds-port').value = meta.port;
        document.getElementById('ds-user').value = meta.user;
        document.getElementById('ds-dbname').value = meta.db;
        document.getElementById('ds-uri').value = '';
    }
    refreshEndpointFields(isEdit);
    refreshJdbcParameters(type);
}

function refreshEndpointFields(isEdit = false) {
    const type = document.getElementById('ds-type').value;
    const tiDbCdc = type === 'tidb' && document.getElementById('ds-capture-engine').value === 'tidb-cdc';
    const isDoris = type === 'doris';
    const isOceanBase = type === 'oceanbase';
    const isVitess = type === 'vitess';
    document.getElementById('ds-load-label').textContent = isOceanBase ? 'Binlog 接入地址（作为源库时必填）'
        : isDoris ? 'Doris FE HTTP 地址（如 127.0.0.1:8030）'
        : isVitess ? 'VTGate gRPC 地址（如 127.0.0.1:15991）'
        : tiDbCdc ? 'PD 地址（host:2379，多个用逗号分隔）' : 'Stream Load 地址 (推荐 BE 8040)';
    const loadUrl = document.getElementById('ds-loadurl');
    loadUrl.required = isDoris || isVitess || tiDbCdc;
    loadUrl.placeholder = isVitess ? '127.0.0.1:15991' : tiDbCdc ? '127.0.0.1:2379' : isDoris ? '127.0.0.1:8030' : '127.0.0.1:8040';
    if (!isEdit) {
        loadUrl.value = { starrocks: '127.0.0.1:8040', doris: '127.0.0.1:8030' }[type] || '';
    }
    document.getElementById('ds-sr-load-group').classList.toggle('hidden',
        !['starrocks', 'doris', 'oceanbase', 'vitess'].includes(type) && !tiDbCdc);
}

async function openDataSourceModal(type, existing = null) {
    let capabilities;
    try {
        capabilities = await api('/api/health');
    } catch (error) {
        showToast(error.message);
        return;
    }
    const core = capabilities.edition === 'core';
    const supported = new Set(capabilities.allowedDataSourceTypes || []);
    const select = document.getElementById('ds-type');
    for (const option of select.options) {
        const unavailable = core && !supported.has(option.value);
        option.hidden = unavailable && option.value !== existing?.type;
        option.disabled = unavailable && option.value !== existing?.type;
    }
    const hint = document.getElementById('ds-edition-hint');
    hint.classList.remove('hidden');
    hint.textContent = core
        ? (existing && !supported.has(existing.type)
            ? '精简版未包含此数据源的连接器。请切换到完整版后使用。'
            : '精简版支持达梦、金仓、MySQL、PostgreSQL、SQL Server、MongoDB CDC 源和 StarRocks。其他类型请使用完整版。')
        : '完整版 · 可选择全部已配置的数据源类型。';
    let selType = existing ? existing.type : (type || 'dameng');
    if (!existing && core && !supported.has(selType)) {
        selType = select.querySelector('option:not(:disabled)')?.value || '';
    }
    document.getElementById('ds-modal-title').textContent = existing ? '编辑数据源' : '新增数据源';
    document.getElementById('ds-id').value = existing ? existing.id : '';
    document.getElementById('ds-type').value = selType;
    document.getElementById('ds-type').disabled = !!existing;
    onDataSourceTypeChange(!!existing);
    document.getElementById('ds-capture-engine').value = existing?.captureEngine
        || (CAPTURE_ENGINES[selType] || [['']])[0][0];
    document.getElementById('ds-name').value = existing ? existing.name : '';
    document.getElementById('ds-host').value = existing ? existing.host : (URI_TYPES.includes(selType) ? '' : '127.0.0.1');
    if (existing) {
        document.getElementById('ds-port').value = existing.port;
        document.getElementById('ds-dbname').value = existing.databaseName || '';
        document.getElementById('ds-loadurl').value = existing.loadUrl || '';
        document.getElementById('ds-uri').value = existing.uri || '';
        document.getElementById('ds-user').value = existing.username;
    }
    refreshEndpointFields(!!existing);
    document.getElementById('ds-timezone').value=existing?.serverTimeZone || 'Asia/Shanghai';
    const jdbcParameters = Object.entries(existing?.jdbcParameters || {});
    document.getElementById('ds-jdbc-group').open = jdbcParameters.length > 0;
    document.getElementById('ds-jdbc-parameters').value = jdbcParameters.map(([key, value]) => key + '=' + value).join('\n');
    document.getElementById('ds-pass').value = existing ? '******' : '';
    document.getElementById('ds-desc').value = existing ? (existing.description || '') : '';
    document.getElementById('ds-inline-diag').classList.add('hidden');
    document.getElementById('ds-modal').classList.remove('hidden');
}

function editDataSource(id) {
    const ds = state.dataSources.find(d => d.id === id);
    if (ds) openDataSourceModal(ds.type, ds);
}

function readJdbcParameters() {
    if (document.getElementById('ds-jdbc-group').classList.contains('hidden')) return {};
    const parameters = new Map();
    const names = new Set();
    for (const line of document.getElementById('ds-jdbc-parameters').value.split(/\r?\n/)) {
        if (!line.trim()) continue;
        const match = /^([A-Za-z][A-Za-z0-9.]*)\s*=\s*([A-Za-z0-9_.-]+)$/.exec(line.trim());
        if (!match) throw new Error('JDBC 参数每行填写 参数名=值，例如 connectTimeout=5000');
        const [, name, value] = match;
        if (names.has(name.toLowerCase())) throw new Error('重复的 JDBC 参数：' + name);
        names.add(name.toLowerCase());
        parameters.set(name, value);
    }
    return Object.fromEntries(parameters);
}

function collectDataSourceForm() {
    return {
        id: document.getElementById('ds-id').value || null,
        type: document.getElementById('ds-type').value,
        captureEngine: CAPTURE_ENGINES[document.getElementById('ds-type').value]
            ? (document.getElementById('ds-capture-engine').value || null) : null,
        name: document.getElementById('ds-name').value.trim(),
        host: document.getElementById('ds-host').value.trim(),
        port: parseInt(document.getElementById('ds-port').value, 10) || 0,
        databaseName: document.getElementById('ds-dbname').value.trim(),
        serverTimeZone: document.getElementById('ds-timezone').value.trim(),
        jdbcParameters: readJdbcParameters(),
        loadUrl: document.getElementById('ds-sr-load-group').classList.contains('hidden') ? '' : document.getElementById('ds-loadurl').value.trim(),
        uri: URI_TYPES.includes(document.getElementById('ds-type').value) ? document.getElementById('ds-uri').value.trim() : '',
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
    try {
        const payload = collectDataSourceForm();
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
    const expanded = new Set([...container.querySelectorAll('.task-more[open]')].map(el => el.dataset.id));
    container.innerHTML = state.tasks.map(t => {
        const rt = t.runtime || { status: 'STOPPED' };
        const running = ['RUNNING', 'STARTING', 'RESTARTING', 'FAILING', 'STOPPING', 'UNKNOWN'].includes(rt.status);
        const statusLabel = {
            STARTING: '启动中', RUNNING: '运行中', RESTARTING: '恢复中',
            FAILING: '故障处理中', STOPPING: '停止中', STOPPED: '已停止',
            FAILED: '失败', FINISHED: '已完成', UNKNOWN: '状态未知（禁止重复启动）'
        }[rt.status] || rt.status;
        const capturePhase = {
            CONNECTING: '正在连接源库',
            SNAPSHOTTING: '全量快照中',
            SNAPSHOT_COMPLETE: '全量采集完成',
            STREAMING: '增量采集中'
        }[rt.capturePhase];
        const tiDbDraft = state.dataSources.some(d => d.id === t.sourceId && d.type === 'tidb' && d.captureEngine !== 'tidb-cdc');
        const handoff = t.tiDbHandoff;
        const handoffStatus = handoff?.confirmedAt ? '已确认导入' : handoff ? '待确认导入' : '未准备';
        const canManageHandoff = tiDbDraft && state.user?.role === 'ADMIN';
        const chips = (t.tables || []).slice(0, 12).map(tbl => `<span class="table-chip">${esc(tbl)}</span>`).join('')
            + ((t.tables || []).length > 12 ? `<span class="table-chip">+${t.tables.length - 12} 张表...</span>` : '');
        const cityBadge = t.cityTagColumn
            ? `<span class="badge badge-PASS">🏷️ ${esc(t.cityTagColumn)}=${esc(t.cityTagValue || '')}${t.appendCityTagToPrimaryKey ? ' (联合PK)' : ''}</span>`
            : '';
        const nextStart = rt.positionManaged === false
            ? '<span>同步位点: <code>远程集群自行管理</code></span>'
            : rt.positionError
                ? `<span>同步位点: <code>${esc(rt.positionError)}</code></span>`
                : rt.positionResetPending
                    ? '<span>下次启动: <code>配置已变化，旧位点保留；请还原配置或由管理员重置</code></span>'
                    : rt.resumeCheckpointId != null
                        ? `<span>下次启动: 从检查点 <code>#${esc(rt.resumeCheckpointId)}</code> (${esc(new Date(rt.resumeCheckpointTime).toLocaleString())}) 恢复</span>`
                        : `<span>下次启动: <code>按 ${esc(t.startupMode)} 全新开始</code></span>`;
        const canResetPosition = state.user?.role === 'ADMIN' && !running && rt.positionManaged !== false
            && (rt.resumeCheckpointId != null || rt.positionResetPending);
        return `
        <article class="task-card" data-list-status="${esc(rt.status)}"
            data-list-search="${esc([t.name, t.sourceName, t.sinkName, t.targetDatabase, ...(t.tables || [])].join(' ').toLowerCase())}">
            <div class="task-head">
                <div class="task-title">
                    <h3>${esc(t.name)}</h3>
                    <span class="badge badge-${esc(rt.status)}" title="${esc(rt.flinkStatus || rt.status)}">${esc(statusLabel)}</span>
                    ${capturePhase ? `<span class="badge">Debezium · ${esc(capturePhase)}</span>` : ''}
                    ${cityBadge}
                    ${tiDbDraft ? `<span class="badge">TiDB 全量交接 · ${esc(handoffStatus)}</span>` : ''}
                </div>
                <div class="task-actions">
                    ${canManageHandoff && !handoff?.confirmedAt ? `<button class="btn btn-outline btn-sm" data-action="tidb-handoff" data-id="${esc(t.id)}">${handoff ? '确认全量导入' : '准备全量交接'}</button>` : ''}
                    ${tiDbDraft && !handoff?.confirmedAt && !running ? '' : running
                ? `<button class="btn btn-danger btn-sm" data-action="stop-task" data-id="${esc(t.id)}" ${rt.status === 'STOPPING' ? 'disabled' : ''}>⏹ 停止</button>`
                : `<button class="btn btn-secondary btn-sm" data-action="start-task" data-id="${esc(t.id)}">▶ 启动同步</button>`}
                    ${state.user?.role==='ADMIN'&&t.postgresFencing&&t.workerNode==='AUTO'&&rt.workerNode&&(!running||rt.migrationState==='PENDING')?`<button class="btn btn-outline btn-sm" data-action="migrate-task" data-id="${esc(t.id)}">${rt.migrationState==='PENDING'?'重试迁移':'迁移节点'}</button>`:''}
                    ${state.dataSources.some(d => (d.id === t.sinkId && ['doris', ...NON_JDBC_SINKS].includes(d.type)) || (d.id === t.sourceId && ['oracle', 'mongodb', 'tidb', 'db2', 'vitess'].includes(d.type)))
                        ? '' : `<button class="btn btn-outline btn-sm" data-action="open-parity" data-id="${esc(t.id)}">对账</button>`}
                    <button class="btn btn-outline btn-sm" data-action="logs-task" data-id="${esc(t.id)}">任务诊断</button>
                    <button class="btn btn-outline btn-sm" data-action="edit-task" data-id="${esc(t.id)}" ${running ? 'disabled' : ''}>编辑</button>
                    <details class="task-more" data-id="${esc(t.id)}" ${expanded.has(t.id) ? 'open' : ''}>
                        <summary class="btn btn-outline btn-sm">更多操作</summary>
                        <div class="task-more-actions">
                            <button class="btn btn-outline btn-sm" data-action="clone-task" data-id="${esc(t.id)}">📋 克隆</button>
                            ${tiDbDraft ? '' : `<button class="btn btn-outline btn-sm" data-action="yaml-task" data-id="${esc(t.id)}">📄 YAML</button>`}
                            ${canResetPosition ? `<button class="btn btn-ghost btn-sm" data-action="reset-position" data-id="${esc(t.id)}">重置同步位点</button>` : ''}
                            ${state.user?.role==='ADMIN'&&rt.remoteGuarded&&rt.status==='UNKNOWN'?`<button class="btn btn-danger btn-sm" data-action="confirm-remote-stopped" data-id="${esc(t.id)}">确认远程已终止</button>`:''}
                            <button class="btn btn-ghost btn-sm" data-action="delete-task" data-id="${esc(t.id)}">删除</button>
                        </div>
                    </details>
                </div>
            </div>
            <div class="task-route">
                <span><small>源库</small><strong>${esc(t.sourceName)}</strong></span>
                <span class="task-route-arrow" aria-hidden="true">→</span>
                <span><small>目标库</small><strong>${esc(t.sinkName)}</strong>${t.targetDatabase ? `<code>${esc(t.targetDatabase)}</code>` : ''}</span>
                <span class="task-table-count">同步 ${(t.tables || []).length} 张表</span>
            </div>
            <div class="task-meta">
                ${rt.captureCheckpointId != null ? `<span>已确认位点的检查点 <code>#${esc(rt.captureCheckpointId)}</code></span>` : ''}
                ${nextStart}
                <span>模式: <code>${esc(t.startupMode)}</code></span>
                <span>执行: <code>${esc(rt.workerNode || (t.workerNode ? 'Worker '+t.workerNode : t.remoteFlinkCluster ? '远程 Flink' : '内置'))}</code></span>
                ${t.postgresFencing ? `<span>Fencing: <code>${esc(rt.leaseState||'未运行')}${rt.leaseEpoch?' / '+esc(rt.leaseEpoch):''}</code></span>` : ''}
                <span>DDL 演进: <code>${t.schemaChangeEnabled ? '开启' : '关闭'}</code></span>
                ${t.snapshotChunkSize > 0 ? `<span>快照分片: <code>${t.snapshotChunkSize} 行</code></span>` : ''}
                ${rt.flinkJobId ? `<span>作业 ID: <code>${esc(rt.flinkJobId)}</code></span>` : ''}
            </div>
            <div class="task-tables">${chips}</div>
            ${rt.errorMessage ? `<div class="alert-error">最近异常: ${esc(rt.errorMessage)}</div>` : ''}
        </article>`;
    }).join('') + `<p class="list-empty">${state.tasks.length ? '未找到匹配的同步任务' : '暂无同步任务，点击「新建同步任务」开始配置。'}</p>`;
    filterTasks();
    if (!silent) {
        await loadDashboard();
    }
}

async function migrateWorkerTask(id){
    const rt=await api('/api/tasks/'+encodeURIComponent(id)+'/logs');
    const nodes=await api('/api/workers');
    const options=nodes.filter(n=>n.id!==rt.workerNode&&!n.maintenance&&n.status==='ONLINE').map(n=>n.id);
    const destination=rt.migrationTarget||prompt('目标 Worker ID（在线候选：'+options.join(', ')+'）');
    if(!destination)return;
    if(!confirm('迁移会永久封存原节点任务；仅允许已停止、共享检查点一致的 PostgreSQL 隔离任务。失败只能重试原目标，不会自动回退。继续？'))return;
    const result=await api('/api/tasks/'+encodeURIComponent(id)+'/migrate',{method:'POST',body:JSON.stringify({destination,confirm:'YES'})});
    showToast(result.migrationState==='PENDING'?'迁移待确认，请修复节点后重试同一目标':'迁移请求已返回，请确认目标归属和状态后手动启动');
    await refreshAll();
}
async function refreshWorkers(){
    const nodes=await api('/api/workers');
    const target=document.getElementById('workers-status');
    target.replaceChildren();
    if(!nodes.length){target.textContent='未配置独立 Worker';return;}
    const size=v=>Number.isFinite(v)?(v/1073741824).toFixed(2)+' GiB':'未知';
    const percent=v=>Number.isFinite(v)?(v*100).toFixed(1)+'%':'未知';
    for(const n of nodes){
        const block=document.createElement('div'), label=document.createElement('p');
        const m=n.metrics||{};
        label.textContent=n.id+' | '+n.status+(n.maintenance?' | 维护排空（禁止新启动）':'')+
            ' | '+(n.status==='ONLINE'?n.active+'/'+n.capacity:'容量未知')+
            ' | 最近成功 '+(n.lastSeenAt?new Date(n.lastSeenAt).toLocaleString():'无');
        const details=document.createElement('p');
        details.textContent='CPU '+percent(m.cpuLoad)+' / JVM CPU '+percent(m.processCpuLoad)+
            ' | 内存剩余 '+size(m.memoryFree)+' / '+size(m.memoryTotal)+
            ' | 堆 '+size(m.heapUsed)+' / '+size(m.heapMax)+' | 磁盘剩余 '+size(m.diskUsable);
        block.append(label,details);
        if(state.user?.role==='ADMIN'){
            const button=document.createElement('button');button.className='btn btn-outline btn-sm';
            button.textContent=n.maintenance?'恢复接单':'进入维护';
            button.addEventListener('click',async()=>{
                if(!confirm(n.maintenance?'允许此节点重新接单？':'禁止新启动及原任务重启，已有任务继续运行，需手动停止完成排空。继续？'))return;
                button.disabled=true;
                try{await api('/api/workers/'+encodeURIComponent(n.id)+'/maintenance',{method:'PUT',body:JSON.stringify({enabled:!n.maintenance})});
                    await refreshWorkers();}catch(e){showToast(e.message);button.disabled=false;}
            });block.append(button);
        }
        target.append(block);
    }
}
async function openTaskModal(taskId) {
    const validSources = state.dataSources.filter(d => !SINK_ONLY_TYPES.includes(d.type) && (d.type !== 'oceanbase' || d.loadUrl));
    const validSinks = state.dataSources.filter(d => !SOURCE_ONLY_TYPES.includes(d.type));
    if (validSources.length === 0 || validSinks.length === 0) {
        showToast('请先配置至少一个源数据源和一个目标数据源');
        return;
    }

    const srcSel = document.getElementById('task-source-id');
    const sinkSel = document.getElementById('task-sink-id');
    srcSel.innerHTML = validSources.map(d => `<option value="${esc(d.id)}">[${esc(d.type.toUpperCase())}] ${esc(d.name)}</option>`).join('');
    sinkSel.innerHTML = validSinks.map(d => `<option value="${esc(d.id)}">[${esc(d.type.toUpperCase())}] ${esc(d.name)}</option>`).join('');

    const existing = taskId ? state.tasks.find(t => t.id === taskId) : null;
    document.querySelectorAll('#task-form details').forEach(panel => { panel.open = false; });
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
    document.getElementById('task-allow-keyless').checked = !!existing?.allowKeyless;
    const fence=document.getElementById('task-postgres-fence');
    fence.checked=!!existing?.postgresFencing;
    fence.disabled=state.user?.role!=='ADMIN'||!!existing?.postgresFencing;
    state.selectedTables = new Set(existing ? (existing.tables || []) : []);
    state.editingTablePrimaryKeys = existing && existing.tablePrimaryKeys ? { ...existing.tablePrimaryKeys } : {};
    document.getElementById('task-prefix').value = existing ? (existing.tablePrefix || '') : 'dm8_';
    document.getElementById('task-startup-mode').value = existing ? (existing.startupMode || 'initial') : 'initial';
    document.getElementById('task-specific-scn').value = existing && existing.specificScn >= 0 ? existing.specificScn : '';
    document.getElementById('task-poll-ms').value = existing ? (existing.pollIntervalMs || 1000) : 1000;
    document.getElementById('task-flush-ms').value = existing ? (existing.flushIntervalMs || 2000) : 2000;
    document.getElementById('task-chunk-size').value = existing && existing.snapshotChunkSize !== undefined ? existing.snapshotChunkSize : 100000;
    document.getElementById('task-chunk-sleep-ms').value = existing && existing.snapshotChunkSleepMs !== undefined ? existing.snapshotChunkSleepMs : 0;
    updateStarRocksTextOption(existing?.truncateOversizedStarRocksText);
    document.getElementById('task-sink-batch-size').value = existing && existing.sinkBatchSize ? existing.sinkBatchSize : 1000;
    document.getElementById('task-sink-batch-mib').value=existing?.sinkBatchMaxMiB ?? 8;
    document.getElementById('task-sink-event-mib').value=existing?.sinkEventMaxMiB ?? 32;
    document.getElementById('task-replica').value = existing ? (existing.replicationNum || 1) : 1;
    document.getElementById('task-starrocks-buckets').value=existing?.starRocksBuckets ?? 4;
    const remoteFlink = document.getElementById('task-remote-flink');
    remoteFlink.value = existing ? (existing.remoteFlinkCluster || '') : '';
    remoteFlink.disabled = state.user?.role !== 'ADMIN';
    const workerSelect=document.getElementById('task-worker-node');
    workerSelect.replaceChildren(new Option('控制台内置 / 远程 Flink',''),new Option('自动选择 Worker','AUTO'));
    const nodes=await api('/api/workers').catch(()=>[]);
    for(const n of nodes)workerSelect.add(new Option(n.id+' / '+(n.maintenance?'维护中':n.status)+' / '+n.active+'/'+n.capacity,n.id));
    const selected=existing?.workerNode||'';
    if(selected&&!Array.from(workerSelect.options).some(o=>o.value===selected))workerSelect.add(new Option(selected+'（未配置）',selected));
    workerSelect.value=selected;
    workerSelect.disabled=state.user?.role!=='ADMIN'||!!existing?.runtime?.workerNode;
    if(existing?.runtime?.workerNode)remoteFlink.disabled=true;
    document.getElementById('task-worker-hint').textContent=existing?.runtime?.workerNode?
        '检查点已绑定 '+existing.runtime.workerNode:'首次分配后固定节点，离线不会自动迁移。';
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
    updateTaskParameterVisibility();
    refreshMappingTables();
    displayMapping();

    document.getElementById('task-modal').classList.remove('hidden');
    await Promise.all([
        loadSourceTablesForTask(),
        loadSinkDatabasesForTask(existing ? existing.targetDatabase : 'ods_test', !!existing)
    ]);
}

function updateStarRocksTextOption(value) {
    const source = state.dataSources.find(d => d.id === document.getElementById('task-source-id').value);
    const sink = state.dataSources.find(d => d.id === document.getElementById('task-sink-id').value);
    const checkbox = document.getElementById('task-truncate-starrocks-text');
    const available = sink?.type === 'starrocks' &&
        (source?.type === 'kingbase' || (source?.type === 'dameng' && source.captureEngine === 'debezium'));
    checkbox.disabled = !available;
    checkbox.checked = available && value !== false;
}

function updateTaskParameterVisibility() {
    const source = state.dataSources.find(d => d.id === document.getElementById('task-source-id').value);
    const sink = state.dataSources.find(d => d.id === document.getElementById('task-sink-id').value);
    const dameng = source?.type === 'dameng';
    const starrocks = sink?.type === 'starrocks';
    const jdbc = !!sink && !['starrocks', 'doris', ...NON_JDBC_SINKS].includes(sink.type);
    const scopes = {
        dameng, starrocks, jdbc,
        kingbase: source?.type === 'kingbase',
        postgres: sink?.type === 'postgres',
        replica: starrocks || sink?.type === 'doris',
        flush: starrocks || jdbc,
        text: starrocks && (source?.type === 'kingbase' || (dameng && source.captureEngine === 'debezium'))
    };
    document.querySelectorAll('#task-form [data-task-scope]').forEach(field => {
        const visible = scopes[field.dataset.taskScope];
        field.classList.toggle('hidden', !visible);
        const number = field.querySelector('input[type="number"]');
        if (number) number.disabled = !visible;
    });
    const startup = document.getElementById('task-startup-mode');
    const specific = startup.querySelector('[value="specific-offset"]');
    specific.hidden = specific.disabled = !dameng;
    if (!dameng && startup.value === 'specific-offset') startup.value = 'initial';
    toggleSpecificScn();
}
document.getElementById('task-form').addEventListener('invalid', event => {
    const panel = event.target.closest('details');
    if (panel) panel.open = true;
}, true);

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

async function loadSinkDatabasesForTask(preferredDb = null, preserveReplica = false) {
    const request = {};
    state.taskSinkRequest = request;
    const sinkId = document.getElementById('task-sink-id').value;
    const sinkType = state.dataSources.find(d => d.id === sinkId)?.type;
    const kafka = sinkType === 'kafka';
    document.getElementById('task-target-db-label').textContent = kafka ? 'Kafka Topic' : '目标数据库 / Schema';
    document.querySelector('[data-action="create-target-db"]').hidden = NON_JDBC_SINKS.includes(sinkType);
    document.getElementById('task-prefix').disabled = kafka;
    document.getElementById('mapping-target').disabled = kafka;
    const dlq = document.getElementById('task-dlq');
    dlq.disabled = ['starrocks', 'doris', 'oceanbase', ...NON_JDBC_SINKS].includes(sinkType);
    const keyless = document.getElementById('task-allow-keyless');
    keyless.disabled = dlq.disabled;
    if (keyless.disabled) keyless.checked = false;
    if (dlq.disabled) dlq.checked = false;
    const sel = document.getElementById('task-target-db');
    sel.replaceChildren(new Option('加载中…', ''));
    try {
        const res = await api(`/api/datasources/${sinkId}/databases`);
        if (state.taskSinkRequest !== request) return;
        const dbs = res.databases || [];
        sel.replaceChildren(...dbs.map(db => new Option(db, db)));
        if (preferredDb && dbs.includes(preferredDb)) sel.value = preferredDb;
        if (!dbs.length) sel.replaceChildren(new Option('暂无可选目标', ''));
        if (!preserveReplica && res.recommendedReplicationNum) {
            document.getElementById('task-replica').value = res.recommendedReplicationNum;
        }
    } catch (e) {
        if (state.taskSinkRequest !== request) return;
        if (preserveReplica && preferredDb) {
            sel.replaceChildren(new Option(preferredDb, preferredDb));
        } else {
            sel.replaceChildren(new Option(kafka ? '无法加载 Topic' : '无法加载目标数据库', ''));
        }
        showToast(e.message);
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
        allowKeyless: document.getElementById('task-allow-keyless').checked,
        postgresFencing: document.getElementById('task-postgres-fence').checked,
        truncateOversizedStarRocksText: document.getElementById('task-truncate-starrocks-text').disabled
            ? null : document.getElementById('task-truncate-starrocks-text').checked,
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
        sinkBatchMaxMiB: Number(document.getElementById('task-sink-batch-mib').value),
        sinkEventMaxMiB: Number(document.getElementById('task-sink-event-mib').value),
        autoCreateTable: document.getElementById('task-auto-create-table').checked,
        ignoreDropColumn: document.getElementById('task-ignore-drop-col').checked,
        replicationNum: parseInt(document.getElementById('task-replica').value, 10) || 1,
        starRocksBuckets: Number(document.getElementById('task-starrocks-buckets').value),
        schemaChangeEnabled: document.getElementById('task-schema-evolve').checked,
        cityTagColumn: document.getElementById('task-city-col').value.trim(),
        cityTagValue: document.getElementById('task-city-val').value.trim(),
        cityNameColumn: document.getElementById('task-city-name-col').value.trim(),
        cityNameValue: document.getElementById('task-city-name-val').value.trim(),
        appendCityTagToPrimaryKey: document.getElementById('task-city-pk').checked,
        customProjection: document.getElementById('task-custom-proj').value.trim(),
        rowFilter: document.getElementById('task-row-filter').value.trim(),
        parallelism: 1,
        remoteFlinkCluster: document.getElementById('task-remote-flink').value.trim(),
        workerNode: document.getElementById('task-worker-node').value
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

async function manageTiDbHandoff(id) {
    const task = state.tasks.find(item => item.id === id);
    if (!task || state.user?.role !== 'ADMIN') return;
    const handoff = task.tiDbHandoff;
    const base = `/api/tasks/${encodeURIComponent(id)}/tidb-handoff`;
    const tso = prompt(handoff ? '请确认目标表已导入该 TSO 的快照，并输入导入使用的 TSO' : '输入用于 TiCDC 与 Dumpling 的十进制 TSO');
    if (tso === null) return;
    let operation = 'confirm';
    const payload = { tso: tso.trim() };
    if (!handoff) {
        operation = 'prepare';
        const topics = state.dataSources.filter(item => item.type === 'kafka');
        if (topics.length === 0) throw new Error('请先配置专用 Kafka Topic 数据源');
        const choices = topics.map((item, index) => `${index + 1}. ${item.name} / ${item.databaseName}`).join('\n');
        const choice = prompt(`请选择一个全新的单分区 Topic，输入序号：\n${choices}`);
        if (choice === null) return;
        const topic = topics[Number(choice.trim()) - 1];
        if (!topic) throw new Error('无效的 Topic 序号');
        payload.kafkaDataSourceId = topic.id;
    }
    await api(`${base}/${operation}`, { method: 'POST', body: JSON.stringify(payload) });
    await loadTasks();
    showToast(handoff ? '全量导入已确认' : '全量交接已准备');
}

async function startTask(id) {
    try {
        const result=await api(`/api/tasks/${id}/start`, { method: 'POST' });
        showToast(result.status==='UNKNOWN'?'提交状态未知，禁止重复启动':result.status==='FAILED'?'节点启动失败，请检查节点日志':'同步作业已提交启动');
        await loadTasks();
    } catch (e) {
        showToast('启动失败: ' + e.message);
    }
}

async function stopTask(id) {
    try {
        const result = await api(`/api/tasks/${id}/stop`, { method: 'POST' });
        showToast(result.status === 'UNKNOWN' ? '节点状态未知，尚未确认停止' : result.status === 'STOPPING' ? '已提交停止请求' : '同步作业已结束');
        await loadTasks();
    } catch (e) {
        showToast('停止失败: ' + e.message);
    }
}

async function resetTaskPosition(id) {
    const t = state.tasks.find(x => x.id === id);
    if (!t) return;
    if (!confirm(`重置「${t.name}」的同步位点？\n将删除该任务保存的全部检查点，下次启动按启动模式 ${t.startupMode} 重新开始：initial 会重新全量快照，latest-offset 会跳过停止期间的变更。`)) return;
    try {
        await api(`/api/tasks/${id}/reset-position`, { method: 'POST' });
        showToast('同步位点已重置');
        await loadTasks();
    } catch (e) {
        showToast('重置失败: ' + e.message);
    }
}

async function deleteTask(id) {
    if (!confirm('确定删除该同步任务吗？必须确认作业已停止；独立 Worker 检查点和归属记录将保留。')) return;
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
    const validSources = state.dataSources.filter(d => !SINK_ONLY_TYPES.includes(d.type) && (d.type !== 'oceanbase' || d.loadUrl));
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
    const counters = rt.captureCounters;
    const task = state.tasks.find(item => item.id === id);
    const phase = {CONNECTING: '连接源端', SNAPSHOTTING: '全量快照', SNAPSHOT_COMPLETE: '快照已结束，准备切换增量', STREAMING: '实时增量'};
    const time = millis => millis == null ? '' : new Date(millis).toLocaleString();
    const recovery = rt.positionError || (rt.positionResetPending ? '配置已变更，旧位点不可直接恢复'
        : rt.resumeCheckpointId != null ? `从 checkpoint #${rt.resumeCheckpointId} 续跑（${time(rt.resumeCheckpointTime)}）`
        : rt.positionManaged ? `无可用 checkpoint，按 ${task?.startupMode || 'initial'} 启动` : '由执行节点或外部 Flink 管理');
    const lines = [
        `运行状态：${rt.status}    作业：${rt.flinkJobId || '—'}`,
        `采集阶段：${phase[rt.capturePhase] || '暂无采集阶段数据'}`,
        `上次启动加载位点：${rt.restoredCheckpointId == null ? '暂无恢复记录' : '#' + rt.restoredCheckpointId + ' · ' + time(rt.restoredCheckpointTime)}`,
        `下次启动：${recovery}`,
        rt.captureCheckpointId == null ? '' : `采集已确认 checkpoint：#${rt.captureCheckpointId}`,
        counters ? `近一分钟采集事件：${counters.lastMinuteEvents}（折合 ${(counters.lastMinuteEvents / 60).toFixed(1)} 条/秒）` : '暂无采集计数',
        '目标已提交数量与写入速度：当前连接器尚未提供可核验的提交指标',
        ...Object.entries(counters?.eventsByTable || {}).sort(([a], [b]) => a.localeCompare(b))
            .map(([table, count]) => `  ${table}：${count} 条采集事件`),
        rt.errorMessage ? `最近异常（${rt.failureStage === 'LAUNCH' ? '启动阶段' : rt.failureStage === 'EXECUTION' ? '执行阶段' : '环节未知'}）：${rt.errorMessage}` : '',
        '', ...(rt.logs?.length ? rt.logs : ['暂无该任务日志'])
    ];
    openTextModal(`任务诊断 · ${task?.name || id}`, lines.join('\n'));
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
    const sinks = state.dataSources.filter(d => !['doris', ...NON_JDBC_SINKS, ...SOURCE_ONLY_TYPES].includes(d.type));
    const sel = document.getElementById('verify-sink-id');
    const previous = sel.value;
    sel.replaceChildren(...sinks.map(d => new Option(`[${d.type.toUpperCase()}] ${d.name}`, d.id)));
    if (sinks.some(d => d.id === previous)) sel.value = previous;
    loadVerifyDatabases();
}

function clearVerifyResult() {
    state.verifyRequest = null;
    document.getElementById('verify-summary').textContent = '';
    document.getElementById('verify-result-table').replaceChildren();
    document.getElementById('verify-query').disabled = !document.getElementById('verify-table').value;
}

async function loadVerifyDatabases() {
    const sinkId = document.getElementById('verify-sink-id').value;
    const sel = document.getElementById('verify-db');
    const previous = sel.value;
    const request = {};
    state.verifyDatabaseRequest = request;
    sel.replaceChildren(new Option(sinkId ? '正在加载目标库…' : '没有可核验的数据源', ''));
    sel.disabled = true;
    loadVerifyTables();
    if (!sinkId) return;
    try {
        const res = await api(`/api/datasources/${encodeURIComponent(sinkId)}/databases`);
        if (state.verifyDatabaseRequest !== request) return;
        const databases = res.databases || [];
        sel.replaceChildren(new Option(databases.length ? '请选择目标库' : '没有可用目标库', ''),
            ...databases.map(db => new Option(db, db)));
        if (databases.includes(previous)) sel.value = previous;
        sel.disabled = databases.length === 0;
        loadVerifyTables();
    } catch (error) {
        if (state.verifyDatabaseRequest === request) sel.replaceChildren(new Option(error.message, ''));
    }
}

async function loadVerifyTables() {
    const sinkId = document.getElementById('verify-sink-id').value;
    const database = document.getElementById('verify-db').value;
    const select = document.getElementById('verify-table');
    const request = {};
    state.verifyTableRequest = request;
    select.replaceChildren(new Option(database ? '正在加载目标表…' : '请先选择目标库', ''));
    select.disabled = true;
    clearVerifyResult();
    if (!sinkId || !database) return;
    try {
        const tables = await api(`/api/datasources/${encodeURIComponent(sinkId)}/preview-tables?database=${encodeURIComponent(database)}`);
        if (state.verifyTableRequest !== request) return;
        select.replaceChildren(new Option(tables.length ? '请选择目标表' : '没有可核验的表', ''),
            ...tables.map(table => new Option(table, table)));
        select.disabled = tables.length === 0;
    } catch (error) {
        if (state.verifyTableRequest === request) select.replaceChildren(new Option(error.message, ''));
    }
}

async function runStarRocksVerify() {
    const sinkId = document.getElementById('verify-sink-id').value;
    const db = document.getElementById('verify-db').value;
    const tbl = document.getElementById('verify-table').value;
    if (!sinkId || !db || !tbl) return;
    const request = {};
    state.verifyRequest = request;
    const button = document.getElementById('verify-query');
    const sumEl = document.getElementById('verify-summary');
    const tableEl = document.getElementById('verify-result-table');
    button.disabled = true;
    sumEl.textContent = '查询中…';
    tableEl.replaceChildren();
    try {
        const res = await api(`/api/datasources/${encodeURIComponent(sinkId)}/preview?database=${encodeURIComponent(db)}&table=${encodeURIComponent(tbl)}`);
        if (state.verifyRequest !== request) return;
        sumEl.textContent = `表 ${db}.${tbl} 共 ${res.rowCount} 行，展示 ${res.rows.length} 条样本。`;
        const thead = '<thead><tr>' + res.columns.map(c => `<th>${esc(c)}</th>`).join('') + '</tr></thead>';
        const tbody = '<tbody>' + res.rows.map(r => '<tr>' + r.map(v => `<td>${esc(v === null ? 'NULL' : v)}</td>`).join('') + '</tr>').join('') + '</tbody>';
        tableEl.innerHTML = thead + tbody;
    } catch (error) {
        if (state.verifyRequest === request) sumEl.textContent = '查询失败：' + error.message;
    } finally {
        if (state.verifyRequest === request) button.disabled = false;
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
    state.parityView = {};
    invalidateParity();
    state.parityRun = null;
    state.parityReport = null;
    document.getElementById('export-parity').disabled = true;
    document.getElementById('parity-table').replaceChildren(new Option('请选择源表', ''),
        ...(task.tables || []).map(table => new Option(table, table)));
    updateParityTargetTable();
    for (const id of ['parity-time-column', 'parity-from', 'parity-to', 'parity-key-from', 'parity-key-to']) {
        document.getElementById(id).value = '';
    }
    document.getElementById('parity-result').textContent = '';
    document.getElementById('heal-parity').disabled = true;
    document.getElementById('heal-parity').classList.toggle('hidden', state.user.role !== 'ADMIN');
    document.getElementById('quality-save').disabled = state.user.role !== 'ADMIN';
    document.getElementById('quality-history').textContent = '';
    document.getElementById('quality-plans').replaceChildren();
    loadQuality(true).catch(e=>showToast(e.message));
    document.getElementById('parity-modal').classList.remove('hidden');
}

function updateParityTargetTable() {
    const table = document.getElementById('parity-table').value;
    const task = state.tasks.find(item => item.id === state.parityTask);
    const target = document.getElementById('parity-target-table');
    target.value = table ? (task?.targetTables?.[table] || '未找到目标路由') : '';
    target.placeholder = '选择源表后自动显示';
}

function parityPayload() {
    return {
        table: document.getElementById('parity-table').value,
        timeColumn: document.getElementById('parity-time-column').value.trim(),
        from: document.getElementById('parity-from').value,
        to: document.getElementById('parity-to').value,
        keyFrom: document.getElementById('parity-key-from').value.trim(),
        keyTo: document.getElementById('parity-key-to').value.trim()
    };
}

function invalidateParity() {
    state.parityRequest = null;
    state.parityRun = null;
    state.parityReport = null;
    document.getElementById('check-parity').disabled = false;
    document.getElementById('heal-parity').disabled = true;
    document.getElementById('export-parity').disabled = true;
    const details = document.getElementById('parity-details');
    details.open = false;
    details.classList.add('hidden');
    document.getElementById('parity-detail-content').textContent = '';
    document.getElementById('parity-result').textContent = '';
    document.getElementById('parity-difference-picker').classList.add('hidden');
    document.getElementById('parity-difference-list').replaceChildren();
    document.getElementById('parity-difference-filter').value = '';
}

for (const field of ['parity-table', 'parity-time-column', 'parity-from', 'parity-to', 'parity-key-from', 'parity-key-to']) {
    document.getElementById(field).addEventListener('input', () => {
        invalidateParity();
        updateParityTargetTable();
    });
}

const parityDifferenceLabels = {TARGET_ONLY: '仅目标存在', MISSING_TARGET: '目标缺失', DIFFERENT: '内容差异'};

function renderParityDifferences() {
    const run = state.parityRun;
    if (!run) return;
    const filter = document.getElementById('parity-difference-filter').value;
    const list = document.getElementById('parity-difference-list');
    list.replaceChildren();
    for (const row of run.rows) {
        if (filter && row.state !== filter) continue;
        const label = document.createElement('label');
        label.className = 'inline-check';
        const checkbox = document.createElement('input');
        checkbox.type = 'checkbox';
        checkbox.disabled = !run.repairable.has(row.key);
        checkbox.checked = run.selected.has(row.key);
        checkbox.addEventListener('change', () => {
            if (checkbox.checked) run.selected.add(row.key);
            else run.selected.delete(row.key);
            document.getElementById('heal-parity').disabled = run.selected.size === 0;
        });
        label.append(checkbox, document.createTextNode(`${row.key} · ${parityDifferenceLabels[row.state] || row.state}`));
        const line = document.createElement('div');
        line.append(label);
        list.append(line);
    }
    if (!list.childElementCount) list.textContent = '当前筛选没有差异';
    document.getElementById('heal-parity').disabled = run.selected.size === 0;
    document.querySelector('[data-action="select-repair-visible"]').disabled = !run.rows.some(
        row => (!filter || row.state === filter) && run.repairable.has(row.key));
}

document.getElementById('parity-difference-filter').addEventListener('change', renderParityDifferences);
function selectRepairVisible() {
    const run = state.parityRun;
    if (!run) return;
    const filter = document.getElementById('parity-difference-filter').value;
    run.rows.filter(row => (!filter || row.state === filter) && run.repairable.has(row.key))
        .forEach(row => run.selected.add(row.key));
    renderParityDifferences();
}

async function runParity(heal) {
    const task = state.parityTask;
    const payload = parityPayload();
    if (!payload.table) throw new Error('请选择源表');
    if ((payload.from || payload.to) && !payload.timeColumn) throw new Error('按时间对账时请填写时间字段');
    if (payload.from && payload.to && payload.from >= payload.to) throw new Error('结束时间必须晚于开始时间');
    if (heal) {
        if (!state.parityRun || state.parityRun.task !== task
            || state.parityRun.scope !== JSON.stringify(payload)) {
            throw new Error('对账条件已变更，请重新对账');
        }
        payload.keys = [...state.parityRun.selected];
        if (!payload.keys.length) throw new Error('请先勾选要补数的记录');
        payload.previewId = state.parityRun.previewId;
        if (!confirm('直接补数 ' + payload.keys.length + ' 条记录？请确认相关同步任务及外部写入已停止。StarRocks 可能部分提交。')) return;
    }
    const checkButton = document.getElementById('check-parity');
    const healButton = document.getElementById('heal-parity');
    const result = document.getElementById('parity-result');
    if (!heal) invalidateParity();
    const request = {};
    state.parityRequest = request;
    checkButton.disabled = true;
    healButton.disabled = true;
    state.parityRun = null;
    if (heal) document.getElementById('parity-difference-picker').classList.add('hidden');
    result.textContent = heal ? '正在补数并复核…' : '正在对账…';
    try {
        const data = await api('/api/tasks/' + encodeURIComponent(task) + (heal ? '/heal' : '/parity'),
            { method: 'POST', body: JSON.stringify(heal ? {previewId: payload.previewId, keys: payload.keys, confirmQuiesced: true} : payload) });
        if (state.parityRequest !== request) return;
        if (heal) {
            result.textContent = '补数完成：新增 ' + data.result.inserted + ' 条，更新 ' + data.result.updated + ' 条，校验通过 ' + data.result.verified + ' 条。';
            loadQuality(false).catch(error => showToast(error.message));
            return;
        }
        const repairable = data.keys.filter(row => row.state !== 'TARGET_ONLY' && row.expected);
        const keys = repairable.map(row => row.key);
        state.parityRun = { task, scope: JSON.stringify(payload), rows: data.keys,
            repairable: new Set(state.user.role === 'ADMIN' && data.previewId ? keys : []),
            selected: new Set(), previewId: data.previewId };
        document.getElementById('parity-difference-picker').classList.toggle('hidden', !data.keys.length);
        renderParityDifferences();
        const {previewId, previewExpiresAt, ...report}=data;
        state.parityReport = { task, scope: payload, generatedAt: new Date().toISOString(),
            ...report, keys: data.keys.map(({key, state}) => ({key, state})) };
        document.getElementById('export-parity').disabled = false;
        loadQuality(false).catch(e=>showToast(e.message));

        const checksums = data.segments.map(segment => `${segment.firstKey} ～ ${segment.lastKey}
  源 ${segment.sourceRows} 行  ${segment.sourceChecksum}
  目标 ${segment.targetRows} 行  ${segment.targetChecksum}`);
        result.textContent = [`源 ${data.sourceRows} 行 · 目标 ${data.targetRows} 行 · 差异 ${data.differences} 条`,
            `目标缺失 ${data.missingTarget} · 仅目标存在 ${data.targetOnly} · 内容差异 ${data.changed}`,
            data.differences > data.keys.length ? '差异明细达到数量或主键长度预算，仅展示前部分记录。' : '',
            data.truncationEnabled
                ? `截断规则：源端 ${data.truncatedSourceRows} 行含超限文本，其中 ${data.matchedAfterTruncation} 行按截断规则一致。`
                : '',
            data.segmentsTruncated ? '分段详情达到上限；总计仍包含所有扫描行。' : '',
            keys.length ? `本次预览可补数 ${keys.length} 条。` : '',
            '运行期间的结果仅供诊断，补数必须停写。'].filter(Boolean).join('\n');
        document.getElementById('parity-detail-content').textContent = checksums.join('\n');
        document.getElementById('parity-details').classList.toggle('hidden', checksums.length === 0);
    } catch (error) {
        if (state.parityRequest === request) result.textContent = error.message;
    } finally {
        if (state.parityRequest === request) checkButton.disabled = false;
    }
}

async function loadQuality(loadSettings) {
    const task=state.parityTask;
    const view = state.parityView;
    if(!task)return;
    const base='/api/tasks/'+encodeURIComponent(task);
    const [schedule,reports,plans]=await Promise.all([
        api(base+'/quality-schedule'),api(base+'/quality-reports'),api(base+'/repair-plans')]);
    if(view !== state.parityView)return;
    if(loadSettings){
        const cfg=schedule?.settings;
        document.getElementById('quality-interval').value=cfg?.intervalMinutes??60;
        document.getElementById('quality-lookback').value=cfg?.lookbackMinutes??0;
        document.getElementById('quality-lag').value=cfg?.lagMinutes??0;
        document.getElementById('quality-enabled').checked=!!cfg?.enabled;
    }
    document.getElementById('quality-history').textContent=[
        schedule?.settings?.enabled?'下次计划：'+new Date(schedule.nextAt).toLocaleString()+' / '+schedule.settings.table:'未启用定时对账',
        ...reports.map(r=>new Date(r.startedAt).toLocaleString()+' '+r.origin+' '+r.table+' '+r.status+
            ' 源 '+r.sourceRows+' 目标 '+r.targetRows+' 缺失 '+r.missing+' 多余 '+r.extra+' 差异 '+r.changed+
            (r.from?' ['+r.from+' ~ '+r.to+']':'')+(r.error?' '+r.error:''))].join('\n');
    const list=document.getElementById('quality-plans');
    list.replaceChildren();
    for(const p of plans){
        const box=document.createElement('div');
        const label=document.createElement('p');
        label.textContent=p.state+' | '+p.table+' | '+p.keys.length+' 条 | 申请 '+p.requester+
            (p.approver?' / 审批 '+p.approver:'')+' | 到期 '+new Date(p.expiresAt).toLocaleString()+
            (p.timeColumn?' | 时间字段 '+p.timeColumn:'')+(p.from?' | 范围 '+p.from+' ~ '+p.to:'')+(p.result?' | 已验证 '+p.result.verified+' 条':'');
        const detail=document.createElement('details');
        const summary=document.createElement('summary');summary.textContent='查看主键';
        const pre=document.createElement('pre');pre.textContent=p.keys.join('\n');
        detail.append(summary,pre);box.append(label,detail);
        if(state.user.role==='ADMIN'){
            const actions = p.state === 'APPROVED' ? ['execute'] : [];
            for(const action of actions){
                const btn=document.createElement('button');btn.className='btn btn-outline btn-sm';
                btn.textContent={approve:'批准',reject:'拒绝',execute:'执行补数'}[action];
                btn.addEventListener('click',async()=>{
                    if(task!==state.parityTask)return;
                    if(!confirm(action==='execute'?'确认所有相关任务和外部写入已停止？StarRocks 可能部分提交，不会自动重试。':'确认'+btn.textContent+'此计划？'))return;
                    btn.disabled=true;
                    try{
                        await api(base+'/repair-plans/'+encodeURIComponent(p.id)+'/'+action,{method:'POST',
                            body:JSON.stringify({confirmQuiesced:action==='execute'})});
                    }catch(e){showToast(e.message);}
                    finally{await loadQuality(false).catch(e=>showToast(e.message));btn.disabled=false;}
                });box.append(btn);
            }
        }
        list.append(box);
    }
}
async function saveQuality(){
    const task=state.parityTask;
    const payload=parityPayload();
    const settings={table:payload.table,timeColumn:payload.timeColumn,
        intervalMinutes:Number(document.getElementById('quality-interval').value),
        lookbackMinutes:Number(document.getElementById('quality-lookback').value),
        lagMinutes:Number(document.getElementById('quality-lag').value),
        enabled:document.getElementById('quality-enabled').checked};
    await api('/api/tasks/'+encodeURIComponent(task)+'/quality-schedule',{method:'PUT',body:JSON.stringify(settings)});
    await loadQuality(false);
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
    if (!file) return;
    const request = {};
    state.importPreviewRequest = request;
    try {
        const payload = JSON.parse(await file.text());
        const preview = await api('/api/config/backup/preview', {method: 'POST', body: JSON.stringify(payload)});
        if (state.importPreviewRequest !== request) return;
        const describe = item => (item.name || '未命名') + (item.type === 'task' ? '' : ' · ' + item.type) +
            (item.duplicateName ? ' · 重名，仍创建新配置' : '') + (item.needsPassword ? ' · 确认或重新填写密码' : '') +
            (item.needsVendorPlugin ? ' · 检查厂商插件及采集方式' : '');
        document.getElementById('import-preview-content').textContent = [
            `数据源（${preview.dataSources.length}）`, ...preview.dataSources.map(describe),
            '', `任务（${preview.tasks.length}）`, ...preview.tasks.map(describe)
        ].join('\n');
        state.importPayload = payload;
        document.getElementById('import-preview-modal').classList.remove('hidden');
    } catch (error) {
        if (state.importPreviewRequest === request) showToast(error.message);
    }
});

document.getElementById('import-preview-confirm').addEventListener('click', async event => {
    const payload = state.importPayload;
    if (!payload) return;
    event.currentTarget.disabled = true;
    const button = event.currentTarget;
    try {
        const result = await api('/api/config/backup', { method: 'POST', body: JSON.stringify(payload) });
        closeModal('import-preview-modal');
        showToast(`已导入 ${result.dataSources} 个数据源和 ${result.tasks} 个任务`);
        await refreshAll();
    } catch (error) {
        showToast(error.message);
    } finally {
        button.disabled = false;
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
    if (id === 'import-preview-modal') {
        state.importPayload = null;
        state.importPreviewRequest = null;
    }
    if (id === 'parity-modal') {
        state.parityView = null;
        invalidateParity();
    }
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
        case 'select-repair-visible': selectRepairVisible(); break;
        case 'export-parity':
            if (state.parityReport) downloadJson('datasyncpilot-parity-' + Date.now() + '.json', state.parityReport);
            break;
        case 'quality-save': saveQuality().catch(error => showToast(error.message)); break;
        case 'quality-refresh': loadQuality(false).catch(error => showToast(error.message)); break;
        case 'refresh-workers': refreshWorkers().catch(e=>showToast(e.message)); break;
        case 'reload-workers':
            if(state.user?.role!=='ADMIN'){showToast('仅管理员可重载');break;}
            if(confirm('从服务器预配置的可信节点文件重载？不会移动已绑定任务。'))
                api('/api/workers/reload',{method:'POST'}).then(()=>refreshWorkers()).catch(e=>showToast(e.message));
            break;
        case 'confirm-remote-stopped':
            if(confirm('必须已在外部 Flink 集群核实旧作业实际终止（含提交结果未知的作业），确认后才允许重新启动。继续？'))
                api('/api/tasks/'+encodeURIComponent(id)+'/confirm-remote-stopped',{method:'POST',body:JSON.stringify({confirmed:true})}).then(()=>loadTasks()).catch(e=>showToast(e.message));
            break;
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
        case 'tidb-handoff': manageTiDbHandoff(id).catch(error => showToast(error.message)); break;
        case 'migrate-task': migrateWorkerTask(id).catch(e=>showToast(e.message)); break;
        case 'start-task': startTask(id); break;
        case 'stop-task': stopTask(id); break;
        case 'reset-position': resetTaskPosition(id); break;
        case 'clone-task': openCloneTaskModal(id); break;
        case 'yaml-task': showTaskYaml(id); break;
        case 'logs-task': showTaskLogs(id).catch(error => showToast(error.message)); break;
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
document.getElementById('verify-db').addEventListener('change', loadVerifyTables);
document.getElementById('verify-table').addEventListener('change', clearVerifyResult);
document.getElementById('ds-type').addEventListener('change', () => onDataSourceTypeChange(false));
document.getElementById('ds-capture-engine').addEventListener('change',
    () => refreshEndpointFields(!!document.getElementById('ds-id').value));
document.getElementById('task-source-id').addEventListener('change', () => {
    updateStarRocksTextOption();
    updateTaskParameterVisibility();
    state.selectedTables.clear();
    state.editingTablePrimaryKeys = {};
    state.tableColumns.clear();
    state.customMappings.clear();
    state.discoveredTables = [];
    refreshMappingTables();
    loadSourceTablesForTask();
});
document.getElementById('task-sink-id').addEventListener('change', () => {
    updateStarRocksTextOption();
    updateTaskParameterVisibility();
    loadSinkDatabasesForTask();
});
document.getElementById('task-startup-mode').addEventListener('change', toggleSpecificScn);
document.getElementById('table-search').addEventListener('input', renderTaskTablePicker);

document.getElementById('datasources-search').addEventListener('input', filterDataSources);
document.getElementById('tasks-search').addEventListener('input', filterTasks);
document.getElementById('tasks-status-filter').addEventListener('change', filterTasks);

initTheme();
initAuth();
