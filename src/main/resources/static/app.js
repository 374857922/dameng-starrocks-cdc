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
    document.querySelector('[data-tab="api-pull"]').classList.toggle('hidden', state.user.role !== 'ADMIN');
    document.querySelector('[data-tab="jdbc-batch"]').classList.toggle('hidden', state.user.role !== 'ADMIN');
    document.querySelector('[data-tab="tidb-mirror"]').classList.toggle('hidden', state.user.role !== 'ADMIN');
    document.querySelector('[data-tab="csv-import"]').classList.toggle('hidden', state.user.role !== 'ADMIN');
    document.getElementById('admin-operations-card').classList.toggle('hidden', state.user.role !== 'ADMIN');
    document.getElementById('user-mgmt-card').classList.toggle('hidden', state.user.role !== 'ADMIN');
    document.getElementById('verify-data-card').classList.toggle('hidden', state.user.role !== 'ADMIN');
    refreshAll();
    api('/api/health').then(h => window.DataSyncModules?.renderControllerHaStatus(h)).catch(() => {});
    if (!state.logTimer) {
        state.logTimer = setInterval(() => {
            const monitorActive = !document.getElementById('tab-monitor').classList.contains('hidden');
            if (monitorActive && document.getElementById('auto-refresh-logs').checked) {
                loadGlobalLogs();
            }
            const tasksActive = !document.getElementById('tab-tasks').classList.contains('hidden');
            if (tasksActive) {
                loadTasks(true).catch(error => showToast(error.message));
            }
            if(state.user?.role==='ADMIN'&&!document.getElementById('tab-jdbc-batch').classList.contains('hidden')){
                loadJdbcBatch().catch(()=>{});
            }
            if (state.user?.role === 'ADMIN' && !document.getElementById('tab-tidb-mirror').classList.contains('hidden')) {
                loadTiDbMirror().catch(() => {});
            }
        }, 3000);
    }
}

function logoutLocal() {
    closeModal('task-modal');
    state.token = '';
    state.user = null;
    selectedTaskIds.clear();
    state.verifyDatabaseRequest = state.verifyTableRequest = null;
    clearVerifyResult();
    discardCsvPreview(false);
    clearTimeout(state.csvHistoryTimer);
    state.csvHistoryRequest = null;
    state.csvTargetsRequest = null;
    state.csvHistory = [];
    csvField('history').replaceChildren();
    csvField('file').value = '';
    resetImportSheets();
    updateCsvPreviewButton();
    clearApiPullForm(true);
    document.getElementById('jb-list').replaceChildren();
    document.getElementById('jdbc-batch-form').reset();
    document.getElementById('jb-source').replaceChildren();
    document.getElementById('jb-target').replaceChildren();
    document.getElementById('jb-message').textContent = '';
    tidbMirrorController?.reset();
    if (!document.getElementById('tab-jdbc-batch').classList.contains('hidden')
            || !document.getElementById('tab-tidb-mirror').classList.contains('hidden')
            || !document.getElementById('tab-csv-import').classList.contains('hidden')
            || !document.getElementById('tab-api-pull').classList.contains('hidden')) {
        document.querySelector('[data-tab="dashboard"]').click();
    }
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
    security: '账号与安全管理',
    'csv-import': '数据接入',
    'api-pull': 'API 拉取',
    'jdbc-batch': 'JDBC 定时同步',
    'tidb-mirror': 'TiDB 跨库同步'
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
        } else if (tab === 'csv-import') {
            openCsvImport();
        } else if (tab === 'api-pull') {
            openApiPull();
        } else if (tab === 'jdbc-batch') {
            openJdbcBatch().catch(error => showToast(error.message));
        } else if (tab === 'tidb-mirror') {
            openTiDbMirror().catch(error => showToast(error.message));
        }
    });
});

document.getElementById('refresh-btn').addEventListener('click', refreshAll);

let jdbcBatchController = null;
function ensureJdbcBatchController() {
    if (!jdbcBatchController && window.DataSyncModules?.createJdbcBatchController) {
        jdbcBatchController = window.DataSyncModules.createJdbcBatchController({
            getState: () => state,
            api,
            showToast
        });
        jdbcBatchController.bindEvents();
    }
    return jdbcBatchController;
}
async function openJdbcBatch() {
    const ctrl = ensureJdbcBatchController();
    if (ctrl) await ctrl.open();
}
async function loadJdbcBatch() {
    const ctrl = ensureJdbcBatchController();
    if (ctrl) await ctrl.load();
}
document.addEventListener('DOMContentLoaded', () => ensureJdbcBatchController());

let tidbMirrorController = null;
function ensureTiDbMirrorController() {
    if (!tidbMirrorController && window.DataSyncModules?.createTiDbMirrorController) {
        tidbMirrorController = window.DataSyncModules.createTiDbMirrorController({
            getState: () => state,
            api,
            showToast
        });
        tidbMirrorController.bindEvents();
    }
    return tidbMirrorController;
}
async function openTiDbMirror() {
    const ctrl = ensureTiDbMirrorController();
    if (ctrl) await ctrl.open();
}
async function loadTiDbMirror() {
    const ctrl = ensureTiDbMirrorController();
    if (ctrl) await ctrl.load();
}
document.addEventListener('DOMContentLoaded', () => ensureTiDbMirrorController());

async function refreshAll() {
    await Promise.all([loadDashboard(), loadDataSources(), loadTasks()]);
    populateVerifySinks();
    tidbMirrorController?.refreshSources();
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
    tidb: [['', 'SQL 跨库同步 / TiCDC + Kafka 全量交接'], ['tidb-cdc', '官方 TiDB CDC（TiKV 直连，多表）']]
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
    updateTaskSelection();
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
    const mysqlCdcHint = '参数用于 JDBC 连接和 CDC 快照，sslMode 同时用于 Binlog 连接。留空使用默认配置。';
    const hints = {
        sqlserver: '参数同时用于 JDBC 连接和 SQL Server CDC 采集。内网测试使用自签名证书时，可填 encrypt=true 和 trustServerCertificate=true（各占一行），保持加密并跳过证书验证。',
        mysql: mysqlCdcHint,
        mariadb: mysqlCdcHint,
        oceanbase: mysqlCdcHint,
        oracle: '参数用于 JDBC 检查、查询和 Oracle CDC 采集。留空使用默认配置。'
    };
    document.getElementById('ds-jdbc-hint').textContent = hints[type] ||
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
        window.DataSyncModules?.renderControllerHaStatus(capabilities);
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
            : '精简版支持达梦、金仓、MySQL、PostgreSQL、SQL Server、MongoDB CDC 源、StarRocks 和 TiDB 跨库 SQL 同步。其他类型请使用完整版。')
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

let taskListRefresh = null;
const taskCards = new Map();
const selectedTaskIds = new Set();
const MAX_BATCH_TASKS = 25;
let taskBatchPending = false;

function updateTaskSelection() {
    let selectable = false;
    for (const [id, {card}] of taskCards) {
        const checkbox = card.querySelector('[data-task-select]');
        checkbox.checked = selectedTaskIds.has(id);
        if (!checkbox.checked && !card.hidden) selectable = true;
    }
    const count = selectedTaskIds.size;
    document.getElementById('task-bulk-count').textContent = `已选 ${count} / ${MAX_BATCH_TASKS} 项`;
    for (const action of ['batch-start-tasks', 'batch-stop-tasks', 'clear-task-selection']) {
        document.querySelector(`[data-action="${action}"]`).disabled = !count || taskBatchPending;
    }
    document.querySelector('[data-action="select-visible-tasks"]').disabled =
        !selectable || count >= MAX_BATCH_TASKS || taskBatchPending;
}

async function operateSelectedTasks(start) {
    if (!selectedTaskIds.size || taskBatchPending) return;
    const ids = [...selectedTaskIds];
    const fullSnapshots = start ? ids.map(id => state.tasks.find(task => task.id === id)).filter(task =>
        task?.runtime?.positionManaged === true && !task.runtime.resumeCheckpointId && !task.runtime.positionResetPending
        && !task.runtime.positionError && (!task.startupMode || task.startupMode === 'initial')).length : 0;
    const note = fullSnapshots ? `\n当前有 ${fullSnapshots} 个任务没有可恢复检查点，预计启动全量快照。` : '';
    if (!confirm(`确认${start ? '批量启动' : '批量停止'} ${ids.length} 个任务？${note}`)) return;
    taskBatchPending = true;
    updateTaskSelection();
    try {
        const result = await api('/api/tasks/' + (start ? 'batch-start' : 'batch-stop'),
            {method: 'POST', body: JSON.stringify(ids)});
        const labels = {QUEUED: '已进入启动队列', STOPPING: '正在停止', STOPPED: '已停止', REJECTED: '请求失败'};
        openTextModal(start ? '批量启动结果' : '批量停止结果', result.map(row => {
            const task = state.tasks.find(item => item.id === row.id);
            return `${task?.name || row.id} · ${labels[row.status] || row.status}${row.error ? ' · ' + row.error : ''}`;
        }).join('\n'));
        await loadTasks();
    } finally {
        taskBatchPending = false;
        updateTaskSelection();
    }
}

function selectVisibleTasks() {
    for (const [id, {card}] of taskCards) {
        if (selectedTaskIds.size >= MAX_BATCH_TASKS) break;
        if (!card.hidden) selectedTaskIds.add(id);
    }
    updateTaskSelection();
}


async function loadTasks(silent = false) {
    if (taskListRefresh) {
        if (silent) return;
        await taskListRefresh.catch(() => {});
        return loadTasks(false);
    }
    const session = state.token;
    taskListRefresh = (async () => {
        const tasks = await api('/api/tasks');
        if (session !== state.token) return;
        state.tasks = tasks;
        renderTasks();
        if (!silent) await loadDashboard();
    })();
    try {
        await taskListRefresh;
    } finally {
        taskListRefresh = null;
    }
}

function updateTaskCard(card, fresh) {
    const focus = card.contains(document.activeElement) ? document.activeElement : null;
    const focusAction = focus?.dataset.action;
    const focusSummary = focus?.matches('summary');
    const focusCheckbox = focus?.matches('[data-task-select]');
    const wasOpen = card.querySelector('.task-more')?.open;
    const details = fresh.querySelector('.task-more');
    if (details) details.open = !!wasOpen;
    card.dataset.listStatus = fresh.dataset.listStatus;
    card.dataset.listSearch = fresh.dataset.listSearch;
    const selectParts = '.task-title, .task-actions, .task-route, .task-meta, .task-delay, .task-tables, .alert-error';
    for (const selector of selectParts.split(', ')) {
        const previous = card.querySelector(selector);
        const next = fresh.querySelector(selector);
        if (previous?.outerHTML === next?.outerHTML) continue;
        if (!next) previous.remove();
        else if (previous) previous.replaceWith(next);
        else card.append(next);
    }
    if (focus && !focus.isConnected) {
        const replacement = focusSummary ? card.querySelector('summary') : focusCheckbox ? card.querySelector('[data-task-select]')
            : [...card.querySelectorAll('[data-action]')].find(button => button.dataset.action === focusAction);
        (replacement && !replacement.disabled ? replacement : card.querySelector('.task-more summary'))
            ?.focus({preventScroll: true});
    }
}

function renderTasks() {
    renderTaskFamilies();
    document.querySelector('[data-action="open-history-retention"]').classList.toggle('hidden',state.user?.role!=='ADMIN');
    const container = document.getElementById('tasks-list');
    let empty = container.querySelector('.list-empty');
    if (!empty) {
        empty = document.createElement('p');
        empty.className = 'list-empty';
        container.append(empty);
    }
    const activeIds = new Set(state.tasks.map(task => task.id));
    for (const [id, entry] of taskCards) {
        if (!activeIds.has(id)) {
            entry.card.remove();
            taskCards.delete(id);
            selectedTaskIds.delete(id);
        }
    }
    let position = container.firstElementChild;
    for (const t of state.tasks) {
        const markup = taskCardMarkup(t);
        let entry = taskCards.get(t.id);
        if (!entry || entry.markup !== markup) {
            const template = document.createElement('template');
            template.innerHTML = markup;
            const fresh = template.content.firstElementChild;
            if (entry) {
                updateTaskCard(entry.card, fresh);
                entry.markup = markup;
            } else {
                entry = {card: fresh, markup};
                taskCards.set(t.id, entry);
            }
        }
        if (entry.card !== position) container.insertBefore(entry.card, position);
        position = entry.card.nextElementSibling;
    }
    empty.textContent = state.tasks.length ? '未找到匹配的同步任务' : '暂无同步任务，点击「新建同步任务」开始配置。';
    filterTasks();
}

function renderTaskFamilies() {
    const families = new Map();
    for (const task of state.tasks) {
        if (!task.groupParentId) continue;
        if (!families.has(task.groupParentId)) families.set(task.groupParentId, []);
        families.get(task.groupParentId).push(task);
    }
    const container = document.getElementById('task-family-list');
    const markup = [...families].map(([id, members]) => {
        const running = members.filter(task => task.runtime?.status === 'RUNNING').length;
        const failed = members.filter(task => task.runtime?.status === 'FAILED').length;
        return `<article class="task-incident"><strong>${esc(members[0].groupParentName)} · ${members.length} 组</strong>
            <p>运行 ${running} 组 · 失败 ${failed} 组
                ${members[0].groupArchivedSlot ? ' · 原任务保留的槽 ' + esc(members[0].groupArchivedSlot) : ''}</p>
            ${state.user?.role === 'ADMIN' ? `<div class="task-actions">
                <button class="btn btn-outline btn-sm" data-action="start-task-family" data-id="${esc(id)}">启动全部表组</button>
                <button class="btn btn-outline btn-sm" data-action="stop-task-family" data-id="${esc(id)}">停止全部表组</button>
            </div>` : ''}</article>`;
    }).join('');
    if (container._familyMarkup !== markup) {
        container.innerHTML = markup;
        container._familyMarkup = markup;
    }
}

const coverageLabels={UNMANAGED:'未纳管',MISSING:'目录未找到',DUPLICATE:'重复采集',UNVERIFIED:'覆盖待核对',COVERED:'已覆盖'};

function openTableCoverage() {
    state.tableCoverage={rows:[],selected:new Set()};
    const select=document.getElementById('coverage-source');
    const ids=new Set(state.tasks.map(task=>task.sourceId));
    const sources=state.dataSources.filter(source=>ids.has(source.id)
        || ['dameng','kingbase','mysql','mariadb','postgres','postgresql','oracle','sqlserver','mongodb'].includes(source.type));
    select.replaceChildren(...sources.map(source=>new Option(source.name,source.id)));
    document.getElementById('coverage-schema').value='';
    document.getElementById('coverage-filter').value='';
    document.getElementById('coverage-onboarding').classList.toggle('hidden',state.user?.role!=='ADMIN');
    document.getElementById('table-coverage-modal').classList.remove('hidden');
    resetCoverageScan();
}

function resetCoverageScan() {
    const view=state.tableCoverage;
    if(!view)return;
    view.rows=[];view.selected.clear();view.scan=null;
    const source=document.getElementById('coverage-source').value;
    const tasks=state.tasks.filter(task=>task.sourceId===source);
    document.getElementById('coverage-template').replaceChildren(...tasks.map(task=>new Option(task.name,task.id)));
    document.getElementById('coverage-name').value='';
    document.getElementById('coverage-summary').textContent='选择源库后检查。';
    document.getElementById('coverage-rows').replaceChildren();
    invalidateCoveragePreview();
}

function invalidateCoveragePreview() {
    if(state.tableCoverage){state.tableCoverage.preview=null;state.tableCoverage.request=null;}
    document.getElementById('coverage-apply').disabled=true;
    document.getElementById('coverage-preview').replaceChildren();
}

function renderCoverageRows(view) {
    const filter=document.getElementById('coverage-filter').value;
    const items=view.rows.filter(row=>filter?row.state===filter:row.state!=='COVERED');
    const rows=items.slice(0,200);
    const by=Object.keys(coverageLabels).map(status=>coverageLabels[status]+' '+view.rows.filter(row=>row.state===status).length);
    document.getElementById('coverage-summary').textContent=by.join(' · ')+(items.length>rows.length?' · 已显示前 200 条':'');
    document.getElementById('coverage-rows').innerHTML=rows.map(row=>`<article class="task-incident">
        <strong>${esc(row.table)} · ${esc(coverageLabels[row.state])}</strong>
        ${row.state==='UNMANAGED'&&state.user?.role==='ADMIN'
            ? `<label class="inline-check"><input type="checkbox" data-coverage-table="${esc(row.table)}" ${view.selected.has(row.table)?'checked':''}>选中接入</label>` : ''}
        <p>主键 ${esc(row.keys.join('、')||'未识别')}${row.tasks.length?' · '+esc(row.tasks.join('、')):''}</p>
    </article>`).join('')||'<p>当前筛选暂无表。</p>';
}

async function scanTableCoverage() {
    const view=state.tableCoverage;
    const sourceId=document.getElementById('coverage-source').value;
    if(!view||!sourceId)throw new Error('请选择源库');
    const schema=document.getElementById('coverage-schema').value.trim();
    const request={};
    view.scan=request;
    view.selected.clear();view.rows=[];invalidateCoveragePreview();
    document.getElementById('coverage-rows').replaceChildren();
    document.getElementById('coverage-summary').textContent='正在读取数据库表清单…';
    try {
        const rows=await api('/api/table-coverage?'+new URLSearchParams({sourceId,schema}));
        if(state.tableCoverage!==view||view.scan!==request)return;
        view.rows=rows;renderCoverageRows(view);
    } catch(error) {
        if(state.tableCoverage===view&&view.scan===request)document.getElementById('coverage-summary').textContent=error.message;
    }
}

document.getElementById('coverage-source').addEventListener('change',resetCoverageScan);
document.getElementById('coverage-schema').addEventListener('input',resetCoverageScan);
document.getElementById('coverage-filter').addEventListener('change',()=>{if(state.tableCoverage)renderCoverageRows(state.tableCoverage);});
for(const id of ['coverage-template','coverage-name'])document.getElementById(id).addEventListener('input',invalidateCoveragePreview);
document.getElementById('coverage-rows').addEventListener('change',event=>{
    const view=state.tableCoverage;const table=event.target.dataset.coverageTable;
    if(!view||!table)return;
    if(event.target.checked&&view.selected.size<25)view.selected.add(table);
    else if(event.target.checked){event.target.checked=false;showToast('最多接入 25 张表');}
    else view.selected.delete(table);
    invalidateCoveragePreview();
});

async function previewTableCoverage() {
    const view=state.tableCoverage;
    const template=state.tasks.find(task=>task.id===document.getElementById('coverage-template').value);
    const name=document.getElementById('coverage-name').value.trim();
    if(!view||!template||!name||!view.selected.size)throw new Error('请选择模板任务、表和新组名称');
    invalidateCoveragePreview();
    const input={templateId:template.id,name,tables:[...view.selected],revision:template.updatedAt};
    const request={};view.request=request;
    const content=document.getElementById('coverage-preview');
    content.textContent='正在核对主键、路由与目标结构…';
    try {
        const result=await api('/api/table-coverage/preview',{method:'POST',body:JSON.stringify(input)});
        if(state.tableCoverage!==view||view.request!==request)return;
        content.innerHTML=Object.entries(result.routes).map(([table,route])=>`<p>${esc(table)} → ${esc(route)} · 主键 ${esc(result.keys[table]?.join('、')||'未识别')}</p>`).join('')
            +result.problems.map(problem=>`<p>${esc(problem)}</p>`).join('');
        if(!result.problems.length) {view.preview=input;document.getElementById('coverage-apply').disabled=false;}
    } catch(error) {
        if(state.tableCoverage===view&&view.request===request)content.textContent=error.message;
    }
}

async function applyTableCoverage() {
    const view=state.tableCoverage;
    if(!view?.preview||!confirm('确认创建独立组？首次启动会执行全量快照。'))return;
    const input=view.preview;
    invalidateCoveragePreview();
    await api('/api/table-coverage/apply',{method:'POST',body:JSON.stringify({...input,confirm:true})});
    showToast('已创建独立组，现有任务继续运行');
    await loadTasks();
    if(state.tableCoverage===view)await scanTableCoverage();
}

const retentionFields={reportDays:'history-report-days',handledIncidentDays:'history-incident-days',
    completedResyncDays:'history-resync-days',trendHours:'history-trend-hours'};
async function openHistoryRetention() {
    if(state.user?.role!=='ADMIN')throw new Error('仅管理员可管理保留策略');
    const modal=document.getElementById('history-retention-modal');
    modal.classList.remove('hidden');
    const summary=document.getElementById('history-retention-summary');
    summary.textContent='正在读取…';
    const data=await api('/api/history-retention');
    const mb=value=>(value/(1024*1024)).toFixed(1)+' MiB';
    summary.textContent=`对账报告 ${data.reportCount} 条 · 死信 ${mb(data.dlqBytes)} · 趋势 ${mb(data.trendBytes)} · 重同步 ${mb(data.resyncBytes)}`
        +(data.last.ranAt?` · 上次清理 ${diagnosticTime(data.last.ranAt)}，报告 ${data.last.reports} / 死信 ${data.last.incidents} / 重同步 ${data.last.resync} 条`:'')
        +(data.last.error?' · '+data.last.error:'');
    for(const [key,id] of Object.entries(retentionFields))document.getElementById(id).value=data.policy[key];
}

async function saveHistoryRetention() {
    const entries=Object.entries(retentionFields).map(([key,id])=>[key,Number(document.getElementById(id).value)]);
    if(!confirm('确认按这些保留期定期清理？已清理的记录无法恢复。'))return;
    await api('/api/history-retention',{method:'PUT',body:JSON.stringify(Object.fromEntries(entries))});
    await openHistoryRetention();
}

async function sweepHistoryRetention() {
    if(!confirm('确认立即按已保存的保留期清理？'))return;
    const result=await api('/api/history-retention/sweep',{method:'POST',body:JSON.stringify({confirm:true})});
    if(result.error)showToast(result.error);
    await openHistoryRetention();
}

function fillTableSla(view) {
    const table=document.getElementById('task-sla-table').value;
    const policy=view.rows.find(row=>row.policy.table===table)?.policy;
    document.getElementById('task-sla-freshness').value=policy?.freshnessMinutes??60;
    document.getElementById('task-sla-parity').value=policy?.parityAgeMinutes??1440;
    document.getElementById('task-sla-probe').value=policy?.groupProbeLimitMs??0;
}

function renderTableSla(view) {
    const states={RISK:'有风险',UNKNOWN:'信号不足',WITHIN:'符合已设阈值'};
    document.getElementById('task-sla-rows').innerHTML=view.rows.map(row=>`<article class="task-incident">
        <strong>${esc(row.policy.table)} · ${esc(states[row.state])}</strong>
        <p>目标最近提交 ${esc(diagnosticTime(row.committedAt))} · 对账 ${esc(row.parityState||'暂无')} ${esc(diagnosticTime(row.parityAt))}</p>
        <p>同组探针 ${esc(probeStates[row.groupProbeState]||row.groupProbeState)} ${row.groupProbeLatencyMs==null?'':esc(row.groupProbeLatencyMs)+' ms'}</p>
        ${row.parityFrom||row.parityTo?`<p>对账范围 [${esc(row.parityFrom||'无下界')}, ${esc(row.parityTo||'无上界')})</p>`:''}
        ${(row.reasons||[]).map(reason=>`<p>${esc(reason)}</p>`).join('')}
    </article>`).join('')||'<p>该任务尚未配置关键表。</p>';
    fillTableSla(view);
}

async function openTaskSla(id) {
    const task=state.tasks.find(item=>item.id===id);
    if(!task)return;
    const view={id,rows:[]};state.taskSla=view;
    document.getElementById('task-sla-modal').classList.remove('hidden');
    document.getElementById('task-sla-editor').classList.toggle('hidden',state.user?.role!=='ADMIN');
    document.getElementById('task-sla-table').replaceChildren(...task.tables.map(table=>new Option(table,table)));
    document.getElementById('task-sla-rows').textContent='正在读取…';
    const message=document.getElementById('task-log-risk-summary');
    message.textContent='正在读取…';
    const base='/api/tasks/'+encodeURIComponent(id);
    const [logs,sla]=await Promise.allSettled([api(base+'/log-retention-risk'),api(base+'/table-sla')]);
    if(state.taskSla!==view)return;
    if(logs.status==='fulfilled') {
        const r=logs.value;
        message.textContent=[r.message,r.checkpointAgeMs!=null?'检查点年龄 '+Math.floor(r.checkpointAgeMs/60000)+' 分钟':'',
            r.oldestLog?'最早文件 '+r.oldestLog:'',r.configuredRetentionSeconds?'配置保留 '+Math.floor(r.configuredRetentionSeconds/3600)+' 小时':'',
            r.restartLsn?'WAL 起点 '+r.restartLsn:'',r.retainedWalBytes!=null?'保留 WAL '+r.retainedWalBytes+' 字节':'',
            r.walLimitBytes!=null?'槽保留上限 '+r.walLimitBytes+' 字节':''].filter(Boolean).join(' · ');
    } else message.textContent=logs.reason.message;
    if(sla.status==='fulfilled'){view.rows=sla.value;renderTableSla(view);}
    else document.getElementById('task-sla-rows').textContent=sla.reason.message;
}

document.getElementById('task-sla-table').addEventListener('change',()=>{if(state.taskSla)fillTableSla(state.taskSla);});
async function saveTableSla(enabled) {
    const view=state.taskSla;
    if(!view)return;
    const input={table:document.getElementById('task-sla-table').value,enabled,
        freshnessMinutes:Number(document.getElementById('task-sla-freshness').value),
        parityAgeMinutes:Number(document.getElementById('task-sla-parity').value),
        groupProbeLimitMs:Number(document.getElementById('task-sla-probe').value)};
    const rows=await api('/api/tasks/'+encodeURIComponent(view.id)+'/table-sla',{method:'PUT',body:JSON.stringify(input)});
    if(state.taskSla===view){view.rows=rows;renderTableSla(view);}
}

function openTaskRebalance(id) {
    const task=state.tasks.find(item=>item.id===id);
    if(!task)return;
    state.taskRebalance={task};
    document.getElementById('task-rebalance-title').textContent='从表组划出表 · '+task.name;
    document.getElementById('task-rebalance-name').value='独立表组';
    document.getElementById('task-rebalance-tables').innerHTML=task.tables.map(table=>
        `<label class="inline-check"><input type="checkbox" data-rebalance-table="${esc(table)}">${esc(table)}</label>`).join('');
    document.getElementById('task-rebalance-preview').textContent='';
    document.getElementById('task-rebalance-confirm').checked=false;
    document.getElementById('task-rebalance-apply').disabled=true;
    document.getElementById('task-rebalance-modal').classList.remove('hidden');
}

function rebalancePayload() {
    return {tables:[...document.querySelectorAll('[data-rebalance-table]:checked')].map(input=>input.dataset.rebalanceTable),
        name:document.getElementById('task-rebalance-name').value.trim(),revision:state.taskRebalance.task.updatedAt};
}

document.getElementById('task-rebalance-modal').addEventListener('input',event=>{
    const view=state.taskRebalance;
    if(!view)return;
    const confirm=document.getElementById('task-rebalance-confirm');
    if(event.target!==confirm) {view.preview=null;confirm.checked=false;}
    document.getElementById('task-rebalance-apply').disabled=!view.preview||!confirm.checked;
});

async function previewTaskRebalance() {
    const view=state.taskRebalance;
    if(!view)return;
    const payload=rebalancePayload();
    view.preview=null;
    document.getElementById('task-rebalance-apply').disabled=true;
    const result=await api('/api/tasks/'+encodeURIComponent(view.task.id)+'/rebalance/preview',
        {method:'POST',body:JSON.stringify(payload)});
    if(state.taskRebalance!==view || JSON.stringify(rebalancePayload())!==JSON.stringify(payload))return;
    view.preview=payload;
    document.getElementById('task-rebalance-preview').textContent=[
        '划出表 '+result.moved.join('、'),'原组保留表 '+result.remaining.join('、'),
        result.previousSlot?'保留原复制槽 '+result.previousSlot:'',
        '归档原检查点，两个新组将各自首次全量。', '其他组保持原运行状态 '+result.unaffectedGroups.join('、')
    ].filter(Boolean).join('\n');
    document.getElementById('task-rebalance-apply').disabled=!document.getElementById('task-rebalance-confirm').checked;
}

async function applyTaskRebalance() {
    const view=state.taskRebalance;
    if(!view?.preview||view.busy||!document.getElementById('task-rebalance-confirm').checked
        ||JSON.stringify(view.preview)!==JSON.stringify(rebalancePayload()))return;
    view.busy=true;
    document.getElementById('task-rebalance-apply').disabled=true;
    try {
        await api('/api/tasks/'+encodeURIComponent(view.task.id)+'/rebalance/apply',
            {method:'POST',body:JSON.stringify({...view.preview,confirm:true})});
        if(state.taskRebalance===view)closeModal('task-rebalance-modal');
        showToast('表组已重分配，可以启动新组');
        await loadTasks();
    } finally {
        view.busy=false;
        if(state.taskRebalance===view)
            document.getElementById('task-rebalance-apply').disabled=!view.preview||!document.getElementById('task-rebalance-confirm').checked;
    }
}

function openTaskGroups(id) {
    const task = state.tasks.find(item => item.id === id);
    if (!task) return;
    const view = {task, names: ['组 1', '组 2'], assignments: new Map(task.tables.map((table,i) => [table,i ? 1 : 0])),
        estimates: new Map()};
    state.taskGrouping = view;
    document.getElementById('task-group-title').textContent = `按表分组 · ${task.name}`;
    document.getElementById('task-group-count').value = '2';
    document.getElementById('confirm-task-group-full').checked = false;
    document.getElementById('task-group-message').textContent = '';
    document.getElementById('task-group-modal').classList.remove('hidden');
    renderTaskGrouping(view);
}

function updateGroupConfirmation(view) {
    document.getElementById('apply-task-groups').disabled = !!view.busy || !document.getElementById('confirm-task-group-full').checked;
    document.getElementById('suggest-task-groups').disabled = !!view.busy;
}

function renderTaskGrouping(view) {
    document.getElementById('task-group-names').innerHTML = view.names.map((name,i) => `
        <label>组 ${i+1} 名称<input data-group-name="${i}" value="${esc(name)}" maxlength="60"></label>`).join('');
    document.getElementById('task-group-table-list').innerHTML = view.task.tables.map(table => {
        const estimate = view.estimates.get(table);
        return `<article class="task-incident"><label>${esc(table)} ${view.estimates.size
            ? `<small>${estimate == null ? '无统计' : '约 ' + estimate.toLocaleString() + ' 行'}</small>` : ''}
            <select data-group-table="${esc(table)}">${view.names.map((name,i) =>
                `<option value="${i}" ${view.assignments.get(table) === i ? 'selected' : ''}>${esc(name)}</option>`).join('')}</select>
        </label></article>`;
    }).join('');
    updateGroupConfirmation(view);
}

document.getElementById('task-group-count').addEventListener('change', event => {
    const view = state.taskGrouping;
    const count = Math.max(2, Math.min(8, view?.task.tables.length || 2, Math.floor(Number(event.target.value)) || 2));
    if (!view || view.busy) return;
    event.target.value = count;
    view.names = Array.from({length: count}, (_,i) => view.names[i] || `组 ${i+1}`);
    for (const [table,i] of view.assignments) if (i >= count) view.assignments.set(table,count-1);
    renderTaskGrouping(view);
});
document.getElementById('task-group-names').addEventListener('change', event => {
    const view = state.taskGrouping;
    if (!view || view.busy || event.target.dataset.groupName == null) return;
    view.names[Number(event.target.dataset.groupName)] = event.target.value.trim();
    renderTaskGrouping(view);
});
document.getElementById('task-group-table-list').addEventListener('change', event => {
    const view = state.taskGrouping;
    if (view && !view.busy && event.target.dataset.groupTable) {
        view.assignments.set(event.target.dataset.groupTable,Number(event.target.value));
    }
});
document.getElementById('confirm-task-group-full').addEventListener('change', () => {
    if (state.taskGrouping) updateGroupConfirmation(state.taskGrouping);
});

async function suggestTaskGroups() {
    const view = state.taskGrouping;
    if (!view || view.busy) return;
    view.busy = true;
    updateGroupConfirmation(view);
    const message = document.getElementById('task-group-message');
    message.textContent = '正在读取数据库已有统计…';
    try {
        const input = document.getElementById('task-group-threshold').value;
        const proposal = await api(`/api/tasks/${encodeURIComponent(view.task.id)}/table-groups?threshold=${encodeURIComponent(input)}`);
        if (state.taskGrouping !== view) return;
        view.estimates = new Map(proposal.estimates.map(row => [row.table,row.estimatedRows]));
        if (proposal.groups.length >= 2) {
            view.names = proposal.groups.map(group => group.name);
            view.assignments = new Map(proposal.groups.flatMap((group,i) => group.tables.map(table => [table,i])));
            document.getElementById('task-group-count').value = view.names.length;
        }
        message.textContent = proposal.capped ? '已到八组上限，部分大表归入其余组，可手动调整。'
            : proposal.groups.length >= 2 ? '已生成建议，可修改组名和归属。' : '未形成多个建议组，可以手动分配。';
        renderTaskGrouping(view);
    } catch (error) {
        if (state.taskGrouping === view) message.textContent = error.message;
    } finally {
        view.busy = false;
        if (state.taskGrouping === view) updateGroupConfirmation(view);
    }
}

async function applyTaskGroups() {
    const view = state.taskGrouping;
    if (!view || view.busy || !document.getElementById('confirm-task-group-full').checked) return;
    const groups = view.names.map((name,i) => ({name,tables:view.task.tables.filter(table => view.assignments.get(table) === i)}));
    if (groups.some(group => !group.name || !group.tables.length)) { showToast('请填写组名并为每个组分配表'); return; }
    view.busy = true;
    updateGroupConfirmation(view);
    try {
        await api(`/api/tasks/${encodeURIComponent(view.task.id)}/table-groups`,{method:'POST',
            body:JSON.stringify({groups,confirmFreshSnapshots:true,revision:view.task.updatedAt})});
        if (state.taskGrouping === view) closeModal('task-group-modal');
        showToast('独立表组已创建，可以分别启动');
        await loadTasks();
    } finally {
        view.busy = false;
        if (state.taskGrouping === view) updateGroupConfirmation(view);
    }
}

async function operateTaskFamily(id, start) {
    if (!confirm(start ? '确认启动全部表组？没有检查点的组将执行全量快照。' : '确认停止全部表组？')) return;
    const outcome = await api(`/api/task-groups/${encodeURIComponent(id)}/${start?'start':'stop'}`,{method:'POST'});
    const rejected = outcome.filter(row => row.status === 'REJECTED');
    if (rejected.length) openTextModal('部分表组操作失败',rejected.map(row => row.error).join('\n'));
    else showToast(start ? '已提交表组启动请求' : '已提交表组停止请求');
    await loadTasks();
}

function taskCardMarkup(t) {
        const rt = t.runtime || { status: 'STOPPED' };
        const running = ['QUEUED', 'RUNNING', 'STARTING', 'RESTARTING', 'FAILING', 'STOPPING', 'UNKNOWN'].includes(rt.status);
        const statusLabel = {
            QUEUED: '等待启动', STARTING: '启动中', RUNNING: '运行中', RESTARTING: '恢复中',
            FAILING: '故障处理中', STOPPING: '停止中', STOPPED: '已停止',
            FAILED: '失败', FINISHED: '已完成', UNKNOWN: '状态未知（禁止重复启动）'
        }[rt.status] || rt.status;
        const sourceType = state.dataSources.find(ds => ds.id === t.sourceId)?.type;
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
        const canSplit = state.user?.role === 'ADMIN' && !t.groupParentId && !running
            && t.tables?.length > 1 && !t.workerNode && !t.remoteFlinkCluster && !t.postgresFencing
            && !t.allowSharedTarget && state.dataSources.some(ds => ds.id === t.sourceId
                && ['mysql', 'mariadb', 'postgres', 'postgresql', 'kingbase', 'dameng'].includes(ds.type));
        const cityBadge = t.cityTagColumn
            ? `<span class="badge badge-PASS">🏷️ ${esc(t.cityTagColumn)}=${esc(t.cityTagValue || '')}${t.appendCityTagToPrimaryKey ? ' (联合PK)' : ''}</span>`
            : '';
        const nextStart = rt.positionManaged === false
            ? '<span>同步位点: <code>由执行节点管理</code></span>'
            : rt.positionError
                ? `<span>同步位点: <code>${esc(rt.positionError)}</code></span>`
                : rt.positionResetPending
                    ? '<span>下次启动: <code>配置已变化，旧位点保留；请还原配置或由管理员重置</code></span>'
                    : rt.resumeCheckpointId != null
                        ? `<span>下次启动: 从检查点 <code>#${esc(rt.resumeCheckpointId)}</code> (${esc(new Date(rt.resumeCheckpointTime).toLocaleString())}) 恢复，源端位点待验证</span>`
                        : `<span>下次启动: <code>${!t.startupMode || t.startupMode === 'initial' ? '将执行全量快照' : '按 ' + esc(t.startupMode) + ' 启动'}</code></span>`;
        const canResetPosition = state.user?.role === 'ADMIN' && !running && rt.positionManaged !== false
            && (rt.resumeCheckpointId != null || rt.positionResetPending);
        return `
        <article class="task-card" data-list-status="${esc(rt.status)}"
            data-list-search="${esc([t.name, t.sourceName, t.sinkName, t.targetDatabase, ...(t.tables || [])].join(' ').toLowerCase())}">
            <div class="task-head">
                <div class="task-title">
                    <input type="checkbox" data-task-select="${esc(t.id)}" aria-label="选择 ${esc(t.name)}">
                    <h3>${esc(t.name)}</h3>
                    <span class="badge badge-${esc(rt.status)}" title="${esc(rt.flinkStatus || rt.status)}">${esc(statusLabel)}</span>
                    ${capturePhase ? `<span class="badge">Debezium · ${esc(capturePhase)}</span>` : ''}
                    ${cityBadge}
                    ${tiDbDraft ? `<span class="badge">TiDB 全量交接 · ${esc(handoffStatus)}</span>` : ''}
                </div>
                <div class="task-actions">
                    ${canManageHandoff && !handoff?.confirmedAt ? `<button class="btn btn-outline btn-sm" data-action="tidb-handoff" data-id="${esc(t.id)}">${handoff ? '确认全量导入' : '准备全量交接'}</button>` : ''}
                    ${tiDbDraft && !handoff?.confirmedAt && !running ? '' : running
                ? `<button class="btn btn-danger btn-sm" data-action="stop-task" data-id="${esc(t.id)}" ${rt.status === 'STOPPING' ? 'disabled' : ''}>${rt.status === 'QUEUED' ? '取消排队' : '⏹ 停止'}</button>`
                : `<button class="btn btn-secondary btn-sm" data-action="start-task" data-id="${esc(t.id)}">▶ 启动同步</button>`}
                    ${state.user?.role==='ADMIN'&&(t.postgresFencing||t.starRocksFencing)&&t.workerNode==='AUTO'&&rt.workerNode&&(!running||rt.migrationState==='PENDING')?`<button class="btn btn-outline btn-sm" data-action="migrate-task" data-id="${esc(t.id)}">${rt.migrationState==='PENDING'?'重试迁移':'迁移节点'}</button>`:''}
                    ${state.dataSources.some(d => (d.id === t.sinkId && ['doris', ...NON_JDBC_SINKS].includes(d.type)) || (d.id === t.sourceId && ['oracle', 'mongodb', 'tidb', 'db2', 'vitess'].includes(d.type)))
                        ? '' : `<button class="btn btn-outline btn-sm" data-action="open-parity" data-id="${esc(t.id)}">对账</button>`}
                    <button class="btn btn-outline btn-sm" data-action="table-progress" data-id="${esc(t.id)}">表级进度</button>
                    <button class="btn btn-outline btn-sm" data-action="logs-task" data-id="${esc(t.id)}">任务诊断</button>
                    <button class="btn btn-outline btn-sm" data-action="edit-task" data-id="${esc(t.id)}" ${running ? 'disabled' : ''}>编辑</button>
                    <details class="task-more" data-id="${esc(t.id)}" >
                        <summary class="btn btn-outline btn-sm">更多操作</summary>
                        <div class="task-more-actions">
                            ${state.user?.role === 'ADMIN' && rt.status === 'RUNNING' && rt.initialSlotHeld && !rt.capturePhase
                               ? `<button class="btn btn-outline btn-sm" data-action="confirm-initial-complete" data-id="${esc(t.id)}">确认全量完成</button>` : ''}
                            ${state.user?.role === 'ADMIN' && t.groupParentId && !running && t.tables?.length > 1
                                ? `<button class="btn btn-outline btn-sm" data-action="open-task-rebalance" data-id="${esc(t.id)}">划出独立表组</button>` : ''}
                            ${canSplit ? `<button class="btn btn-outline btn-sm" data-action="open-task-groups" data-id="${esc(t.id)}">按表分组</button>` : ''}
                            ${['postgres','postgresql','kingbase'].includes(sourceType)
                                ? `<button class="btn btn-outline btn-sm" data-action="open-task-wal" data-id="${esc(t.id)}">复制槽与 WAL</button>` : ''}
                            ${state.user?.role === 'ADMIN' && state.dataSources.some(d => d.id === t.sinkId && d.type === 'starrocks')
                                ? `<button class="btn btn-outline btn-sm" data-action="starrocks-load-ops" data-id="${esc(t.id)}">StarRocks 导入核对</button>` : ''}
                            <button class="btn btn-outline btn-sm" data-action="flink-diagnostics" data-id="${esc(t.id)}">Flink 运行诊断</button>
                            <button class="btn btn-outline btn-sm" data-action="launch-inspection" data-id="${esc(t.id)}">上线体检</button>
                            ${!running ? `<button class="btn btn-outline btn-sm" data-action="preflight-task" data-id="${esc(t.id)}">启动预检</button>` : ''}
                            <button class="btn btn-outline btn-sm" data-action="clone-task" data-id="${esc(t.id)}">📋 克隆</button>
                            ${tiDbDraft ? '' : `<button class="btn btn-outline btn-sm" data-action="yaml-task" data-id="${esc(t.id)}">📄 YAML</button>`}
                            ${canResetPosition ? `<button class="btn btn-ghost btn-sm" data-action="reset-position" data-id="${esc(t.id)}">重置同步位点</button>` : ''}
                            ${state.user?.role==='ADMIN'&&rt.remoteGuarded&&rt.status==='UNKNOWN'?`<button class="btn btn-danger btn-sm" data-action="confirm-remote-stopped" data-id="${esc(t.id)}">确认远程已终止</button>`:''}
                            ${t.groupParentId ? '' : `<button class="btn btn-ghost btn-sm" data-action="delete-task" data-id="${esc(t.id)}">删除</button>`}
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
                ${rt.status === 'QUEUED' && rt.queueReason ? `<span>${esc({REPAIR:'等待补数结束', SNAPSHOT_CAPACITY:'等待全量并发配额',
                    INCREMENTAL_PRESSURE:'同端点增量积压，全量暂缓', WAITING_DISPATCH:'等待队列调度'}[rt.queueReason] || '等待启动')}</span>` : ''}
                <span>模式: <code>${esc(t.startupMode)}</code></span>
                <span>执行: <code>${esc(rt.workerNode || (t.workerNode ? 'Worker '+t.workerNode : t.remoteFlinkCluster ? '远程 Flink' : '内置'))}</code></span>
                ${t.postgresFencing ? `<span>Fencing: <code>${esc(rt.leaseState||'未运行')}${rt.leaseEpoch?' / '+esc(rt.leaseEpoch):''}</code></span>` : ''}
                ${t.starRocksFencing ? `<span>StarRocks 围栏: <code>已启用</code></span>` : ''}
                ${t.replicationSlot ? `<span>复制槽 <code>${esc(t.replicationSlot)}</code></span>` : ''}
                <span>DDL 演进: <code>${t.schemaChangeEnabled ? '开启' : '关闭'}</code></span>
                ${t.snapshotChunkSize > 0 ? `<span>快照分片: <code>${t.snapshotChunkSize} 行</code></span>` : ''}
                ${rt.flinkJobId ? `<span>作业 ID: <code>${esc(rt.flinkJobId)}</code></span>` : ''}
            </div>
            ${rt.timeline ? `<div class="task-meta task-delay">
                <span>采集 <code>${esc(diagnosticTime(rt.timeline.lastCaptureAt))}</code></span>
                <span>目标提交 <code>${esc(diagnosticTime(rt.timeline.lastCommitAt))}</code></span>
                <span>检查点 <code>${esc(diagnosticTime(rt.timeline.lastCheckpointAt))}</code></span>
                <span>${esc(diagnosticStateLabels[rt.timeline.state] || statusLabel)}</span>
            </div>` : ''}
            <div class="task-tables">${chips}</div>
            ${rt.errorMessage ? `<div class="alert-error">最近异常: ${esc(rt.errorMessage)}</div>` : ''}
        </article>`;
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

const MAX_TIDB_TABLES = 100;

function taskEndpoint(role) {
    const id = document.getElementById(`task-${role}-id`).value;
    return state.dataSources.find(ds => ds.id === id);
}

function isTiDbDirect(source = taskEndpoint('source')) {
    return source?.type === 'tidb' && source.captureEngine === 'tidb-cdc';
}

function isTiDbMappingTask() {
    return isTiDbDirect() && taskEndpoint('sink')?.type === 'tidb';
}

function setNewTaskDefaults(opening) {
    const direct = isTiDbDirect();
    for (const [key, value] of [['name', direct ? 'TiDB 实时同步任务' : '达梦8实时同步任务'],
                                ['prefix', direct ? 'ods_' : 'dm8_']]) {
        const input = document.getElementById('task-' + key);
        if (opening || input.value === input.defaultValue) input.value = value;
        input.defaultValue = value;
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
    srcSel.replaceChildren(...validSources.map(d => {
        const engine = d.type === 'tidb' ? (isTiDbDirect(d) ? ' · TiKV 直连' : ' · TiCDC + Kafka') : '';
        return new Option(`[${d.type.toUpperCase()}${engine}] ${d.name}`, d.id);
    }));
    sinkSel.innerHTML = validSinks.map(d => `<option value="${esc(d.id)}">[${esc(d.type.toUpperCase())}] ${esc(d.name)}</option>`).join('');

    const existing = taskId ? state.tasks.find(t => t.id === taskId) : null;
    document.querySelectorAll('#task-form details').forEach(panel => { panel.open = false; });
    document.getElementById('task-modal-title').textContent = existing ? '编辑同步任务' : '新建实时同步任务';
    document.getElementById('task-id').value = existing ? existing.id : '';
    if (existing) {
        srcSel.value = existing.sourceId;
        sinkSel.value = existing.sinkId;
        document.getElementById('task-name').value = existing.name;
        document.getElementById('task-prefix').value = existing.tablePrefix || '';
    } else {
        setNewTaskDefaults(true);
    }
    state.tiDbNaming = null;
    state.tiDbPatterns = existing && isTiDbMappingTask() ? {
        tablePattern: existing.tiDbTablePattern || '', columnPattern: existing.tiDbColumnPattern || ''
    } : null;
    state.discoveredTables = [];
    document.getElementById('table-search').value = '';
    state.tableColumns = new Map(Object.entries(existing?.tableColumns || {}));
    state.customMappings = new Map(Object.entries(existing?.customMappings || {}));
    state.mappingList = [];
    document.getElementById('task-dlq').checked = !!existing?.dlqEnabled;
    document.getElementById('task-allow-keyless').checked = !!existing?.allowKeyless;
    const fence=document.getElementById('task-postgres-fence');
    fence.checked=!!existing?.postgresFencing;
    fence.disabled=state.user?.role!=='ADMIN'||!!existing?.postgresFencing;
    const srFence=document.getElementById('task-starrocks-fence');
    if (srFence) {
        srFence.checked=!!existing?.starRocksFencing;
        srFence.disabled=state.user?.role!=='ADMIN'||!!existing?.starRocksFencing;
    }
    state.selectedTables = new Set(existing ? (existing.tables || []) : []);
    state.batchTableKeys = {};
    state.editingTablePrimaryKeys = existing && existing.tablePrimaryKeys ? { ...existing.tablePrimaryKeys } : {};
    document.getElementById('task-allow-shared-target').checked = !!existing?.allowSharedTarget;
    document.getElementById('task-startup-mode').value = existing ? (existing.startupMode || 'initial') : 'initial';
    document.getElementById('task-specific-scn').value = existing && existing.specificScn >= 0 ? existing.specificScn : '';
    document.getElementById('task-poll-ms').value = existing ? (existing.pollIntervalMs || 1000) : 1000;
    document.getElementById('task-flush-ms').value = existing ? (existing.flushIntervalMs || 2000) : 2000;
    document.getElementById('task-chunk-size').value = existing && existing.snapshotChunkSize !== undefined ? existing.snapshotChunkSize : 100000;
    document.getElementById('task-snapshot-batch-delay').value = existing?.snapshotBatchDelayMs || 0;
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
    const taskRequest = state.taskOpenRequest = {};
    const nodes=await api('/api/workers').catch(()=>[]);
    if (state.taskOpenRequest !== taskRequest) return;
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
    document.getElementById('task-auto-resume').checked = existing ? !!existing.autoResumeOnBoot : false;
    document.getElementById('task-lower-case').checked = existing ? existing.lowerCaseTableName !== false : true;
    updateTaskParameterVisibility();
    refreshMappingTables();
    displayMapping();

    document.getElementById('task-modal').classList.remove('hidden');
    await Promise.all([
        loadSourceTablesForTask(),
        loadSinkDatabasesForTask(existing ? existing.targetDatabase : isTiDbMappingTask() ? null : 'ods_test', !!existing)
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
    const source = taskEndpoint('source');
    const sink = taskEndpoint('sink');
    const direct = isTiDbDirect(source);
    const dameng = source?.type === 'dameng';
    const starrocks = sink?.type === 'starrocks';
    const jdbc = !!sink && !['starrocks', 'doris', ...NON_JDBC_SINKS].includes(sink.type);
    const scopes = {
        dameng, starrocks, jdbc,
        'tidb-direct': direct,
        'tidb-mapping': direct && sink?.type === 'tidb',
        'direct-snapshot': source?.type === 'kingbase' || (dameng && source.captureEngine === 'debezium'),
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
    const keyless = document.getElementById('task-allow-keyless');
    keyless.disabled = direct || !jdbc || sink.type === 'oceanbase';
    if (keyless.disabled) keyless.checked = false;
    showTiDbPatterns();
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
    const request = state.taskSourceRequest = {};
    const sourceId = document.getElementById('task-source-id').value;
    const picker = document.getElementById('task-table-picker');
    document.getElementById('selected-table-count').textContent = state.selectedTables.size;
    picker.textContent = '正在拉取源表、表行数与主键信息…';
    try {
        const tables = await api(`/api/datasources/${encodeURIComponent(sourceId)}/tables`);
        if (state.taskSourceRequest !== request) return;
        state.discoveredTables = tables;
        renderTaskTablePicker();
    } catch (e) {
        if (state.taskSourceRequest === request) picker.innerHTML = `<div class="alert-error">拉取源表失败: ${esc(e.message)}</div>`;
    }
}

function filteredTaskTables() {
    const q = document.getElementById('table-search').value.trim().toLowerCase();
    return q ? state.discoveredTables.filter(t => t.fullName.toLowerCase().includes(q)) : state.discoveredTables;
}

function selectedTiDbDatabase() {
    return state.selectedTables.values().next().value?.split('.')[0];
}

function renderTaskTablePicker() {
    refreshMappingTables();
    const picker = document.getElementById('task-table-picker');
    const filtered = filteredTaskTables();
    const direct = isTiDbDirect();
    const database = direct && selectedTiDbDatabase();
    if (filtered.length === 0) {
        picker.innerHTML = '<div style="padding:12px;color:var(--muted)">未匹配到表</div>';
    } else {
        picker.innerHTML = filtered.map(t => {
            const checked = state.selectedTables.has(t.fullName);
            const blocked = direct && !checked && (!t.hasPrimaryKey || state.selectedTables.size >= MAX_TIDB_TABLES
                || (database && t.schema !== database));
            const pkBadge = t.hasPrimaryKey
                ? `<span class="badge badge-PASS">PK: ${esc(t.primaryKeys.join(','))}</span>`
                : `<span class="badge badge-WARN">无主键</span>`;
            return `
            <label class="picker-item ${checked ? 'selected' : ''}">
                <input type="checkbox" ${checked ? 'checked' : ''} ${blocked ? 'disabled' : ''} data-action="toggle-table" data-table="${esc(t.fullName)}">
                <div>
                    <div class="tbl-name">${esc(t.fullName)}</div>
                    <div class="tbl-sub">${t.columnCount} 列 · ${t.rowCount >= 0 ? t.rowCount + ' 行' : '-'} ${pkBadge}</div>
                </div>
            </label>`;
        }).join('');
    }
    document.getElementById('selected-table-count').textContent = direct
        ? `${state.selectedTables.size} / ${MAX_TIDB_TABLES}` : state.selectedTables.size;
}

function toggleTablePick(fullName, checked) {
    if (checked) state.selectedTables.add(fullName);
    else state.selectedTables.delete(fullName);
    renderTaskTablePicker();
}

function selectTablesWithPk() {
    if (isTiDbDirect()) {
        let database = selectedTiDbDatabase();
        const additions = [];
        for (const table of filteredTaskTables()) {
            if (!table.hasPrimaryKey || state.selectedTables.has(table.fullName)) continue;
            database ??= table.schema;
            if (database !== table.schema) return showToast('TiKV 直连仅支持同一源库，请搜索「库名.」后再批量选择');
            additions.push(table.fullName);
            if (state.selectedTables.size + additions.length > MAX_TIDB_TABLES) {
                return showToast(`最多选择 ${MAX_TIDB_TABLES} 张表，请缩小搜索范围或分任务同步`);
            }
        }
        for (const name of additions) state.selectedTables.add(name);
    } else {
        for (const t of state.discoveredTables) {
            if (t.hasPrimaryKey && t.table !== 'LOG_MINING_FLUSH') state.selectedTables.add(t.fullName);
        }
    }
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
    document.querySelector('[data-action="create-target-db"]').hidden = state.user?.role !== 'ADMIN' || NON_JDBC_SINKS.includes(sinkType);
    document.getElementById('task-prefix').disabled = kafka;
    document.getElementById('mapping-target').disabled = kafka;
    const dlq = document.getElementById('task-dlq');
    dlq.disabled = ['starrocks', 'doris', 'oceanbase', ...NON_JDBC_SINKS].includes(sinkType);
    if (dlq.disabled) dlq.checked = false;
    const sel = document.getElementById('task-target-db');
    sel.replaceChildren(new Option('加载中…', ''));
    try {
        const res = await api(`/api/datasources/${sinkId}/databases`);
        if (state.taskSinkRequest !== request) return;
        const dbs = res.databases || [];
        sel.replaceChildren(...dbs.map(db => new Option(db, db)));
        const preferred = preferredDb || (isTiDbMappingTask() && taskEndpoint('sink').databaseName);
        if (preferred && dbs.includes(preferred)) sel.value = preferred;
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
    const patterns = isTiDbMappingTask() && state.tiDbPatterns;
    const tablePrimaryKeys = {};
    const discoveredMap = new Map(state.discoveredTables.map(t => [t.fullName, t.primaryKeys || []]));
    tables.forEach(tbl => {
        if (state.batchTableKeys?.[tbl]) {
            tablePrimaryKeys[tbl] = state.batchTableKeys[tbl];
        } else if (discoveredMap.has(tbl) && discoveredMap.get(tbl).length > 0) {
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
        tiDbTablePattern: patterns?.tablePattern || '',
        tiDbColumnPattern: patterns?.columnPattern || '',
        dlqEnabled: document.getElementById('task-dlq').checked,
        allowKeyless: document.getElementById('task-allow-keyless').checked,
        postgresFencing: document.getElementById('task-postgres-fence').checked,
        starRocksFencing: Boolean(document.getElementById('task-starrocks-fence')?.checked),
        truncateOversizedStarRocksText: document.getElementById('task-truncate-starrocks-text').disabled
            ? null : document.getElementById('task-truncate-starrocks-text').checked,
        targetDatabase: document.getElementById('task-target-db').value,
        tablePrefix: document.getElementById('task-prefix').value.trim(),
        lowerCaseTableName: document.getElementById('task-lower-case').checked,
        allowSharedTarget: document.getElementById('task-allow-shared-target').checked,
        startupMode: document.getElementById('task-startup-mode').value,
        specificScn: scnRaw ? parseInt(scnRaw, 10) : -1,
        pollIntervalMs: parseInt(document.getElementById('task-poll-ms').value, 10) || 1000,
        flushIntervalMs: parseInt(document.getElementById('task-flush-ms').value, 10) || 2000,
        snapshotChunkSize: isNaN(chunkRaw) ? 100000 : Math.max(0, chunkRaw),
        snapshotChunkSleepMs: isNaN(chunkSleepRaw) ? 0 : Math.max(0, chunkSleepRaw),
        snapshotBatchDelayMs: document.getElementById('task-snapshot-batch-delay').disabled
            ? 0 : Number(document.getElementById('task-snapshot-batch-delay').value || 0),
        sinkBatchSize: isNaN(sinkBatchRaw) || sinkBatchRaw <= 0 ? 1000 : sinkBatchRaw,
        sinkBatchMaxMiB: Number(document.getElementById('task-sink-batch-mib').value),
        sinkEventMaxMiB: Number(document.getElementById('task-sink-event-mib').value),
        autoCreateTable: document.getElementById('task-auto-create-table').checked,
        autoResumeOnBoot: document.getElementById('task-auto-resume').checked,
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

function inspectionFindingsMarkup(findings) {
    return (findings || []).map(item => `<p>${esc({BLOCKING: '需处理', WARNING: '风险', VERIFY: '待核实'}[item.severity] || item.severity)}
        ${item.field ? ' · ' + esc(item.field) : ''} · ${esc(item.message)}</p>`).join('');
}

const tiDbMappingField = name => document.getElementById('tidb-mapping-' + name);

function showTiDbPatterns() {
    const rules = state.tiDbPatterns;
    document.getElementById('task-tidb-patterns').textContent = rules?.tablePattern || rules?.columnPattern
        ? `保存时校验 · 表名 ${rules.tablePattern || '不限'} · 字段名 ${rules.columnPattern || '不限'}`
        : '尚未设置额外的命名正则';
}

function openTiDbMapping() {
    if (!isTiDbMappingTask()) return;
    const draft = collectTaskForm();
    if (!draft.tables.length) return showToast('请先勾选源表');
    if (!draft.targetDatabase) return showToast('请先选择目标数据库');
    state.tiDbMapping = {draft, snapshot: JSON.stringify(draft)};
    tiDbMappingField('options').reset();
    tiDbMappingField('prefix').value = draft.tablePrefix;
    if (state.tiDbPatterns) {
        tiDbMappingField('table-pattern').value = draft.tiDbTablePattern;
        tiDbMappingField('column-pattern').value = draft.tiDbColumnPattern;
    }
    if (state.tiDbNaming) {
        const naming = state.tiDbNaming;
        tiDbMappingField('strip').value = naming.stripPrefix;
        tiDbMappingField('prefix').value = naming.prefix;
        tiDbMappingField('case').value = naming.letterCase;
        tiDbMappingField('snake').checked = naming.snakeCase;
        tiDbMappingField('renames').value = Object.entries(naming.renames).map(([src, target]) => `${src}=${target}`).join('\n');
    }
    tiDbMappingField('scope').textContent = `已选 ${draft.tables.length} 张表 · ${selectedTiDbDatabase()} → ${draft.targetDatabase}`;
    invalidateTiDbMapping('请预览命名结果，或导入已编辑的映射工作簿。');
    document.getElementById('task-modal').inert = true;
    tiDbMappingField('modal').classList.remove('hidden');
    tiDbMappingField('modal').querySelector('.modal-box').scrollTop = 0;
    tiDbMappingField('strip').focus({preventScroll:true});
}

function tiDbMappingOptions(importing) {
    const renames = Object.create(null);
    if (!importing) {
        for (const line of tiDbMappingField('renames').value.split('\n')) {
            if (!line.trim()) continue;
            const [source, target, extra] = line.split('=').map(part => part.trim());
            if (!source || !target || extra !== undefined) throw new Error('字段字典每行须为「源字段=目标字段」');
            if (Object.hasOwn(renames, source)) throw new Error(`字段字典重复指定了 ${source}`);
            renames[source] = target;
        }
    }
    return {
        stripPrefix: tiDbMappingField('strip').value,
        prefix: tiDbMappingField('prefix').value,
        letterCase: tiDbMappingField('case').value,
        snakeCase: tiDbMappingField('snake').checked,
        preserveExisting: tiDbMappingField('preserve').checked,
        renames,
        tablePattern: tiDbMappingField('table-pattern').value.trim(),
        columnPattern: tiDbMappingField('column-pattern').value.trim()
    };
}

function updateTiDbMappingActions() {
    const view = state.tiDbMapping;
    for (const button of document.querySelectorAll('#tidb-mapping-modal .tidb-mapping-actions button')) {
        button.disabled = !!view?.request;
    }
    tiDbMappingField('apply').disabled = !view?.rows || !!view.request
        || (view.overwrite && !tiDbMappingField('confirm').checked);
}

function invalidateTiDbMapping(message) {
    const view = state.tiDbMapping;
    if (!view) return;
    view.request?.abort();
    view.request = view.rows = null;
    tiDbMappingField('rows').replaceChildren();
    tiDbMappingField('confirm').checked = false;
    tiDbMappingField('overwrite').classList.add('hidden');
    tiDbMappingField('status').textContent = message;
    updateTiDbMappingActions();
}

function tiDbDraftCurrent(view) {
    return isTiDbMappingTask() && view.snapshot === JSON.stringify(collectTaskForm());
}

function readTiDbWorkbook(file) {
    if (!/\.xlsx$/i.test(file.name) || !file.size || file.size > 8 * 1024 * 1024) {
        throw new Error('请选择非空的 .xlsx 工作簿，文件不能超过 8 MiB');
    }
    return new Promise((resolve, reject) => {
        const reader = new FileReader();
        reader.onload = () => resolve(reader.result.slice(reader.result.indexOf(',') + 1));
        reader.onerror = () => reject(new Error('读取工作簿失败，请检查文件是否可用'));
        reader.readAsDataURL(file);
    });
}

function downloadTiDbWorkbook(workbook) {
    const binary = atob(workbook);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
    const link = document.createElement('a');
    link.href = URL.createObjectURL(new Blob([bytes], {type:'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'}));
    link.download = 'tidb-mapping.xlsx';
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}

function renderTiDbMapping(view, result, options, file) {
    const {draft} = view;
    const pending = new Set(draft.tables);
    let changes = 0;
    let errors = 0;
    const list = document.createDocumentFragment();
    for (const row of result.rows) {
        if (!pending.delete(row.table)) throw new Error('预览与当前选表不一致，请重新预览');
        const oldTarget = draft.customMappings[row.table];
        const oldColumns = draft.tableColumns[row.table];
        const changed = (oldTarget && oldTarget !== row.target)
            || (oldColumns && JSON.stringify(oldColumns) !== JSON.stringify(row.columns));
        if (changed) changes++;
        if (row.issues.length) errors++;
        const card = document.createElement('article');
        card.className = 'task-incident';
        const fields = Object.keys(row.columns);
        card.innerHTML = `<strong>${esc(row.table)} → ${esc(row.target)}</strong>
            <p>源主键 ${esc(row.keys.join('、') || '未识别')} · 同步 ${fields.length} 个字段${changed ? ' · 将替换已有映射' : ''}</p>
            ${row.issues.map(issue => `<p class="tidb-mapping-issue">${esc(issue)}</p>`).join('')}`;
        if (fields.length) {
            const detail = document.createElement('details');
            detail.innerHTML = '<summary>查看字段映射</summary>';
            detail.addEventListener('toggle', () => {
                if (!detail.open) return;
                const table = document.createElement('table');
                table.className = 'data-table';
                table.innerHTML = `<thead><tr><th>源字段</th><th>目标字段</th></tr></thead><tbody>${fields.map(name =>
                    `<tr><td>${esc(name)}${row.keys.includes(name) ? '（主键）' : ''}</td><td>${esc(row.columns[name])}</td></tr>`
                ).join('')}</tbody>`;
                detail.append(table);
            }, {once:true});
            card.append(detail);
        }
        list.append(card);
    }
    if (pending.size) throw new Error('预览缺少部分选表，请重新预览');
    const valid = result.valid && !errors;
    const status = tiDbMappingField('status');
    const source = file ? `Excel 导入 · ${file.name}` : '规则预览';
    status.textContent = `${source} · 共 ${result.rows.length} 张表 · ` + (valid ? '校验通过，可应用到草稿。' : `${errors} 张表需修正，请核对后重新预览。`);
    tiDbMappingField('rows').replaceChildren(list);
    if (valid) {
        view.rows = result.rows;
        view.options = options;
        view.importing = !!file;
        view.overwrite = changes > 0 || !!draft.customProjection;
        if (view.overwrite) {
            tiDbMappingField('warning').textContent = '确认' + [changes ? `替换 ${changes} 张表已有的映射` : '',
                draft.customProjection ? '所选表使用字段映射覆盖自定义投影' : ''].filter(Boolean).join('，');
            tiDbMappingField('overwrite').classList.remove('hidden');
        }
    }
    status.scrollIntoView({block:'start'});
}

async function requestTiDbMapping(operation, file) {
    const view = state.tiDbMapping;
    if (!view || view.request) return;
    const exporting = operation === 'export';
    const status = tiDbMappingField('status');
    const previous = status.textContent;
    if (exporting) status.textContent = '正在生成工作簿…';
    else invalidateTiDbMapping(file ? '正在读取工作簿并校验映射…' : '正在读取源表结构并检查命名和路由…');
    const request = view.request = new AbortController();
    updateTiDbMappingActions();
    try {
        const options = tiDbMappingOptions(!!file);
        const payload = {draft:view.draft, ...options};
        if (file) payload.workbook = await readTiDbWorkbook(file);
        if (request.signal.aborted) return;
        if (!tiDbDraftCurrent(view)) return invalidateTiDbMapping('任务草稿已变化，请关闭后重新打开映射。');
        const result = await api(`/api/tasks/tidb-mapping/${operation}`, {
            method:'POST', body:JSON.stringify(payload), signal:request.signal
        });
        if (request.signal.aborted) return;
        if (!tiDbDraftCurrent(view)) return invalidateTiDbMapping('任务草稿已变化，请关闭后重新打开映射。');
        if (exporting) {
            downloadTiDbWorkbook(result.workbook);
            status.textContent = previous;
            showToast('已按命名规则导出工作簿');
        } else {
            renderTiDbMapping(view, result, options, file);
        }
    } catch (error) {
        if (request.signal.aborted) return;
        if (exporting) {
            status.textContent = previous;
            showToast('导出失败 · ' + error.message);
        } else {
            status.textContent = error.message;
            status.scrollIntoView({block:'nearest'});
        }
    } finally {
        if (view.request === request) {
            view.request = null;
            updateTiDbMappingActions();
        }
    }
}

function applyTiDbMapping() {
    const view = state.tiDbMapping;
    if (!view?.rows || tiDbMappingField('apply').disabled) return;
    if (!tiDbDraftCurrent(view) || JSON.stringify(view.options) !== JSON.stringify(tiDbMappingOptions(view.importing))) {
        invalidateTiDbMapping('任务草稿或命名规则已变化，请重新打开映射并预览。');
        return;
    }
    const rows = view.rows;
    for (const row of rows) {
        state.batchTableKeys[row.table] = row.keys;
        state.customMappings.set(row.table, row.target);
        state.tableColumns.set(row.table, row.columns);
    }
    const {tablePattern, columnPattern} = view.options;
    state.tiDbPatterns = {tablePattern, columnPattern};
    if (!view.importing) state.tiDbNaming = view.options;
    showTiDbPatterns();
    refreshMappingTables();
    displayMapping();
    closeModal('tidb-mapping-modal');
    document.getElementById('task-mapping-panel').open = true;
    document.getElementById('mapping-table').focus();
    showToast(`已将 ${rows.length} 张表的映射应用到草稿，请核对后保存同步任务`);
}

tiDbMappingField('options').addEventListener('input', () => invalidateTiDbMapping('规则已修改，请重新预览或导入。'));
tiDbMappingField('confirm').addEventListener('change', updateTiDbMappingActions);
tiDbMappingField('file').addEventListener('change', event => {
    const file = event.target.files[0];
    event.target.value = '';
    if (file) requestTiDbMapping('import', file);
});

function openBatchTableConfig() {
    const draft = collectTaskForm();
    if (!draft.tables.length) { showToast('请先选择要设置的表'); return; }
    state.batchTableConfig = {draft};
    document.getElementById('batch-table-database').value = draft.targetDatabase;
    document.getElementById('batch-table-prefix').value = draft.tablePrefix;
    document.getElementById('batch-table-lowercase').checked = draft.lowerCaseTableName;
    document.getElementById('batch-table-replace').checked = false;
    document.getElementById('batch-table-keys').checked = true;
    document.getElementById('batch-table-summary').textContent = `已选 ${draft.tables.length} 张表`;
    document.getElementById('batch-table-preview').replaceChildren();
    document.getElementById('apply-batch-table-config').disabled = true;
    document.getElementById('batch-table-config-modal').classList.remove('hidden');
}

function batchTableOptions() {
    return {
        targetDatabase: document.getElementById('batch-table-database').value.trim(),
        prefix: document.getElementById('batch-table-prefix').value.trim(),
        lowerCase: document.getElementById('batch-table-lowercase').checked,
        replaceCustomRoutes: document.getElementById('batch-table-replace').checked,
        refreshKeys: document.getElementById('batch-table-keys').checked
    };
}

async function previewBatchTableConfig() {
    const view = state.batchTableConfig;
    if (!view) return;
    const request = batchTableOptions();
    view.request = request;
    view.preview = null;
    const control = document.getElementById('apply-batch-table-config');
    const summary = document.getElementById('batch-table-summary');
    control.disabled = true;
    summary.textContent = '正在读取主键并检查路由…';
    let result;
    try {
        result = await api('/api/tasks/batch-table-configuration',{method:'POST',
            body:JSON.stringify({draft:view.draft,...request})});
    } catch (error) {
        if (state.batchTableConfig === view && view.request === request) summary.textContent = error.message;
        return;
    }
    if (state.batchTableConfig !== view || view.request !== request) return;
    view.preview = result;
    document.getElementById('batch-table-preview').innerHTML = result.rows.map(row =>
        `<article class="task-incident"><strong>${esc(row.table)} → ${esc(row.target)}</strong>
        <p>主键 ${esc(row.keys.join('、') || '未识别')}</p>
        ${row.issues.map(issue => `<p>${esc(issue)}</p>`).join('')}
        ${(row.warnings || []).map(warning => `<p>待核实 · ${esc(warning)}</p>`).join('')}</article>`).join('');
    summary.textContent = [result.valid ? `已预览 ${result.rows.length} 张表，可应用到草稿。` : '请先修正有问题的表或路由规则。',
        result.inspectedTables < result.rows.length ? `已尝试读取前 ${result.inspectedTables} 张表的结构。` : '',
        ...(result.warnings || [])].filter(Boolean).join(' ');
    control.disabled = !result.valid || JSON.stringify(request) !== JSON.stringify(batchTableOptions());
}

function applyBatchTableConfig() {
    const view = state.batchTableConfig;
    if (!view?.preview?.valid || JSON.stringify(view.request) !== JSON.stringify(batchTableOptions())
        || JSON.stringify(view.draft) !== JSON.stringify(collectTaskForm())) {
        showToast('配置已变化，请关闭后重新预览'); return;
    }
    const database = document.getElementById('task-target-db');
    if (![...database.options].some(option => option.value === view.request.targetDatabase))
        database.add(new Option(view.request.targetDatabase,view.request.targetDatabase));
    database.value = view.request.targetDatabase;
    document.getElementById('task-prefix').value = view.request.prefix;
    document.getElementById('task-lower-case').checked = view.request.lowerCase;
    for (const [table,route] of Object.entries(view.preview.routes)) state.customMappings.set(table,route);
    state.batchTableKeys = Object.fromEntries(Object.entries(view.preview.keys));
    refreshMappingTables();
    displayMapping();
    closeModal('batch-table-config-modal');
    showToast('已应用到任务草稿');
}

document.getElementById('batch-table-config-modal').addEventListener('input', () => {
    document.getElementById('apply-batch-table-config').disabled = true;
});

const probeStates={DISABLED:'探针未启用',WAITING:'等待发送',AWAITING_TARGET:'已提交，正在等待目标可查',
    DELIVERED:'已在目标查到本次探针',DELAYED:'目标可查超过阈值',SOURCE_ERROR:'源端无法提交',
    SOURCE_COMMIT_UNKNOWN:'源端提交待确认',TARGET_ERROR:'目标端无法查询',TASK_STOPPED:'任务当前未运行',
    CONFIGURATION_CHANGED:'任务配置已变化，请重新配置探针',DEFERRED:'相关操作正在执行，探针等待'};

function renderProbe(view,probe,settings) {
    const suffix=probe.latencyMs!=null?' · 最近一次测量 '+probe.latencyMs+' ms':'';
    document.getElementById('task-probe-status').textContent=(probeStates[probe.state]||probe.state)+suffix;
    if(!settings)return;
    const tables=(view.task.tables||[]).filter(table=>/\.dsp_cdc_probe$/i.test(table));
    const table=document.getElementById('task-probe-table');
    table.replaceChildren(...tables.map(name=>new Option(name,name)));
    if(probe.settings?.table)table.value=probe.settings.table;
    document.getElementById('task-probe-enabled').checked=!!probe.settings?.enabled;
    document.getElementById('task-probe-interval').value=probe.settings?.intervalSeconds||60;
    document.getElementById('task-probe-threshold').value=probe.settings?.alertAfterSeconds||30;
    document.getElementById('task-probe-save').disabled=!tables.length&&!probe.settings;
    if(!tables.length&&!probe.settings)
        document.getElementById('task-probe-status').textContent+=' · 当前任务没有专用表 dsp_cdc_probe';
}

function renderTrendChart(view) {
    const metric=document.getElementById('task-trend-metric').value;
    const canvas=document.getElementById('task-trends-chart');
    const paint=canvas.getContext('2d');
    paint.clearRect(0,0,canvas.width,canvas.height);
    const history=view.points||[];
    const measured=history.filter(point=>point[metric]!=null&&Number.isFinite(Number(point[metric])));
    const summary=document.getElementById('task-trends-summary');
    canvas.classList.toggle('hidden',!measured.length);
    if(!measured.length)summary.textContent='最近 24 小时暂无该指标样本。';
    else {
        const numbers=measured.map(point=>Number(point[metric]));
        const minimum=Math.min(0,...numbers), maximum=Math.max(1,...numbers);
        const left=46, right=canvas.width-20, top=12, bottom=canvas.height-28;
        const end=Date.now(), start=end-86400000;
        const color=getComputedStyle(document.documentElement).getPropertyValue('--text').trim()||'#52617a';
        paint.strokeStyle=color;paint.fillStyle=color;paint.font='12px sans-serif';
        paint.globalAlpha=.35;paint.beginPath();paint.moveTo(left,top);paint.lineTo(left,bottom);paint.lineTo(right,bottom);paint.stroke();
        paint.globalAlpha=1;paint.fillText(maximum.toLocaleString(),4,22);
        paint.fillText('24 小时前',left,bottom+18);paint.fillText('现在',right-28,bottom+18);
        paint.strokeStyle='#628dff';paint.fillStyle='#628dff';paint.lineWidth=2;
        let previous=null;
        for(const point of history) {
            if(point[metric]==null||!Number.isFinite(Number(point[metric]))) {previous=null;continue;}
            const x=left+(right-left)*Math.min(1,Math.max(0,(point.observedAt-start)/86400000));
            const y=bottom-(bottom-top)*(Number(point[metric])-minimum)/(maximum-minimum);
            if(previous&&point.observedAt-previous.at<=180000) {
                paint.beginPath();paint.moveTo(previous.x,previous.y);paint.lineTo(x,y);paint.stroke();
            }
            paint.fillRect(x-1,y-1,3,3);previous={x,y,at:point.observedAt};
        }
        summary.textContent=`有 ${measured.length} 个观测点 · 最近 ${measured.at(-1)[metric]} · ${diagnosticTime(measured.at(-1).observedAt)}`;
    }
    document.getElementById('task-trends-values').innerHTML=measured.slice(-20).reverse().map(point=>
        `<p>${esc(diagnosticTime(point.observedAt))} · ${esc(point[metric])}</p>`).join('');
}

async function openFlinkDiagnostics(id) {
    const view = {id};
    state.flinkDiagnostics = view;
    const task = state.tasks.find(item => item.id === id);
    document.getElementById('flink-diagnostics-title').textContent = 'Flink 运行诊断 · ' + (task?.name || id);
    document.getElementById('flink-diagnostics-modal').classList.remove('hidden');
    const status = document.getElementById('flink-diagnostics-status');
    const operators = document.getElementById('flink-operators');
    const recovery = document.getElementById('flink-recovery');
    const checkpoints = document.getElementById('flink-checkpoints');
    status.textContent = '正在读取…';
    [operators, recovery, checkpoints].forEach(element => element.replaceChildren());
    let data;
    try {
        data = await api('/api/tasks/' + encodeURIComponent(id) + '/flink-diagnostics');
    } catch (error) {
        if (state.flinkDiagnostics === view) status.textContent = error.message;
        return;
    }
    if (state.flinkDiagnostics !== view) return;

    const modes = {EMBEDDED: '内置 Flink', REMOTE: '远程 Flink', WORKER: 'Worker'};
    status.textContent = [modes[data.mode], data.jobId, diagnosticTime(data.observedAt)].filter(Boolean).join(' · ');
    const lines = [];
    if (data.restoredCheckpointId != null) {
        lines.push('本次从 #' + data.restoredCheckpointId + ' 恢复');
    }
    if (!data.positionManaged) {
        lines.push(data.mode === 'WORKER' ? '等待 Worker 分配后检查恢复位点' : '恢复由远程 Flink 集群管理');
    } else if (data.positionError) {
        lines.push(data.positionError);
    } else if (data.positionResetPending) {
        lines.push('已有检查点与当前任务配置不兼容');
    } else if (data.resumeCheckpointId != null) {
        lines.push((data.mode === 'WORKER' ? 'Worker 执行配置的恢复候选 #' : '当前配置的恢复候选 #') +
            data.resumeCheckpointId + ' · ' + diagnosticTime(data.resumeCheckpointTime));
    } else {
        lines.push('当前没有可用的恢复候选');
    }
    recovery.textContent = lines.join('。');
    const live = data.live || {};
    const number = value => value == null ? '未采集' : Number(value).toLocaleString('zh-CN', {maximumFractionDigits: 1});
    const table = (headers, rows) => '<div class="table-wrap"><table><thead><tr>' +
        headers.map(header => '<th scope="col">' + esc(header) + '</th>').join('') +
        '</tr></thead><tbody>' + rows.map(row => '<tr>' +
            row.map(value => '<td>' + esc(value) + '</td>').join('') + '</tr>').join('') + '</tbody></table></div>';
    if (live.operatorsAvailable && live.operators.length) {
        operators.innerHTML = table(['算子', '并行度', '输入/秒', '输出/秒', '最大反压 ms/s', '最大空闲 ms/s', '最大忙碌 ms/s'],
            live.operators.map(row => [row.name, row.parallelism, number(row.inPerSecond), number(row.outPerSecond),
                number(row.maxBackpressuredMs), number(row.maxIdleMs), number(row.maxBusyMs)]));
        const mostPressured = live.operators.reduce((highest, row) =>
            (row.maxBackpressuredMs ?? 0) > (highest?.maxBackpressuredMs ?? 0) ? row : highest, null);
        if (mostPressured?.maxBackpressuredMs >= 500) {
            const note = document.createElement('p');
            note.textContent = mostPressured.name + ' 反压较高（' + number(mostPressured.maxBackpressuredMs) +
                ' ms/s）。可结合下游吞吐和目标提交时间排查。';
            operators.append(note);
        }
        if (live.operatorsTruncated) operators.append('仅显示前 16 个算子。');
    } else {
        operators.textContent = live.operatorsAvailable ? '当前作业暂无算子记录。' : '当前没有实时算子数据。';
    }
    const checkpointStates = {COMPLETED: '完成', FAILED: '失败', IN_PROGRESS: '进行中'};
    const failureReasons = {
        CHECKPOINT_EXPIRED: '检查点超时', CHECKPOINT_SUBSUMED: '被较新的检查点取代',
        NOT_ALL_REQUIRED_TASKS_RUNNING: '部分子任务未运行', IO_EXCEPTION: '存储 I/O 异常',
        CHECKPOINT_DECLINED: '子任务拒绝检查点', TASK_FAILURE: '子任务失败',
        CHECKPOINT_ASYNC_EXCEPTION: '异步保存状态失败', FINALIZE_CHECKPOINT_FAILURE: '提交检查点失败',
        OTHER: '查看 Flink 日志'
    };
    if (live.checkpointsAvailable && live.checkpoints.length) {
        checkpoints.innerHTML = table(['编号', '状态', '触发时间', '耗时 ms', '已确认/总子任务', '失败原因'],
            live.checkpoints.map(row => ['#' + row.id, checkpointStates[row.status], diagnosticTime(row.triggeredAt),
                row.durationMs == null ? '—' : number(row.durationMs), row.total == null || row.acknowledged == null
                    ? '—' : row.acknowledged + '/' + row.total,
                failureReasons[row.failureReason] || row.failureReason || '—']));
    } else {
        checkpoints.textContent = live.checkpointsAvailable ? '当前作业暂无检查点记录。' : '当前没有实时检查点历史。';
    }
}

async function openTaskTrends(id,settings=true) {
    const task=state.tasks.find(item=>item.id===id);
    const view={id,task:task||{name:id,tables:[]}};
    state.taskTrends=view;
    document.getElementById('task-trends-title').textContent='同步探针与趋势 · '+view.task.name;
    document.getElementById('task-trends-modal').classList.remove('hidden');
    document.getElementById('task-probe-config').classList.toggle('hidden',state.user?.role!=='ADMIN');
    document.getElementById('task-probe-status').textContent='正在读取…';
    if(settings) document.getElementById('task-probe-save').disabled=true;
    document.getElementById('task-trends-summary').textContent='正在读取…';
    document.getElementById('task-trends-chart').classList.add('hidden');
    document.getElementById('task-trends-values').replaceChildren();
    const base='/api/tasks/'+encodeURIComponent(id);
    const [probe,points]=await Promise.allSettled([api(base+'/sync-probe'),api(base+'/sync-trends')]);
    if(state.taskTrends!==view)return;
    if(probe.status==='fulfilled') renderProbe(view,probe.value,settings);
    else document.getElementById('task-probe-status').textContent=probe.reason.message;
    if(points.status==='fulfilled') {view.points=points.value;renderTrendChart(view);}
    else document.getElementById('task-trends-summary').textContent=points.reason.message;
}

async function saveTaskProbe() {
    const view=state.taskTrends;
    if(!view)return;
    const enabled=document.getElementById('task-probe-enabled').checked;
    if(enabled&&!confirm('确认两端都是专用探针表？启用后控制台会定期更新源表中主键为 1 的探针记录。'))return;
    const probe=await api('/api/tasks/'+encodeURIComponent(view.id)+'/sync-probe',{method:'PUT',
        body:JSON.stringify({enabled,table:document.getElementById('task-probe-table').value,
            intervalSeconds:Number(document.getElementById('task-probe-interval').value),
            alertAfterSeconds:Number(document.getElementById('task-probe-threshold').value)})});
    if(state.taskTrends===view)renderProbe(view,probe,true);
}

document.getElementById('task-trend-metric').addEventListener('change',()=>{
    if(state.taskTrends)renderTrendChart(state.taskTrends);
});

async function openTaskWal(id, refresh = false) {
    const previous = refresh && state.taskWal?.id === id ? state.taskWal.previous : new Map();
    const view = {id,previous};
    state.taskWal = view;
    const summary = document.getElementById('task-wal-summary');
    const rows = document.getElementById('task-wal-rows');
    const request = document.getElementById('refresh-task-wal');
    request.disabled = true;
    summary.textContent = '正在读取复制槽…';
    if (!refresh) rows.replaceChildren();
    document.getElementById('task-wal-modal').classList.remove('hidden');
    try {
        const data = await api('/api/tasks/' + encodeURIComponent(id) + '/wal-slots');
        if (state.taskWal !== view) return;
        const labels = {ACTIVE:'活跃',INACTIVE:'未活跃',MISSING:'槽不存在',OTHER_DATABASE:'属于其他数据库',
            NO_RESTART_LSN:'没有保留起点',UNAVAILABLE:'无法读取'};
        const bytes = value => /^-?\d+$/.test(value || '') ? BigInt(value).toLocaleString() + ' 字节' : '暂无';
        rows.innerHTML = data.slots.map(slot => {
            const prior = previous.get(slot.name);
            const motion = prior && slot.confirmedLsn
                ? prior === slot.confirmedLsn ? ' · 确认位点较上次未变化' : ' · 确认位点较上次有变化' : '';
            return `<article class="task-incident"><strong>${esc(slot.taskName)}${slot.archived ? ' · 归档原任务' : ''}</strong>
              <p><code>${esc(slot.name)}</code> · ${esc(labels[slot.state] || slot.state)}${motion}</p>
              <p>保留起点 ${esc(slot.restartLsn || '暂无')} · 已确认 ${esc(slot.confirmedLsn || '暂无')}</p>
              <p>保留 WAL ${esc(bytes(slot.retainedBytes))} · 待确认 WAL ${esc(bytes(slot.unconfirmedBytes))}</p></article>`;
        }).join('');
        view.previous = new Map(data.slots.filter(slot => slot.confirmedLsn).map(slot => [slot.name,slot.confirmedLsn]));
        summary.textContent = '最近读取 ' + diagnosticTime(data.observedAt) + (data.byteMetrics ? '' : ' · 当前数据库未返回 WAL 字节数');
    } catch (error) {
        if (state.taskWal === view) summary.textContent = error.message;
    } finally {
        if (state.taskWal === view) request.disabled = false;
    }
}

async function previewTaskChange(payload) {
    const view = {payload};
    state.taskChange = view;
    const content = document.getElementById('task-change-content');
    const save = document.getElementById('confirm-task-change');
    save.disabled = true;
    content.textContent = '正在核对草稿、同步位点及表结构…';
    document.getElementById('task-change-modal').classList.remove('hidden');
    try {
        const result = await api('/api/tasks/' + encodeURIComponent(payload.id) + '/change-preview', {
            method: 'POST', body: JSON.stringify(payload)
        });
        if (state.taskChange !== view) return;
        view.revision = result.revision;
        content.innerHTML = `<article class="task-incident"><strong>下次启动</strong><p>${esc(result.startup.message)}</p>
            ${result.startup.checkpointId != null ? `<p>检查点 #${esc(result.startup.checkpointId)}</p>` : ''}
            ${(result.changedSettings || []).length ? `<p>配置变化 · ${esc(result.changedSettings.join('、'))}</p>` : ''}
            ${inspectionFindingsMarkup(result.findings)}</article>`;
        const findings = new Map(result.inspected.map(item => [item.sourceTable, item.findings]));
        for (const change of result.changes) {
            const row = document.createElement('article');
            row.className = 'task-incident';
            let label = {ADDED: '新增', REMOVED: '移除', CHANGED: '修改'}[change.kind];
            row.innerHTML = `<strong>${esc(change.table)} · ${esc(label)}</strong>
                <p>路由 ${esc(change.previousTarget || '无')} → ${esc(change.proposedTarget || '无')}</p>
                <p>主键 ${esc(change.previousKeys.join('、') || '未声明')} → ${esc(change.proposedKeys.join('、') || '未声明')}</p>
                ${change.changedFields.length ? `<p>映射变更字段 ${change.changedFields.map(field => esc(`${field.sourceField}（${field.previousTarget || '忽略'} → ${field.proposedTarget || '忽略'}）`)).join('、')}</p>` : ''}
                ${inspectionFindingsMarkup(findings.get(change.table))}`;
            content.append(row);
        }
        if (!result.changes.length) content.insertAdjacentHTML('beforeend', '<p>表范围、映射和主键未变更。</p>');
        if (result.inspected.length < result.totalTablesToInspect) {
            const note = document.createElement('p');
            note.textContent = `已读元数据 ${result.inspected.length} / ${result.totalTablesToInspect} 张表。可在上线体检中分批核查剩余表。`;
            content.append(note);
        }
        save.disabled = false;
    } catch (error) {
        if (state.taskChange === view) content.textContent = error.message;
    }
}

async function saveTaskPayload(payload, revision) {
    if (payload.id) {
        await api('/api/tasks/' + encodeURIComponent(payload.id), {
            method: 'PUT', headers: {'X-Task-Revision': revision}, body: JSON.stringify(payload)
        });
        closeModal('task-change-modal');
    } else {
        await api('/api/tasks', {method: 'POST', body: JSON.stringify(payload)});
    }
    closeModal('task-modal');
    showToast('同步任务已保存');
    await refreshAll();
}

document.getElementById('task-form').addEventListener('submit', async event => {
    event.preventDefault();
    const payload = collectTaskForm();
    if (!payload.tables.length) {
        showToast('请至少选择一张同步表');
        return;
    }
    try {
        if (payload.id) await previewTaskChange(payload);
        else await saveTaskPayload(payload);
    } catch (error) {
        showToast('保存失败 · ' + error.message);
    }
});

async function confirmTaskChange() {
    const view = state.taskChange;
    if (!view?.revision) return;
    const save = document.getElementById('confirm-task-change');
    if (save.disabled) return;
    save.disabled = true;
    try { await saveTaskPayload(view.payload,view.revision); }
    catch (error) {
        showToast(error.message);
        if (state.taskChange === view) save.disabled = false;
    }
}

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

async function showTableProgress(id) {
    const request = {};
    state.tableProgressView = {id, request};
    const task = state.tasks.find(item => item.id === id);
    document.getElementById('table-progress-title').textContent = `表级同步进度 · ${task?.name || id}`;
    const summary = document.getElementById('table-progress-summary');
    const content = document.getElementById('table-progress-content');
    content.replaceChildren();
    summary.textContent = '正在读取进度…';
    document.getElementById('table-progress-modal').classList.remove('hidden');
    try {
        const rows = await api('/api/tasks/' + encodeURIComponent(id) + '/table-progress');
        if (state.tableProgressView?.request !== request) return;
        const phases = {CONNECTING: '连接源库', SNAPSHOT_PENDING: '等待全量读取', SNAPSHOT_SEEN: '全量已读取部分数据',
            SNAPSHOT_COMPLETE: '全量已完成', STREAMING: '增量采集中', UNAVAILABLE: '暂无阶段数据'};
        summary.textContent = rows.length ? '按源表显示。多个源表汇聚到同一目标时，共用该目标表的提交时间。' : '当前任务没有同步表';
        content.innerHTML = rows.length ? `<div class="table-wrap"><table class="data-table parity-field-table">
            <thead><tr><th>源表</th><th>目标表</th><th>采集阶段</th><th>最近采集</th><th>最近目标提交</th></tr></thead>
            <tbody>${rows.map(row => `<tr><th scope="row">${esc(row.sourceTable)}</th><td>${esc(row.targetTable)}</td>
                <td>${esc(phases[row.phase] || row.phase)}</td><td>${esc(diagnosticTime(row.lastCaptureAt))}</td>
                <td>${esc(diagnosticTime(row.lastCommitAt))}</td></tr>`).join('')}</tbody></table></div>` : '';
    } catch (error) {
        if (state.tableProgressView?.request === request) summary.textContent = error.message;
    }
}

async function showTargetConflicts() {
    const task = collectTaskForm();
    if (!task.sinkId || !task.tables.length) throw new Error('请选择目标数据源和源表');
    const rows = await api('/api/tasks/target-conflicts', {method: 'POST', body: JSON.stringify(task)});
    openTextModal('目标表冲突检查', rows.length ? rows.map(row => row.kind === 'IMPLICIT_MERGE'
        ? `${row.targetTable} · 同一任务中多表映射到此表，请补充显式目标映射`
        : `${row.targetTable} · 与任务「${row.otherTask || row.otherTaskId}」共享，请核对主键`).join('\n')
        : '当前可解析的目标表未发现冲突。通配符路由需要在运行前另外核对。');
}

const inspectionSeverity = {
    BLOCKING: ['上线阻塞', 'badge-FAILED'],
    WARNING: ['建议处理', 'badge-WARN'],
    VERIFY: ['待实测', 'badge-info']
};

function inspectionFindings(rows) {
    return rows.length ? `<ul class="inspection-findings">${rows.map(row => {
        const [label, css] = inspectionSeverity[row.severity] || inspectionSeverity.VERIFY;
        return `<li><span class="badge ${css}">${label}</span>
            ${row.field ? `<code>${esc(row.field)}</code>` : ''} ${esc(row.message)}</li>`;
    }).join('')}</ul>` : '<p>已检查项未发现问题</p>';
}

async function openLaunchInspection(id, offset = 0, previousOffsets = []) {
    const view = {id, offset, previousOffsets, nextOffset: null};
    state.launchInspection = view;
    const task = state.tasks.find(row => row.id === id);
    document.getElementById('launch-inspection-title').textContent = `任务上线体检 · ${task?.name || id}`;
    const header = document.getElementById('launch-inspection-status');
    const summary = document.getElementById('launch-inspection-summary');
    const tables = document.getElementById('launch-inspection-tables');
    const next = document.querySelector('[data-action="inspection-next"]');
    const previous = document.querySelector('[data-action="inspection-previous"]');
    next.disabled = previous.disabled = true;
    header.textContent = '正在检查连接和表结构…';
    summary.replaceChildren();
    tables.replaceChildren();
    document.getElementById('launch-inspection-modal').classList.remove('hidden');
    try {
        const result = await api('/api/tasks/' + encodeURIComponent(id) + '/launch-inspection?offset=' + offset);
        if (state.launchInspection !== view) return;
        view.nextOffset = result.nextOffset;
        next.disabled = result.nextOffset == null;
        previous.disabled = previousOffsets.length === 0;
        header.textContent = result.tables.length
            ? `显示第 ${offset + 1}–${offset + result.tables.length} 张，共 ${result.totalTables} 张表`
            : '没有可检查的同步表';
        summary.innerHTML = `<div class="diagnostic-summary">
            <strong>连接与启动位点</strong>
            <p>${esc(result.startup.message)}${result.startup.checkpointId == null ? '' : ' · #' + esc(result.startup.checkpointId)}</p>
            ${inspectionFindings(result.findings)}</div>`;
        tables.innerHTML = result.tables.map(row => `<article class="task-incident">
            <div class="task-incident-heading"><strong>${esc(row.sourceTable)}</strong><code>${esc(row.targetTable)}</code></div>
            ${inspectionFindings(row.findings)}</article>`).join('');
    } catch (error) {
        if (state.launchInspection !== view) return;
        previous.disabled = previousOffsets.length === 0;
        header.textContent = error.message;
    }
}

async function showStartPreflight(id) {
    const result = await api('/api/tasks/' + encodeURIComponent(id) + '/preflight');
    const readiness = {
        READY: '源库可连接，基础 CDC 参数检查通过',
        CHECK_REQUIRED: '源库可连接，部分 CDC 条件待确认',
        UNREACHABLE: '控制台未能通过源库连接检查',
        NOT_CHECKED: '尚未检查源库'
    };
    const lines = [result.message, readiness[result.sourceReadiness]];
    if (result.checkpointId != null) {
        lines.push(`检查点 #${result.checkpointId} · ${new Date(result.checkpointTime).toLocaleString()}`);
    }
    openTextModal('启动预检', lines.filter(Boolean).join('\n'));
}

async function startTask(id) {
    try {
        const path = '/api/tasks/' + encodeURIComponent(id);
        const preflight = await api(path + '/preflight');
        if (preflight.blocked) { showToast(preflight.message); return; }
        if (preflight.mode === 'RESUME') {
            const risk = await api(path + '/log-retention-risk').catch(() => null);
            if (risk?.state === 'RISK' && !confirm(risk.message + '\n仍要提交恢复请求？')) return;
        }
        if (['FULL', 'CONFIGURED', 'EXTERNAL'].includes(preflight.mode) && !confirm(preflight.message + '\n确认启动？')) return;
        const result=await api(path + '/start', { method: 'POST' });
        showToast(result.status === 'QUEUED' ? '任务已排队，原因见任务卡片' : result.status === 'UNKNOWN'
            ? '提交状态未知，禁止重复启动' : result.status === 'FAILED' ? '节点启动失败，请检查节点日志' : '同步作业已提交启动');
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
    document.getElementById('clone-allow-shared-target').checked = false;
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
                tablePrefix: document.getElementById('clone-table-prefix').value.trim(),
                allowSharedTarget: String(document.getElementById('clone-allow-shared-target').checked),
            })
        });
        closeModal('clone-modal');
        showToast('已成功克隆同步任务');
        await refreshAll();
    } catch (err) {
        showToast('克隆失败: ' + err.message);
    }
});

const diagnosticStateLabels = {
    SOURCE_IDLE: '近期未观察到源端变更', SOURCE_CONNECTING: '正在连接源库',
    SINK_BACKLOG: '目标写入缓冲持续积压', SINK_COMMIT_DELAY: '目标提交长时间未确认', CHECKPOINT_FAILURES: '检查点连续中止', CHECKPOINT_STALLED: '有采集活动，检查点长时间未完成',
    OBSERVING: '运行中', RECOVERING: '作业正在恢复', FAILED: '作业失败', STOPPED: '已停止',
    STARTING: '正在启动', STOPPING: '正在停止', FINISHED: '已完成', UNKNOWN: '作业状态待确认'
};

const diagnosticTime = millis => millis > 0 ? new Date(millis).toLocaleString() : '暂无记录';

async function showTaskLogs(id) {
    const task = state.tasks.find(item => item.id === id);
    const modal = document.getElementById('task-diagnostics-modal');
    const request = {};
    state.taskDiagnostics = {id, request};
    document.getElementById('task-diagnostics-title').textContent = `任务诊断 · ${task?.name || id}`;
    const summary = document.getElementById('task-diagnostics-summary');
    const timeline = document.getElementById('task-diagnostics-timeline');
    const logs = document.getElementById('task-diagnostics-logs');
    summary.textContent = '正在读取诊断…';
    timeline.replaceChildren();
    logs.textContent = '';
    document.getElementById('diagnostics-incidents-button').classList.toggle('hidden', state.user?.role !== 'ADMIN');
    const parityButton = document.getElementById('diagnostics-parity-button');
    parityButton.classList.toggle('hidden', !taskCards.get(id)?.card.querySelector('[data-action="open-parity"]'));
    modal.classList.remove('hidden');
    let rt;
    try {
        rt = await api('/api/tasks/' + encodeURIComponent(id) + '/diagnostics');
    } catch (error) {
        if (state.taskDiagnostics?.request === request) summary.textContent = error.message;
        return;
    }
    if (state.taskDiagnostics?.request !== request) return;
    const signals = rt.timeline || {};
    const verification = rt.latestVerification;
    const checkpoint = signals.lastCheckpointId ?? rt.resumeCheckpointId;
    const checkpointTime = signals.lastCheckpointAt || rt.resumeCheckpointTime;
    const commitSignal = {
        JDBC_ACK: 'JDBC 事务提交', STARROCKS_TRANSACTION_ACK: 'StarRocks 事务提交'
    }[signals.commitSignal];
    summary.innerHTML = `<div class="diagnostic-summary">
        <strong>${esc(diagnosticStateLabels[signals.state || rt.status] || rt.status)}</strong>
        ${rt.flinkJobId ? `<code>${esc(rt.flinkJobId)}</code>` : ''}
        ${rt.errorMessage ? `<p>${esc(rt.errorMessage)}</p>` : ''}
        </div><dl class="diagnostic-signals">
        <div><dt>最近采集</dt><dd>${esc(diagnosticTime(signals.lastCaptureAt))}</dd></div>
        <div><dt>最近目标提交</dt><dd>${esc(diagnosticTime(signals.lastCommitAt))}</dd>
            <small>${esc(commitSignal || '当前连接器暂无可核验信号')}</small></div>
        <div><dt>最近成功检查点</dt><dd>${checkpoint == null ? '暂无记录' : '#'+esc(checkpoint)+' · '+esc(diagnosticTime(checkpointTime))}</dd></div>
        </dl>`;
    const events = [
        [rt.startedAt, '作业启动', ''],
        [rt.startedAt, rt.restoredCheckpointId == null ? '' : '从检查点恢复', `#${rt.restoredCheckpointId} · ${diagnosticTime(rt.restoredCheckpointTime)}`],
        [signals.lastCaptureAt, '收到源端变更', ''],
        [signals.lastCommitAt, commitSignal, ''],
        [signals.lastCheckpointAt, '检查点完成', checkpoint == null ? '' : `#${checkpoint}`],
        [signals.oldestBufferedAt, '仍有目标写入等待提交', ''],
        [signals.lastCheckpointAbortAt, '检查点中止', `当前连续中止 ${signals.consecutiveCheckpointAborts || 0} 次`],
        [signals.lastWriteFailureAt, '目标写入失败', ''],
        [signals.lastFailureAt, '作业异常', rt.failureStage === 'LAUNCH' ? '启动阶段' : '执行阶段'],
        [verification?.finishedAt, rt.startedAt && verification?.startedAt >= rt.startedAt ? '本次启动后对账' : '历史对账',
            verification ? `${verification.table} · ${verification.status === 'MATCH' ? '一致' : '仍有差异'} · 源 ${verification.sourceRows} 行 / 目标 ${verification.targetRows} 行` : '']
    ].filter(([at, title]) => at > 0 && title).sort(([left], [right]) => right - left);
    timeline.innerHTML = events.map(([at, title, detail]) => `<li>
        <time>${esc(diagnosticTime(at))}</time><div><strong>${esc(title)}</strong>
        ${detail ? `<span>${esc(detail)}</span>` : ''}</div></li>`).join('');
    logs.textContent = rt.logs?.length ? rt.logs.join('\n') : '暂无该任务日志';
}

async function openTaskSchema(id, offset = null) {
    const task = state.tasks.find(item => item.id === id);
    const view = {id};
    state.taskSchema = view;
    const status = document.getElementById('task-schema-status');
    const findings = document.getElementById('task-schema-findings');
    const history = document.getElementById('task-schema-events');
    const sample = document.getElementById('sample-task-schema');
    const next = document.getElementById('next-task-schema');
    document.getElementById('task-schema-title').textContent = `表结构变更 · ${task?.name || id}`;
    document.getElementById('task-schema-modal').classList.remove('hidden');
    status.textContent = '正在读取…';
    findings.replaceChildren();
    history.replaceChildren();
    sample.classList.toggle('hidden', state.user?.role !== 'ADMIN');
    sample.disabled = true;
    next.classList.add('hidden');
    try {
        const base = '/api/tasks/' + encodeURIComponent(id) + '/schema-history';
        const result = offset == null ? await api(base) : await api(base + '?offset=' + offset, {method: 'POST'});
        if (state.taskSchema !== view) return;
        view.next = result.nextOffset;
        next.classList.toggle('hidden', result.nextOffset == null);
        status.textContent = result.observedAt ? '最近采样 ' + diagnosticTime(result.observedAt) : '尚未建立结构基线';
        findings.innerHTML = result.findings.filter(item => item.findings.length).map(item =>
            `<article class="task-incident"><strong>${esc(item.sourceTable)} → ${esc(item.targetTable)}</strong>
            ${inspectionFindingsMarkup(item.findings)}</article>`).join('');
        const types = {COLUMN_ADDED: '新增字段', COLUMN_REMOVED: '字段被移除', COLUMN_TYPE_CHANGED: '字段类型变化',
            PRIMARY_KEY_CHANGED: '主键变化', TABLE_MISSING: '表不存在', TABLE_PRESENT: '表已存在', MAPPING_INVALID: '字段或主键映射失效'};
        history.innerHTML = result.changes.map(change => `<article class="task-incident">
            <strong>${esc(change.table)} · ${esc(types[change.kind])}</strong>
            ${change.reviewRequired ? '<span class="badge badge-WARN">需要核查</span>' : ''}
            <p>${esc({SOURCE: '源端', TARGET: '目标端', ROUTE: '映射'}[change.side])} · ${esc(diagnosticTime(change.observedAt))}
            ${change.field ? ' · ' + esc(change.field) : ''}</p>
            ${change.before || change.after ? `<p>${esc(change.before || '无')} → ${esc(change.after || '无')}</p>` : ''}
        </article>`).join('') || '<p>暂无检测到的结构变化。</p>';
    } catch (error) {
        if (state.taskSchema === view) status.textContent = error.message;
    } finally {
        if (state.taskSchema === view) sample.disabled = false;
    }
}

async function openIncidents(id, refresh = false) {
    const task = state.tasks.find(item => item.id === id);
    const request = {};
    const outcomes = refresh && state.incidentView?.id === id ? state.incidentView.outcomes : null;
    state.incidentView = {id, request, selected: new Set(), outcomes};
    const modal = document.getElementById('task-incidents-modal');
    document.getElementById('task-incidents-title').textContent = `死信处置 · ${task?.name || id}`;
    if (!refresh) {
        document.getElementById('task-incidents-search').value = '';
        document.getElementById('task-incidents-filter').value = '';
    }
    const summary = document.getElementById('task-incidents-summary');
    summary.textContent = '正在读取死信记录…';
    document.getElementById('replay-incidents').disabled = true;
    document.getElementById('select-incidents').disabled = true;
    document.getElementById('task-incidents-list').replaceChildren();
    modal.classList.remove('hidden');
    try {
        const page = await api('/api/tasks/' + encodeURIComponent(id) + '/incidents');
        if (state.incidentView?.request !== request) return;
        state.incidentView.page = page;
        renderIncidents();
    } catch (error) {
        if (state.incidentView?.request === request) summary.textContent = error.message;
    }
}

const incidentReasons = {
    '22001': '字段值超过长度限制', '22003': '数值超出范围', '22007': '日期或时间格式无效',
    '22021': '字符编码无效', '22P02': '字段类型转换失败'
};

function renderIncidents() {
    const view = state.incidentView;
    const page = view?.page;
    if (!page) return;
    const query = document.getElementById('task-incidents-search').value.trim().toLowerCase();
    const filter = document.getElementById('task-incidents-filter').value;
    const rows = page.rows.filter(({incident, handling}) => {
        const keys = Object.entries(incident.keys || {}).flat();
        return (!filter || (filter === 'verified') === !!handling) &&
            [incident.table, incident.sqlState, incident.id, ...keys].join(' ').toLowerCase().includes(query);
    });
    const selectable = rows.filter(({incident, handling, sourceTable}) => !handling && sourceTable
        && ['INSERT', 'UPDATE', 'REPLACE'].includes(incident.operation));
    for (const id of view.selected) {
        if (!selectable.some(({incident}) => incident.id === id)) view.selected.delete(id);
    }
    view.selectable = selectable.map(entry => entry.incident.id);
    const select = document.getElementById('select-incidents');
    select.classList.toggle('hidden', !page.replayAvailable);
    select.disabled = !selectable.length || !!view.replaying;
    select.textContent = selectable.length > 25 ? '选择前 25 条' : '选择筛选结果';
    const replay = document.getElementById('replay-incidents');
    replay.classList.toggle('hidden', !page.replayAvailable);
    replay.disabled = !view.selected.size || !!view.replaying;
    replay.textContent = view.selected.size ? `重放所选 ${view.selected.size} 条` : '重放所选死信';
    document.getElementById('task-incidents-summary').textContent = page.rows.length
        ? `显示 ${rows.length} / ${page.rows.length} 条${page.truncated ? ' · 仅展示最近记录' : ''}`
        : '当前任务暂无可在控制台查看的死信记录';
    document.getElementById('task-incidents-list').innerHTML = rows.map(({incident, handling, sourceTable}) => {
        const selectableRow = page.replayAvailable && selectable.some(entry => entry.incident.id === incident.id);
        const outcome = view.outcomes?.rows.find(item => item.id === incident.id);
        const keys = Object.entries(incident.keys || {}).map(([name, value]) => `${name}=${value}`).join('，');
        return `<article class="task-incident">
            <div class="task-incident-heading"><strong>${esc(incident.table)}</strong>
            ${selectableRow ? `<label class="inline-check"><input type="checkbox" data-incident-select="${esc(incident.id)}"
                ${view.selected.has(incident.id) ? 'checked' : ''} ${view.replaying ? 'disabled' : ''}>选中重放</label>` : ''}
            <span class="badge ${handling ? 'badge-PASS' : 'badge-WARN'}">${handling ? '已核验' : '待处置'}</span></div>
            <p>${esc(diagnosticTime(incident.timestamp))} · ${esc(incident.operation)} · ${esc(incidentReasons[incident.sqlState] || '目标拒绝该行')}
            · SQLSTATE ${esc(incident.sqlState || '未知')} · 错误码 ${esc(incident.vendorCode)}</p>
            <p>脱敏主键 <code>${esc(keys || '暂无')}</code></p>
            ${handling ? `<p>核验人 ${esc(handling.actor)} · ${esc(diagnosticTime(handling.handledAt))}</p>` : ''}
            ${outcome ? `<p>${outcome.state === 'VERIFIED' ? '重放已核验' : '重放未确认'} ${esc(outcome.message || '')}</p>` : ''}
            <div class="task-actions">
                ${page.resumeAvailable ? `<button class="btn btn-outline btn-sm" data-action="incident-resume" data-id="${esc(incident.id)}">从检查点恢复</button>` : ''}
                ${sourceTable ? `<button class="btn btn-outline btn-sm" data-action="incident-parity" data-table="${esc(sourceTable)}">对账补数</button>` : ''}
                ${handling ? '' : `<button class="btn btn-ghost btn-sm" data-action="incident-verified" data-id="${esc(incident.id)}">标记已核验</button>`}
            </div>
        </article>`;
    }).join('');
    if (!rows.length && page.rows.length) document.getElementById('task-incidents-list').textContent = '没有匹配的记录';
}

for (const id of ['task-incidents-search', 'task-incidents-filter']) {
    document.getElementById(id).addEventListener(id.endsWith('search') ? 'input' : 'change', renderIncidents);
}

document.getElementById('task-incidents-list').addEventListener('change', event => {
    const view = state.incidentView;
    const id = event.target.dataset.incidentSelect;
    if (!id || !view || view.replaying) return;
    if (!event.target.checked) view.selected.delete(id);
    else if (view.selected.size < 25) view.selected.add(id);
    else showToast('每批最多选择 25 条死信');
    renderIncidents();
});

async function replayIncidents() {
    const view = state.incidentView;
    if (!view?.selected.size || view.replaying) return;
    if (!confirm('确认相关同步任务及源、目标表均已停写？将读取这些主键当前的源数据并写入目标。')) return;
    view.replaying = true;
    renderIncidents();
    try {
        const result = await api(`/api/tasks/${encodeURIComponent(view.id)}/incidents/replay`, {
            method: 'POST', body: JSON.stringify({ids: [...view.selected], confirmQuiesced: true})
        });
        if (state.incidentView === view) {
            view.outcomes = result;
            document.getElementById('task-incidents-filter').value = '';
            await openIncidents(view.id, true);
        }
        showToast(`已核验 ${result.verified} 条，未确认 ${result.failed} 条`);
    } finally {
        view.replaying = false;
        if (state.incidentView === view) renderIncidents();
    }
}

async function handleIncident(id, action) {
    const view = state.incidentView;
    if (!view) return;
    const prompt = action === 'resume' ? '已修复源数据或目标结构，确认从现有检查点恢复？' : '确认已核对目标数据并完成处置？';
    if (!confirm(prompt)) return;
    const outcome = await api(`/api/tasks/${encodeURIComponent(view.id)}/incidents/${encodeURIComponent(id)}/${action}`, {method: 'POST'});
    if (state.incidentView === view) await openIncidents(view.id, true);
    if (action === 'resume') {
        showToast(outcome.status === 'FAILED' || outcome.status === 'UNKNOWN'
            ? '恢复未确认，请查看任务诊断' : '已提交恢复请求，请查看任务诊断');
        await loadTasks();
    }
}

async function openIncidentParity(table) {
    const id = state.incidentView?.id;
    if (!id) return;
    closeModal('task-incidents-modal');
    await openParity(id);
    const select = document.getElementById('parity-table');
    if (state.parityTask === id && Array.from(select.options).some(option => option.value === table)) {
        select.value = table;
        select.dispatchEvent(new Event('input'));
    }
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

const pullField = name => document.getElementById('api-pull-' + name);
const pullEndpoint = '/api/api-pull/';
const pullTypes = ['BIGINT', 'DECIMAL', 'BOOLEAN', 'TEXT', 'DATE', 'DATETIME', 'JSON'];

function clearApiPullForm(clearAll = false) {
    state.apiPullPreview = null;
    state.apiPullTargets = null;
    if (clearAll) {
        state.apiPullList = null;
        state.apiPullPoolRequest = null;
        state.apiPullTasks = [];
        clearTimeout(state.apiPullTimer);
        pullField('tasks').replaceChildren();
        pullField('pool-status').replaceChildren();
        pullField('save-limits').disabled = true;
    }
    state.apiPullEditing = null;
    state.apiPullForm = null;
    state.apiPullActions = null;
    state.apiPullKnownFields = null;
    state.apiPullPriorKeys = [];
    pullField('editor-title').textContent = '配置拉取任务';
    for (const name of ['name','url','records','user','secret','token-url','scope','headers','body','param','cursor','table',
        'time-path','from-param','to-param','initial-from']) {
        pullField(name).value = '';
    }
    for (const name of ['fields','ddl-output','status']) pullField(name).replaceChildren();
    pullField('url').placeholder = 'https://api.example.com/orders';
    pullField('token-url').placeholder = '';
    pullField('interval').value = '0';
    const cronEl = pullField('cron');
    if (cronEl) cronEl.value = '';
    pullField('incremental').checked = false;
    pullField('lookback').value = '10';
    pullField('auth').value = 'NONE';
    pullField('method').value = 'GET';
    pullField('pagination').value = 'SINGLE';
    const loc = pullField('param-location');
    if (loc) loc.value = 'QUERY';
    pullField('mapping').classList.add('hidden');
    pullField('ddl-output').classList.add('hidden');
    pullField('action-modal').classList.add('hidden');
    for (const name of ['rotate-user','rotate-secret','rotate-headers']) pullField(name).value = '';
    updateApiPullVisibility();
}

function updateApiPullVisibility() {
    const auth = pullField('auth').value;
    const pages = pullField('pagination').value;
    const isPost = pullField('method').value === 'POST';
    for (const [control, show] of Object.entries({
        user: ['BASIC','OAUTH'].includes(auth), secret: ['BASIC','BEARER','OAUTH'].includes(auth),
        'token-url': auth === 'OAUTH', scope: auth === 'OAUTH', body: isPost,
        'param-location': isPost,
        param: pages !== 'SINGLE', cursor: pages === 'CURSOR', incremental: pullField('incremental').checked
    })) {
        const el = pullField(control + '-field');
        if (el) el.classList.toggle('hidden', !show);
    }
}

function pullSource() {
    const value = name => pullField(name)?.value ?? '';
    const headers = pullHeaders(value('headers'));
    if (value('method') === 'POST' && value('body').trim()) JSON.parse(value('body'));
    return {url:value('url').trim(), method:value('method'), records:value('records').trim(), auth:value('auth'), headers,
        username:value('user'), secret:value('secret'), tokenUrl:value('token-url').trim(), scope:value('scope'),
        body:value('body').trim() ? value('body') : null, pagination:value('pagination'), parameter:value('param').trim(),
        nextCursor:value('cursor').trim(),
        paramLocation: value('method') === 'POST' ? (value('param-location') || 'QUERY') : 'QUERY'};
}

function pullHeaders(text) {
    if (!text.trim()) return null;
    const headers = JSON.parse(text);
    if (!headers || Array.isArray(headers) || typeof headers !== 'object' || Object.values(headers).some(v => typeof v !== 'string'))
        throw new Error('Header 必须是键和值均为字符串的 JSON 对象');
    return headers;
}

function pullInstant(value) {
    if (!value || !Number.isFinite(new Date(value).getTime())) throw new Error('请选择有效日期和时间');
    return new Date(value).toISOString();
}

function pullLocalTime(value) {
    if (!value) return '';
    const date = new Date(value);
    return new Date(date.getTime() - date.getTimezoneOffset() * 60000).toISOString().slice(0,19);
}

function pullIncremental() {
    if (!pullField('incremental').checked) return null;
    return {timePath:pullField('time-path').value.trim(), fromParameter:pullField('from-param').value.trim(),
        toParameter:pullField('to-param').value.trim(), initialFrom:pullInstant(pullField('initial-from').value),
        lookbackMinutes:Number(pullField('lookback').value)};
}

function pullTarget() {
    const fields = [];
    const keys = [];
    for (const row of pullField('fields').querySelectorAll('tr[data-path]')) {
        if (!row.querySelector('.pull-use').checked) continue;
        const column = row.querySelector('.pull-column').value.trim();
        fields.push({path:row.dataset.path, column, kind:row.querySelector('.pull-type').value,
            nullable:row.querySelector('.pull-null').checked});
        if (row.querySelector('.pull-key').checked) keys.push(column);
    }
    const prior = state.apiPullPriorKeys || [];
    const orderedKeys = [...prior.filter(key=>keys.includes(key)), ...keys.filter(key=>!prior.includes(key))];
    return {sourceId:pullField('sink').value, namespace:pullField('schema').value, table:pullField('table').value.trim(), fields, keys:orderedKeys};
}

function pullPost(path, body) {
    return api(pullEndpoint + path, {method:'POST', body:JSON.stringify(body)});
}

function openApiPull() {
    updateApiPullVisibility();
    const sink = pullField('sink');
    const previous = sink.value;
    const options = state.dataSources.filter(ds => ['mysql','postgres','postgresql','starrocks','dameng','kingbase','sqlserver'].includes(ds.type));
    sink.replaceChildren(new Option('请选择目标数据源',''), ...options.map(ds=>new Option(ds.name,ds.id)));
    if (options.some(ds=>ds.id===previous)) sink.value=previous;
    if (sink.value !== previous) loadPullNamespaces();
    loadApiPullPool(true);
    loadApiPullTasks();
}

async function loadPullNamespaces() {
    const request = {};
    state.apiPullTargets = request;
    const select = pullField('schema');
    select.replaceChildren(new Option('请选择目标库或 Schema',''));
    pullField('table-list').replaceChildren();
    pullField('table').value = '';
    if (!pullField('sink').value) return;
    try {
        const data = await api('/api/datasources/' + encodeURIComponent(pullField('sink').value) + '/databases');
        if (state.apiPullTargets === request) select.append(...data.databases.map(name=>new Option(name,name)));
    } catch (error) { if (state.apiPullTargets === request) showToast(error.message); }
}

async function loadPullTables() {
    const request = {};
    state.apiPullTargets = request;
    pullField('table-list').replaceChildren();
    pullField('table').value = '';
    const namespace = pullField('schema').value;
    if (!namespace) return;
    try {
        const data = await api('/api/datasources/' + encodeURIComponent(pullField('sink').value) +
            '/preview-tables?database=' + encodeURIComponent(namespace));
        if (state.apiPullTargets === request) pullField('table-list').append(...data.map(name=>new Option(name,name)));
    } catch (error) { if (state.apiPullTargets === request) showToast(error.message); }
}

function renderApiPullFields(fields, sample = [], suggested = [], previous = null) {
    const options = kind => '<option value="">待确认</option>' + pullTypes.map(t =>
        '<option' + (t===kind ? ' selected' : '') + '>' + t + '</option>').join('');
    const existing = new Map((previous?.fields || []).map(field=>[field.path,field]));
    const keys = previous?.keys || [];
    pullField('fields').innerHTML = '<div class="table-wrap"><table><thead><tr><th>使用</th><th>响应字段</th><th>目标列</th>' +
        '<th>类型</th><th>可空</th><th>主键</th><th>样本</th></tr></thead><tbody>' + fields.map(f => {
        const column = existing.get(f.path) || f;
        return '<tr data-path="' + esc(f.path) + '"><td><input aria-label="使用字段" type="checkbox" class="pull-use"' +
            (!previous || existing.has(f.path) ? ' checked' : '') + '></td><td>' +
            esc(f.path) + '</td><td><input aria-label="目标列" class="pull-column" value="' + esc(column.column) +
            '"></td><td><select aria-label="字段类型" class="pull-type">' + options(column.kind) +
            '</select></td><td><input aria-label="允许空值" type="checkbox" class="pull-null"' + (column.nullable ? ' checked' : '') +
            '></td><td><input aria-label="设为主键" type="checkbox" class="pull-key"' + (keys.includes(column.column) ? ' checked' : '') +
            '>' + (suggested.includes(f.column) ? ' 候选' : '') + '</td><td>' +
            sample.map(row => esc(row[f.path] ?? 'NULL')).join('<br>') + '</td></tr>';
    }).join('') + '</tbody></table></div>';
    pullField('ddl-output').classList.add('hidden');
    pullField('mapping').classList.toggle('hidden', !fields.length);
}

async function previewApiPull() {
    const source = pullSource();
    const incremental = pullIncremental();
    const previous = pullField('fields').querySelector('tr[data-path]') ? pullTarget() : null;
    const request = {};
    state.apiPullPreview = request;
    pullField('status').textContent = '正在请求样本…';
    try {
        const id = state.apiPullEditing;
        const data = await pullPost('inspect' + (id ? '/' + encodeURIComponent(id) : ''), {source,incremental});
        if (state.apiPullPreview !== request) return;
        pullField('status').textContent = '本页识别 ' + data.count + ' 条记录，已显示前 5 条。请确认字段类型与主键。';
        if (!data.fields.length) return;
        const paths = new Set(data.fields.map(field=>field.path));
        state.apiPullKnownFields = [...new Set([...(state.apiPullKnownFields || []), ...paths])].slice(0,64);
        const fields = [...data.fields, ...(previous?.fields || []).filter(field=>!paths.has(field.path))];
        renderApiPullFields(fields,data.sample,data.suggestedKeys,previous);
    } catch (error) {
        if (state.apiPullPreview === request) pullField('status').textContent = error.message;
    }
}

async function applyApiPullConfig(input, id = null) {
    clearApiPullForm();
    state.apiPullEditing = id;
    const form = {};
    state.apiPullForm = form;
    state.apiPullKnownFields = input.knownFields;
    pullField('editor-title').textContent = id ? '编辑拉取任务' : '导入模板 · 新建任务';
    const source = input.source;
    const mapping = {'name':input.name,url:source.url,method:source.method,records:source.records,
        auth:source.auth,'token-url':source.tokenUrl,scope:source.scope,pagination:source.pagination,
        'param-location':source.paramLocation || 'QUERY',
        param:source.parameter,cursor:source.nextCursor,interval:input.intervalMinutes,cron:input.cron || ''};
    for (const [name,value] of Object.entries(mapping)) pullField(name).value = value ?? '';
    if (id) {
        pullField('url').placeholder = '留空保留已配置 URL';
        pullField('token-url').placeholder = '留空保留已配置令牌 URL';
    }
    if (input.incremental) {
        const mode = input.incremental;
        pullField('incremental').checked = true;
        pullField('time-path').value = mode.timePath;
        pullField('from-param').value = mode.fromParameter;
        pullField('to-param').value = mode.toParameter;
        pullField('initial-from').value = pullLocalTime(mode.initialFrom);
        pullField('lookback').value = mode.lookbackMinutes;
    }
    updateApiPullVisibility();
    const target = input.target;
    state.apiPullPriorKeys = target.keys || [];
    pullField('sink').value = target.sourceId || '';
    await loadPullNamespaces();
    if (state.apiPullForm !== form) return;
    pullField('schema').value = target.namespace || '';
    pullField('table').value = target.table || '';
    renderApiPullFields(target.fields,[],[],target);
    pullField('status').textContent = id ? '凭据与请求体留空时保留原配置。' : '请补齐接口地址、凭据、查询参数和目标库后保存。';
    pullField('editor-title').scrollIntoView({block:'start'});
}

async function importApiPullTemplate() {
    const file = pullField('import').files[0];
    pullField('import').value = '';
    if (!file) return;
    if (file.size > 256 * 1024) throw new Error('模板不能超过 256 KiB');
    const template = JSON.parse(await file.text());
    if (template.version !== 1 || !template.task?.source || !Array.isArray(template.task?.target?.fields))
        throw new Error('文件不是有效的 API 拉取模板');
    const input = template.task;
    await applyApiPullConfig({...input, intervalMinutes:0,
        target:{...input.target,sourceId:null,namespace:null}});
}

async function apiPullDdl(create) {
    const target = pullTarget();
    const result = await pullPost('ddl', target);
    pullField('ddl-output').textContent = result.sql;
    pullField('ddl-output').classList.remove('hidden');
    if (!create || !window.confirm('在所选目标库创建 ' + target.table + '？')) return;
    await pullPost('create-table',target);
    showToast('目标表已创建或已存在');
}

async function saveApiPull() {
    const cronVal = (pullField('cron')?.value || '').trim() || null;
    const input = {name:pullField('name').value, source:pullSource(), target:pullTarget(),
        intervalMinutes: cronVal ? 0 : Number(pullField('interval').value), cron: cronVal, incremental:pullIncremental(),
        knownFields:state.apiPullKnownFields};
    const id = state.apiPullEditing;
    if (id) {
        const update = resetProgress => api(pullEndpoint + 'tasks/' + encodeURIComponent(id),
            {method:'PUT',body:JSON.stringify({task:input,resetProgress})});
        try { await update(false); }
        catch (error) {
            if (!error.message.includes('确认重置当前拉取进度') || !window.confirm(error.message + '。继续？')) throw error;
            await update(true);
        }
    } else await pullPost('tasks',input);
    clearApiPullForm();
    pullField('status').textContent = '任务已保存';
    loadApiPullTasks();
}

function renderApiPullPool(data, populate) {
    pullField('pool-status').textContent = '运行中 ' + data.running + ' / ' + data.limits.maxConcurrent +
        ' · 排队 ' + data.queued + ' / ' + data.queueCapacity;
    if (populate) {
        pullField('pool-size').value = data.limits.poolSize;
        pullField('concurrency').value = data.limits.maxConcurrent;
        pullField('save-limits').disabled = false;
    }
}

async function loadApiPullPool(populate = false) {
    const request = {};
    state.apiPullPoolRequest = request;
    try {
        const data = await api(pullEndpoint + 'settings');
        if (state.apiPullPoolRequest === request) renderApiPullPool(data, populate);
    } catch (error) {
        if (state.apiPullPoolRequest === request) pullField('pool-status').textContent = error.message;
    }
}

async function saveApiPullPool() {
    const button = pullField('save-limits');
    if (button.disabled) return;
    const request = {};
    state.apiPullPoolRequest = request;
    button.disabled = true;
    try {
        const data = await api(pullEndpoint + 'settings', {method:'PUT', body:JSON.stringify({
            poolSize:Number(pullField('pool-size').value), maxConcurrent:Number(pullField('concurrency').value)
        })});
        if (state.apiPullPoolRequest === request) {
            renderApiPullPool(data, true);
            showToast('全局运行设置已保存');
            loadApiPullTasks();
        }
    } finally {
        if (state.apiPullPoolRequest === request) button.disabled = false;
    }
}

async function loadApiPullTasks() {
    clearTimeout(state.apiPullTimer);
    const request = {};
    state.apiPullList = request;
    try {
        const tasks = await api(pullEndpoint + 'tasks');
        if (state.apiPullList !== request) return;
        if (!pullField('save-limits').disabled) loadApiPullPool();
        state.apiPullTasks = tasks;
        const labels = {COMPLETED:'完成',FAILED:'失败',LIMIT:'待续领',UNCONFIRMED:'提交待核实',
            AUTH_FAILED:'认证失败',RATE_LIMITED:'等待限流恢复'};
        const button = (task, action, label, disabled = false) => '<button class="btn btn-outline btn-sm" ' +
            (disabled ? 'disabled ' : '') + 'data-action="api-pull-' + action + '" data-id="' + esc(task.id) + '">' + label + '</button>';
        pullField('tasks').innerHTML = tasks.map(t => {
            const busy = t.running || t.queuePosition > 0;
            const futureRetry = t.retryAt > Date.now();
            const blocked = futureRetry || (t.paused && t.pauseReason !== '已手动暂停');
            const controls = [
                button(t,'run','立即执行',busy || blocked),button(t,'schedule','保存间隔',busy),
                button(t,t.paused ? 'resume' : 'pause',t.paused ? '恢复任务' : '暂停定时',busy),
                button(t,'edit','编辑',busy),button(t,'rotate','更换凭据',busy),button(t,'template','导出模板'),
                button(t,'delete','删除',busy)
            ];
            if (t.queuePosition) controls.unshift(button(t,'cancel','取消排队'));
            if (t.incremental) controls.splice(1,0,button(t,'backfill',t.backfill ? '续跑补拉' : '按范围补拉',busy || blocked));
            if (t.backfill) controls.splice(2,0,button(t,'discard-backfill','清除补拉进度',busy || blocked));
            return '<section class="config-panel"><h4>' + esc(t.name) + '</h4><p>' +
                esc(t.endpoint + ' · ' + t.target.namespace + '.' + t.target.table) + ' · ' +
                (t.running ? '执行中' : t.queuePosition ? '排队第 ' + t.queuePosition + ' 位 · ' + esc(t.waitingReason) :
                    t.paused ? esc(t.pauseReason) : t.nextAt ? '下次执行 ' + esc(diagnosticTime(t.nextAt)) : '手动执行') +
                (futureRetry ? ' · 限流恢复 ' + esc(diagnosticTime(t.retryAt)) : '') +
                (t.watermark ? ' · 增量水位 ' + esc(diagnosticTime(Date.parse(t.watermark))) : '') +
                (t.hasCursor ? ' · 已保存游标' : '') + (t.nextPage > 1 ? ' · 下次从第 ' + t.nextPage + ' 页开始' : '') +
                '</p><div class="form-row"><label>间隔（分钟）<input data-pull-interval type="number" min="0" max="1440" value="' +
                esc(t.intervalMinutes) + '"></label>' + controls.join('') + '</div>' +
                '<details><summary>最近运行</summary>' + t.history.map(run => '<p>' + esc(diagnosticTime(run.time)) + ' · ' +
                esc(run.mode === 'BACKFILL' ? '历史补拉 · ' : run.mode === 'INCREMENTAL' ? '增量 · ' : '') +
                esc(labels[run.status] || run.status) + ' · ' + esc(run.pages + ' 页，确认处理 ' + run.written + ' 行') +
                (run.range ? ' · ' + esc(run.range.from + ' 至 ' + run.range.to) : '') +
                (run.message ? ' · ' + esc(run.message) : '') +
                (run.schemaChanges?.length ? '<br>' + run.schemaChanges.map(esc).join('<br>') : '') + '</p>').join('') +
                '</details></section>';
        }).join('') || '<p>暂无拉取任务。</p>';
        if (!document.getElementById('tab-api-pull').classList.contains('hidden') &&
                tasks.some(task => task.running || task.queuePosition || task.nextAt || task.backfill || task.retryAt > Date.now()))
            state.apiPullTimer = setTimeout(loadApiPullTasks, tasks.some(task => task.running || task.queuePosition) ? 2500 : 15000);
    } catch (error) { if (state.apiPullList === request) pullField('tasks').textContent = error.message; }
}

function showApiPullAction(action, task) {
    state.apiPullActions = {action,task};
    const rotate = action === 'rotate';
    pullField('action-title').textContent = (rotate ? '更换凭据 · ' : '按范围补拉 · ') + task.name;
    pullField('action-credentials').classList.toggle('hidden',!rotate);
    pullField('action-range').classList.toggle('hidden',rotate);
    for (const name of ['rotate-user','rotate-secret','rotate-headers','backfill-from','backfill-to']) pullField(name).value = '';
    pullField('action-status').textContent = '';
    pullField('action-submit').disabled = false;
    pullField('action-modal').classList.remove('hidden');
}

async function submitApiPullAction() {
    const context = state.apiPullActions;
    if (!context || pullField('action-submit').disabled) return;
    const key = encodeURIComponent(context.task.id);
    const button = pullField('action-submit');
    button.disabled = true;
    try {
        if (context.action === 'rotate') await api(pullEndpoint + 'credentials/' + key,{method:'PUT',body:JSON.stringify({
            username:pullField('rotate-user').value,secret:pullField('rotate-secret').value,
            headers:pullHeaders(pullField('rotate-headers').value)})});
        else await pullPost('backfill/' + key,{from:pullInstant(pullField('backfill-from').value),
            to:pullInstant(pullField('backfill-to').value)});
        if (state.apiPullActions === context) closeModal('api-pull-action-modal');
        loadApiPullTasks();
    } catch (error) {
        if (state.apiPullActions === context) pullField('action-status').textContent = error.message;
    } finally {
        if (state.apiPullActions === context) button.disabled = false;
    }
}

async function apiPullAction(action,id,button) {
    const key = encodeURIComponent(id);
    const task = state.apiPullTasks?.find(item=>item.id===id);
    if (action === 'edit') {
        await applyApiPullConfig(await api(pullEndpoint + 'edit/' + key),id);
        return;
    }
    if (action === 'template') {
        const data = await api(pullEndpoint + 'template/' + key);
        const link = document.createElement('a');
        link.href = URL.createObjectURL(new Blob([JSON.stringify(data,null,2)],{type:'application/json'}));
        link.download = 'api-pull-' + id + '.json';
        link.click();
        setTimeout(()=>URL.revokeObjectURL(link.href),1000);
        return;
    }
    if (action === 'rotate' || action === 'backfill' && !task?.backfill) {
        if (task) showApiPullAction(action,task);
        return;
    }
    if (action === 'backfill') await pullPost('backfill/' + key,task.backfill);
    if (['run','pause','resume'].includes(action)) await pullPost(action + '/' + key,{});
    if (action === 'cancel') await api(pullEndpoint + 'queue/' + key,{method:'DELETE'});
    if (action === 'discard-backfill') {
        if (!window.confirm('清除该范围的补拉进度？已提交的数据会保留。')) return;
        await api(pullEndpoint + 'backfill/' + key,{method:'DELETE'});
    }
    if (action === 'schedule') await api(pullEndpoint + 'schedule/' + key,{method:'PUT',
        body:JSON.stringify({minutes:Number(button.parentElement.querySelector('[data-pull-interval]').value)})});
    if (action === 'delete') {
        if (!window.confirm('删除任务及其运行历史？目标表会保留。')) return;
        await api(pullEndpoint + 'tasks/' + key,{method:'DELETE'});
    }
    loadApiPullTasks();
}

const csvField = name => document.getElementById('csv-import-' + name);
const csvTargetTypes = new Set(['mysql', 'mariadb', 'postgres', 'postgresql', 'kingbase', 'dameng', 'sqlserver', 'tidb', 'starrocks']);

function openCsvImport() {
    const sink = csvField('sink');
    const sources = state.dataSources.filter(source => csvTargetTypes.has(source.type));
    const previous = sink.value;
    sink.replaceChildren(new Option('请选择目标数据源', ''), ...sources.map(source => new Option(source.name, source.id)));
    if (sources.some(source => source.id === previous)) sink.value = previous;
    if (sink.value !== previous || !csvField('database').options.length) loadCsvTargets('database');
    loadCsvHistory();
}

function updateCsvPreviewButton() {
    const sheetVisible = !csvField('sheet-field').classList.contains('hidden');
    csvField('preview').disabled = !csvField('table').value || !csvField('file').files.length || !!state.csvUploading
        || sheetVisible && !csvField('sheet').value;
    csvField('preview').textContent = /\.xlsx?$/i.test(csvField('file').files[0]?.name || '') && !sheetVisible
        ? '读取工作表' : '预览文件';
}

function resetImportSheets() {
    csvField('sheet').replaceChildren();
    csvField('sheet-field').classList.add('hidden');
}

function discardCsvPreview(removeDraft = true) {
    const previous = state.csvPreview;
    state.csvPreview = null;
    state.csvPreviewRequest = null;
    csvField('mode').value = 'INSERT';
    csvField('mapping-panel').classList.add('hidden');
    csvField('mapping').replaceChildren();
    csvField('status').textContent = '';
    if (previous && removeDraft) api('/api/csv-import/' + encodeURIComponent(previous.token), {method:'DELETE'}).catch(() => {});
}

async function loadCsvTargets(level) {
    discardCsvPreview();
    const sink = csvField('sink').value;
    const database = csvField('database');
    const table = csvField('table');
    const chosenDb = level === 'database' ? '' : database.value;
    const select = level === 'database' ? database : table;
    const request = {};
    state.csvTargetsRequest = request;
    table.replaceChildren(new Option('请选择目标表', ''));
    select.replaceChildren(new Option('请选择' + (level === 'database' ? '目标库或 Schema' : '目标表'), ''));
    updateCsvPreviewButton();
    if (!sink || level === 'table' && !chosenDb) return;
    try {
        const base = '/api/datasources/' + encodeURIComponent(sink);
        const values = level === 'database'
            ? (await api(base + '/databases')).databases
            : await api(base + '/preview-tables?database=' + encodeURIComponent(chosenDb));
        if (state.csvTargetsRequest !== request) return;
        select.append(...values.map(value => new Option(value, value)));
    } catch (error) {
        if (state.csvTargetsRequest === request) csvField('status').textContent = error.message;
    }
}

async function previewCsv() {
    const file = csvField('file').files[0];
    if (!file || !csvField('table').value || state.csvUploading) return;
    const format = file.name.split('.').pop().toLowerCase();
    if (!['csv', 'xls', 'xlsx'].includes(format)) throw new Error('请选择 CSV、XLS 或 XLSX 文件');
    const excel = format !== 'csv';
    const limit = excel ? 8 : 32;
    if (file.size > limit * 1024 * 1024) throw new Error('文件不能超过 ' + limit + ' MiB');
    discardCsvPreview();
    const request = {};
    state.csvPreviewRequest = request;
    state.csvUploading = true;
    updateCsvPreviewButton();
    csvField('status').textContent = '正在上传并读取预览…';
    try {
        const query = new URLSearchParams({sink: csvField('sink').value, database: csvField('database').value,
            table: csvField('table').value, format});
        if (excel && csvField('sheet').value) query.set('sheet', csvField('sheet').value);
        const preview = await api('/api/csv-import/preview?' + query,
            {method:'POST', headers:{'Content-Type':excel ? 'application/octet-stream' : 'text/csv'}, body:file});
        if (state.csvPreviewRequest !== request) {
            if (preview.token) await api('/api/csv-import/' + encodeURIComponent(preview.token), {method:'DELETE'}).catch(() => {});
            return;
        }
        if (!preview.token) {
            const sheets = preview.sheets || [];
            csvField('sheet').replaceChildren(new Option('请选择工作表', ''), ...sheets.map(name => new Option(name, name)));
            if (sheets.length === 1) csvField('sheet').value = sheets[0];
            csvField('sheet-field').classList.remove('hidden');
            csvField('status').textContent = '选择工作表后点击「预览文件」。';
            return;
        }
        const columns = preview.columns.filter(column => !column.autoIncrement);
        const rows = preview.headers.map((header, index) => {
            const match = columns.find(column => column.name === header) ||
                columns.find(column => column.name.toLowerCase() === header.toLowerCase());
            return '<tr><td>' + esc(header) + '</td><td><select aria-label="' + esc(header + ' 的目标字段') +
                '"><option value="">跳过</option>' + columns.map(column => '<option value="' + esc(column.name) + '"' +
                    (match?.name === column.name ? ' selected' : '') + '>' + esc(column.name + ' · ' + column.type) +
                    '</option>').join('') + '</select></td><td>' +
                preview.sample.map(row => esc(row[index] === '' ? '（空字符串）' : row[index])).join('<br>') + '</td></tr>';
        });
        csvField('mapping').innerHTML = '<div class="table-wrap"><table><thead><tr><th>文件列</th><th>目标字段</th>' +
            '<th>样例</th></tr></thead><tbody>' + rows.join('') + '</tbody></table></div>';
        state.csvPreview = preview;
        csvField('mapping-panel').classList.remove('hidden');
        csvField('status').textContent = '提交后先完整校验文件，再分批写入。请先停止使用该数据源的同步任务。';
    } catch (error) {
        if (state.csvPreviewRequest === request) csvField('status').textContent = error.message;
    } finally {
        state.csvUploading = false;
        updateCsvPreviewButton();
    }
}

async function startCsv() {
    const preview = state.csvPreview;
    if (!preview || csvField('start').disabled) return;
    const mapping = Array.from(csvField('mapping').querySelectorAll('select'), select => select.value);
    if (!mapping.some(Boolean)) throw new Error('至少映射一个目标字段');
    const target = state.dataSources.find(source => source.id === csvField('sink').value);
    const mode = csvField('mode').value;
    const semantics = mode === 'UPSERT' ? '按目标表物理主键新增或更新已映射列，请确认全部主键字段已映射。'
        : target?.type === 'starrocks' ? 'StarRocks 主键表按原有表模型写入，同键记录可能被替换。'
        : '将向目标表执行 INSERT，主键冲突会中止当前批次。';
    if (!window.confirm(semantics + ' 已提交批次会保留。确定导入？')) return;
    csvField('start').disabled = true;
    try {
        const batch = await api('/api/csv-import/start', {method:'POST', body:JSON.stringify({token:preview.token, mapping, mode})});
        if (state.csvPreview === preview) {
            state.csvPreview = null;
            discardCsvPreview();
            csvField('file').value = '';
            resetImportSheets();
            updateCsvPreviewButton();
            csvField('status').textContent = '导入任务已提交 · ' + batch.id;
        }
        loadCsvHistory();
    } catch (error) {
        if (state.csvPreview === preview) csvField('status').textContent = error.message;
    } finally {
        csvField('start').disabled = false;
    }
}

async function loadCsvHistory() {
    clearTimeout(state.csvHistoryTimer);
    const request = {};
    state.csvHistoryRequest = request;
    try {
        const batches = await api('/api/csv-import/history');
        if (state.csvHistoryRequest !== request) return;
        const labels = {QUEUED:'排队', VALIDATING:'校验中', IMPORTING:'导入中', COMPLETED:'完成', FAILED:'失败',
            UNCONFIRMED:'待核实', INTERRUPTED:'已中断'};
        const rows = batches.map(batch => {
            const range = batch.fromRecord ? '记录 ' + batch.fromRecord + '–' + batch.toRecord + '。' : '';
            let link = ['FAILED','UNCONFIRMED','INTERRUPTED'].includes(batch.status)
                ? ' <button class="btn btn-outline btn-sm" data-action="csv-report" data-id="' + esc(batch.id) + '">下载报告</button>' : '';
            if (batch.retryAvailable && batch.actor === state.user?.username) {
                link += ' <button class="btn btn-outline btn-sm" data-action="csv-retry" data-id="' +
                    esc(batch.id) + '">下载未导入记录</button>';
            }
            return '<tr><td>' + esc(diagnosticTime(batch.createdAt)) + '<br><small>' + esc(batch.id) + '</small></td><td>' +
                esc(batch.target.database + '.' + batch.target.table) + '</td><td>' + esc(batch.actor) + '</td><td>' +
                esc(labels[batch.status] || batch.status) + ' · ' + (batch.writeMode === 'UPSERT' ? '按主键更新' : '插入') + '</td><td>' + esc(batch.committedRows + ' / ' + (batch.totalRows || '—')) +
                '</td><td>' + esc(range + (batch.message || '')) + link + '</td></tr>';
        });
        state.csvHistory = batches;
        csvField('history').innerHTML = rows.length
            ? '<div class="table-wrap"><table><thead><tr><th>批次</th><th>目标表</th><th>操作人</th><th>状态</th>' +
                '<th>已确认 / 总行数</th><th>说明</th></tr></thead><tbody>' + rows.join('') + '</tbody></table></div>'
            : '<p>暂无导入批次。</p>';
        if (!document.getElementById('tab-csv-import').classList.contains('hidden')
                && batches.some(batch => ['QUEUED','VALIDATING','IMPORTING'].includes(batch.status))) {
            state.csvHistoryTimer = setTimeout(loadCsvHistory, 2000);
        }
    } catch (error) {
        if (state.csvHistoryRequest === request) csvField('history').textContent = error.message;
    }
}

async function downloadCsvRetry(id) {
    const response = await fetch('/api/csv-import/' + encodeURIComponent(id) + '/retry', {
        headers: {Authorization: 'Bearer ' + state.token}
    });
    if (response.status === 401) logoutLocal();
    if (!response.ok) {
        const detail = await response.json().catch(() => ({}));
        throw new Error(detail.error || '下载失败');
    }
    const link = document.createElement('a');
    link.href = URL.createObjectURL(await response.blob());
    link.download = 'retry-' + id + '.csv';
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}

function populateVerifySinks() {
    if (state.user?.role !== 'ADMIN') return;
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
    state.mappingColumnRequest = null;
    const table = document.getElementById('mapping-table').value;
    document.getElementById('mapping-target').value = state.customMappings.get(table) || '';
    state.mappingList = Object.keys(state.tableColumns.get(table) || {});
    renderMappingColumns(table);
}

function renderMappingColumns(table) {
    const container = document.getElementById('mapping-columns');
    container.replaceChildren();
    const mapped = state.tableColumns.get(table);
    const keys = state.batchTableKeys[table] || state.discoveredTables.find(item => item.fullName === table)?.primaryKeys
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
        target.value = mapped && Object.hasOwn(mapped, source) ? mapped[source] : source;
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
    const request = state.mappingColumnRequest = {};
    const columns = await api('/api/datasources/' + encodeURIComponent(sourceId)
        + '/columns?table=' + encodeURIComponent(table));
    if (state.mappingColumnRequest !== request || select.value !== table || document.getElementById('task-source-id').value !== sourceId) return;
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
    document.getElementById('quality-save').disabled = true;
    document.getElementById('quality-table').replaceChildren(new Option('请选择源表', ''),
        ...(task.tables || []).map(table => new Option(table, table)));
    document.getElementById('quality-next').textContent = '';
    document.getElementById('quality-history').replaceChildren();
    document.getElementById('quality-plans').replaceChildren();
    loadQuality(true).catch(e=>showToast(e.message));
    document.getElementById('open-table-resync').classList.toggle('hidden', state.user?.role !== 'ADMIN');
    document.getElementById('open-table-resync').textContent = '单表重同步';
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

const activeResyncStates = new Set(['SCANNING', 'APPLYING', 'VERIFYING', 'CANCELLING']);
const resyncLabels = {
    SCANNING: '正在扫描两端数据', APPLYING: '正在分批写入并校验', VERIFYING: '正在重新对账',
    CANCELLING: '正在取消，等待当前批次结束', CANCELLED: '已取消，已确认写入的批次保留',
    INTERRUPTED: '作业已中断，确认停写后可续跑已暂存的差异',
    COMPLETED: '重同步完成，源目标一致', TARGET_ONLY_RETAINED: '缺失和内容差异已修复，目标多余记录已保留',
    DIFFERENCES_REMAIN: '重同步结束，复核发现仍有差异', FAILED: '重同步未完成'
};

function syncResyncButtons(view) {
    const job = view?.job;
    const active = !!job && activeResyncStates.has(job.state);
    document.getElementById('start-table-resync').disabled = !view || view.loading || active
        || !document.getElementById('resync-confirm').checked;
    const resume = document.getElementById('resume-table-resync');
    resume.classList.toggle('hidden', !job?.resumable);
    resume.disabled = !job?.resumable || view.loading || !document.getElementById('resync-confirm').checked;
    document.getElementById('resync-history').disabled = !view || view.loading || active;
    document.getElementById('resync-write-mode').disabled = !view || view.loading || active;
    const cancel = document.getElementById('cancel-table-resync');
    cancel.classList.toggle('hidden', !active);
    cancel.disabled = job?.state === 'CANCELLING' || view?.cancelling;
    document.getElementById('resync-confirm').disabled = active || !!view?.loading;
}

function renderTableResync(view) {
    const job = view.job;
    syncResyncButtons(view);
    if (!job) return;
    const result = job.result;
    document.getElementById('resync-scope').textContent = formatResyncScope(view.scope);
    if (job.id) document.getElementById('resync-history').value = job.id;
    document.getElementById('resync-status').textContent = [
        `${resyncLabels[job.state] || job.state} · ${job.table} → ${job.targetTable}`,
        `扫描源 ${job.sourceScanned} 行 · 目标 ${job.targetScanned} 行 · 耗时 ${Math.floor(job.elapsedMs / 1000)} 秒`,
        `新增 ${job.inserted} 行 · 更新 ${job.updated} 行 · 已验证写入 ${job.verified} 行`,
        `已验证批次 ${job.batches || 0} · 最近批次 ${job.lastBatchMs || 0} ms · 扫描 ${job.scanMs || 0} ms · 写入及批次验证 ${job.applyMs || 0} ms · 最终复核 ${job.verifyMs || 0} ms`,
        `作业${formatResyncScope(job)} · ${job.writeMode === 'STREAM_LOAD' ? 'Stream Load' : 'JDBC'}`,
        result ? `复查源 ${result.sourceRows} 行 · 目标 ${result.targetRows} 行 · 缺失 ${result.missingTarget} · 内容差异 ${result.contentDifferences} · 仅目标 ${result.targetOnly}` : '',
        result?.sourceRowsTruncated ? `按现有规则比较了 ${result.sourceRowsTruncated} 行超限文本` : '',
        job.error || ''
    ].filter(Boolean).join('\n');
}

async function pollTableResync(view) {
    while (state.tableResync === view && activeResyncStates.has(view.job?.state)) {
        await new Promise(resolve => setTimeout(resolve, 1000));
        if (state.tableResync !== view) return;
        try {
            const result = await api(view.base + '/' + encodeURIComponent(view.job.id));
            if (state.tableResync !== view) return;
            view.job = result;
            if (!activeResyncStates.has(result.state))
                setResyncHistory(view, view.history.map(job => job.id === result.id ? result : job));
            renderTableResync(view);
        } catch (error) {
            if (state.tableResync !== view) return;
            document.getElementById('resync-status').textContent = '暂时无法读取进度。已提交的作业可能仍在运行，重新打开查看。';
            return;
        }
    }
}

function formatResyncScope(scope) {
    const spans = [];
    if (scope.timeColumn) spans.push(`${scope.timeColumn} [${scope.from}, ${scope.to})`);
    if (scope.keyFrom || scope.keyTo) spans.push(`主键 [${scope.keyFrom || '无下界'}, ${scope.keyTo || '无上界'})`);
    return spans.join(' · ') || '范围为整张表';
}

function setResyncHistory(view, jobs) {
    view.history = jobs;
    const select = document.getElementById('resync-history');
    select.replaceChildren(new Option('选择历史记录', ''), ...jobs.map(job =>
        new Option(`${diagnosticTime(job.startedAt)} · ${job.table} · ${formatResyncScope(job)} · ${resyncLabels[job.state] || job.state}`, job.id)));
    select.value = view.job?.id || '';
}

document.getElementById('resync-history').addEventListener('change', event => {
    const view = state.tableResync;
    if (!view || view.loading || activeResyncStates.has(view.job?.state)) return;
    view.job = view.history.find(job => job.id === event.target.value);
    document.getElementById('resync-status').textContent = '';
    document.getElementById('resync-confirm').checked = false;
    renderTableResync(view);
});

async function openTableResync() {
    const table = document.getElementById('parity-table').value;
    if (!table || !state.parityTask) throw new Error('请先选择源表');
    const scope = parityPayload();
    if ((scope.timeColumn || scope.from || scope.to) && !(scope.timeColumn && scope.from && scope.to))
        throw new Error('按业务时间补数须填写时间字段、起点和终点');
    if (scope.timeColumn && JSON.stringify(state.parityReport?.scope)!==JSON.stringify(scope))
        throw new Error('请先对当前时间范围运行一次对账，再确认补数');
    const target = document.getElementById('parity-target-table').value;
    const view = {table, scope, base: '/api/tasks/' + encodeURIComponent(state.parityTask) + '/table-resync', loading: true};
    state.tableResync = view;
    const task = state.tasks.find(item => item.id === state.parityTask);
    const sink = state.dataSources.find(source => source.id === task?.sinkId);
    document.getElementById('resync-write-mode-row').classList.toggle('hidden', (sink?.type || task?.sinkType) !== 'starrocks');
    document.getElementById('resync-write-mode').value = 'JDBC';
    document.getElementById('resync-source').textContent = table;
    document.getElementById('resync-target').textContent = target;
    const status = document.getElementById('resync-status');
    status.textContent = '正在检查当前作业…';
    document.getElementById('resync-scope').textContent = formatResyncScope(scope);
    document.getElementById('resync-confirm').checked = false;
    document.getElementById('table-resync-modal').classList.remove('hidden');
    syncResyncButtons(view);
    try {
        const jobs = await api(view.base + '/history');
        if (state.tableResync !== view) return;
        view.job = jobs.find(job => activeResyncStates.has(job.state)) || jobs.find(job => job.table === table);
        setResyncHistory(view, jobs);
        view.loading = false;
        status.textContent = '';
        renderTableResync(view);
        await pollTableResync(view);
    } catch (error) {
        if (state.tableResync === view) status.textContent = error.message;
    }
}

async function startTableResync(resume = false) {
    const view = state.tableResync;
    if (!view || view.loading || activeResyncStates.has(view.job?.state)
        || !document.getElementById('resync-confirm').checked) return;
    view.loading = true;
    syncResyncButtons(view);
    try {
        const previous = resume ? view.job : null;
        if (resume && !previous?.resumable) throw new Error('无法续跑当前记录');
        const scope = previous || view.scope;
        view.job = await api(view.base, {method: 'POST', body: JSON.stringify({
            table: previous?.table || view.table, confirmQuiesced: true,
            keyFrom: scope.keyFrom || null, keyTo: scope.keyTo || null,
            timeColumn: scope.timeColumn || null, from: scope.from || null, to: scope.to || null, resumeId: previous?.id || null,
            writeMode: previous?.writeMode || document.getElementById('resync-write-mode').value
        })});
        if (state.tableResync !== view) return;
        setResyncHistory(view, [view.job, ...view.history.filter(job => job.id !== view.job.id)]);
        invalidateParity();
        view.loading = false;
        document.getElementById('resync-confirm').checked = false;
        renderTableResync(view);
        await pollTableResync(view);
    } catch (error) {
        if (state.tableResync === view) {
            view.loading = false;
            syncResyncButtons(view);
            document.getElementById('resync-status').textContent = error.message;
        }
    }
}

async function cancelTableResync() {
    const view = state.tableResync;
    if (!view || view.cancelling || !activeResyncStates.has(view.job?.state)) return;
    view.cancelling = true;
    syncResyncButtons(view);
    try {
        view.job = await api(view.base + '/' + encodeURIComponent(view.job.id), {method: 'DELETE'});
        if (state.tableResync === view) renderTableResync(view);
    } finally {
        view.cancelling = false;
        if (state.tableResync === view) syncResyncButtons(view);
    }
}

document.getElementById('resync-confirm').addEventListener('change', () => syncResyncButtons(state.tableResync));

function invalidateParity() {
    if (state.parityRequest?.jobUrl && state.token) {
        api(state.parityRequest.jobUrl, {method: 'DELETE'}).catch(() => {});
    }
    document.getElementById('cancel-parity-job').classList.add('hidden');
    state.parityRequest = null;
    state.parityRun = null;
    state.parityReport = null;
    state.parityRecheck = null;
    const repairDetails = document.getElementById('parity-repair-result');
    repairDetails.open = false;
    repairDetails.classList.add('hidden');
    document.getElementById('parity-repair-rows').replaceChildren();
    document.getElementById('parity-recheck').classList.add('hidden');
    document.getElementById('check-parity').disabled = false;
    const heal = document.getElementById('heal-parity');
    heal.disabled = true;
    heal.textContent = '直接补数';
    document.getElementById('export-parity').disabled = true;
    const details = document.getElementById('parity-details');
    details.open = false;
    details.classList.add('hidden');
    document.getElementById('parity-detail-content').textContent = '';
    document.getElementById('parity-result').textContent = '';
    document.getElementById('parity-difference-picker').classList.add('hidden');
    document.getElementById('parity-difference-list').replaceChildren();
    document.getElementById('parity-difference-filter').value = '';
    document.getElementById('parity-key-search').value = '';
}

for (const field of ['parity-table', 'parity-time-column', 'parity-from', 'parity-to', 'parity-key-from', 'parity-key-to']) {
    document.getElementById(field).addEventListener('input', () => {
        invalidateParity();
        updateParityTargetTable();
        document.getElementById('open-table-resync').textContent =
            document.getElementById('parity-time-column').value.trim() ? '按业务时间补数' : '单表重同步';
    });
}

const parityDifferenceLabels = {TARGET_ONLY: '仅目标存在', MISSING_TARGET: '目标缺失', DIFFERENT: '内容差异'};

function parityFieldValue(field) {
    if (field.nullValue) return '<code>NULL</code>';
    const preview = field.preview === null ? '' :
        `<code>${esc(field.preview)}${field.previewTruncated ? '…' : ''}</code>`;
    const metadata = field.previewTruncated || field.unit === '字节'
        ? `<small>${esc(field.length)} ${esc(field.unit)} · SHA-256 ${esc(field.checksum)}</small>` : '';
    return preview + metadata;
}

function parityFieldDetails(run, key, index) {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'btn btn-ghost btn-sm parity-field-toggle';
    button.textContent = '字段差异';
    const content = document.createElement('div');
    content.id = `parity-field-${index}`;
    content.className = 'parity-field-content hidden';
    content.setAttribute('aria-live', 'polite');
    button.setAttribute('aria-expanded', 'false');
    button.setAttribute('aria-controls', content.id);
    let pending = false;
    let loaded = false;
    button.addEventListener('click', async () => {
        const opening = content.classList.toggle('hidden') === false;
        button.setAttribute('aria-expanded', String(opening));
        button.textContent = opening ? '收起详情' : '字段差异';
        if (!opening || pending || loaded || state.parityRun !== run) return;
        pending = true;
        content.textContent = '正在读取该主键的差异字段…';
        try {
            const data = await api('/api/tasks/' + encodeURIComponent(run.task) + '/parity-detail', {
                method: 'POST', body: JSON.stringify({previewId: run.previewId, key})
            });
            if (state.parityRun !== run) return;
            const rows = data.fields.map(({sourceColumn, targetColumn, source, target}) => `<tr>
                <th scope="row">${esc(sourceColumn)}${sourceColumn !== targetColumn ? ' → ' + esc(targetColumn) : ''}</th>
                <td><small>${esc(source.type)}</small>${parityFieldValue(source)}</td>
                <td><small>${esc(target.type)}</small>${parityFieldValue(target)}</td></tr>`).join('');
            content.innerHTML = `<p>差异字段 ${esc(data.differingColumns)} 个${data.differingColumns > data.fields.length ?
                `，显示前 ${esc(data.fields.length)} 个` : ''}。</p>
                ${data.sourceTextTruncated ? '<p>源端超限文本按当前任务的截断规则比较，长度和哈希对应参与对账的内容。</p>' : ''}
                <div class="table-wrap"><table class="data-table parity-field-table">
                <thead><tr><th>字段</th><th>源端</th><th>目标端</th></tr></thead><tbody>${rows}</tbody></table></div>`;
            loaded = true;
        } catch (error) {
            if (state.parityRun === run) content.textContent = error.message + '。可收起后重新打开。';
        } finally {
            pending = false;
        }
    });
    return { button, content };
}

const parityRepairLabels = {
    COMPLETED: '补数完成', PARTIAL: '部分补数完成', FAILED: '补数未完成', UNKNOWN: '部分写入结果待复查',
    INSERTED: '已新增并验证', UPDATED: '已更新并验证', UNCHANGED: '已一致并验证',
    ROLLED_BACK: '已回滚', NOT_ATTEMPTED: '未执行'
};


function repairRowsTable(rows) {
    const table = document.createElement('div');
    table.className = 'table-wrap';
    table.innerHTML = `<table class="data-table parity-field-table"><thead><tr>
        <th>主键</th><th>结果</th><th>说明</th></tr></thead><tbody>${rows.map(row => `<tr>
        <th scope="row">${esc(row.key)}</th><td>${esc(parityRepairLabels[row.state] || row.state)}</td>
        <td>${esc(row.message || '')}</td></tr>`).join('')}</tbody></table>`;
    return table;
}

function createParityDifferenceRow(run, row, index) {
    const item = document.createElement('li');
    item.className = 'parity-difference-row';
    const header = document.createElement('div');
    header.className = 'parity-difference-header';
    const label = document.createElement('label');
    label.className = 'parity-difference-key';
    const checkbox = document.createElement('input');
    checkbox.type = 'checkbox';
    checkbox.disabled = !run.repairable.has(row.key);
    const key = document.createElement('code');
    key.textContent = row.key;
    key.title = row.key;
    label.append(checkbox, key);
    const badge = document.createElement('span');
    badge.className = 'parity-difference-label';
    badge.dataset.state = row.state;
    badge.textContent = parityDifferenceLabels[row.state] || row.state;
    header.append(label, badge);
    item.append(header);
    if (row.state === 'DIFFERENT' && run.repairable.has(row.key)) {
        const {button, content} = parityFieldDetails(run, row.key, index);
        header.append(button);
        item.append(content);
    }
    checkbox.addEventListener('change', () => {
        if (checkbox.checked) run.selected.add(row.key);
        else run.selected.delete(row.key);
        updateParitySelection(run);
    });
    return { key: row.key, state: row.state, item, checkbox };
}

function updateParitySelection(run) {
    for (const {key, item, checkbox} of run.listRows) {
        checkbox.checked = run.selected.has(key);
        item.classList.toggle('is-selected', checkbox.checked);
    }
    const visible = run.listRows.filter(row => !row.item.classList.contains('hidden'));
    const selected = run.selected.size;
    document.getElementById('parity-selection-count').textContent =
        `显示 ${visible.length} / ${run.listRows.length} 条 · 已选 ${selected} 条`;
    const heal = document.getElementById('heal-parity');
    heal.disabled = selected === 0;
    heal.textContent = selected ? `直接补数（${selected}）` : '直接补数';
    document.querySelector('[data-action="select-repair-visible"]').disabled =
        !visible.some(row => !row.checkbox.disabled && !row.checkbox.checked);
    document.querySelector('[data-action="clear-parity-selection"]').disabled = selected === 0;
    document.getElementById('parity-picker-empty').classList.toggle('hidden', visible.length !== 0);
}

function renderParityDifferences() {
    const run = state.parityRun;
    if (!run) return;
    const filter = document.getElementById('parity-difference-filter').value;
    const search = document.getElementById('parity-key-search').value.trim().toLowerCase();
    if (!run.listRows) {
        const list = document.getElementById('parity-difference-list');
        run.listRows = run.rows.map((row, index) => createParityDifferenceRow(run, row, index));
        list.replaceChildren(...run.listRows.map(row => row.item));
        list.parentElement.scrollTop = 0;
    }
    for (const row of run.listRows) {
        row.item.classList.toggle('hidden', (filter !== '' && row.state !== filter)
            || !row.key.toLowerCase().includes(search));
    }
    updateParitySelection(run);
}

document.getElementById('parity-difference-filter').addEventListener('change', renderParityDifferences);
document.getElementById('parity-key-search').addEventListener('input', renderParityDifferences);

function selectRepairVisible() {
    const run = state.parityRun;
    if (!run) return;
    for (const row of run.listRows) {
        if (!row.item.classList.contains('hidden') && !row.checkbox.disabled) run.selected.add(row.key);
    }
    updateParitySelection(run);
}

function clearParitySelection() {
    if (!state.parityRun) return;
    state.parityRun.selected.clear();
    updateParitySelection(state.parityRun);
}

async function waitForParityJob(task, payload, request, status) {
    const base = '/api/tasks/' + encodeURIComponent(task) + '/parity-jobs';
    let job = await api(base, {method: 'POST', body: JSON.stringify(payload)});
    const url = base + '/' + encodeURIComponent(job.id);
    if (state.parityRequest !== request) {
        if (state.token) await api(url, {method: 'DELETE'}).catch(() => {});
        return null;
    }
    request.jobUrl = url;
    const cancel = document.getElementById('cancel-parity-job');
    cancel.disabled = false;
    cancel.classList.remove('hidden');
    try {
        while (state.parityRequest === request) {
            if (job.state === 'COMPLETED') {
                return {...job.preview.result, previewId: job.preview.previewId, previewExpiresAt: job.preview.previewExpiresAt};
            }
            if (job.state === 'CANCELLED') {
                status.textContent = '对账已取消';
                return null;
            }
            if (job.state === 'FAILED') throw new Error(job.error || '对账失败');
            const stage = {QUEUED: '等待执行', RUNNING: '正在扫描', CANCELLING: '正在取消'}[job.state];
            status.textContent = `${stage} · 源 ${job.sourceRows} 行 · 目标 ${job.targetRows} 行 · ${Math.floor(job.elapsedMs / 1000)} 秒`;
            await new Promise(resolve => setTimeout(resolve, 750));
            if (state.parityRequest !== request) return null;
            job = await api(url);
        }
        return null;
    } finally {
        if (state.parityRequest === request) {
            request.jobUrl = null;
            cancel.classList.add('hidden');
        }
    }
}

async function cancelParityJob() {
    const request = state.parityRequest;
    if (!request?.jobUrl) return;
    const cancel = document.getElementById('cancel-parity-job');
    cancel.disabled = true;
    try {
        await api(request.jobUrl, {method: 'DELETE'});
    } catch (error) {
        cancel.disabled = false;
        throw error;
    }
}

async function runParity(heal, recheckPlanId) {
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
    if (!heal && !recheckPlanId) invalidateParity();
    const request = {};
    state.parityRequest = request;
    checkButton.disabled = true;
    healButton.disabled = true;
    healButton.textContent = '直接补数';
    state.parityRun = null;
    if (heal) {
        document.getElementById('parity-difference-picker').classList.add('hidden');
        document.getElementById('parity-repair-result').classList.add('hidden');
        document.getElementById('parity-recheck').classList.add('hidden');
        state.parityRecheck = null;
    }
    result.textContent = heal ? '正在补数并复核…' : recheckPlanId ? '正在复查本次未验证的主键…' : '正在对账…';
    try {
        const endpoint = heal ? '/heal' : recheckPlanId ? '/parity-recheck' : '/parity';
        const body = heal ? {previewId: payload.previewId, keys: payload.keys, confirmQuiesced: true}
            : recheckPlanId ? {planId: recheckPlanId} : payload;
        const data = !heal && !recheckPlanId
            ? await waitForParityJob(task, payload, request, result)
            : await api('/api/tasks/' + encodeURIComponent(task) + endpoint, {method: 'POST', body: JSON.stringify(body)});
        if (state.parityRequest !== request || !data) return;
        if (heal) {
            const repair = data.result;
            result.textContent = (parityRepairLabels[data.state] || data.state) + '：新增 ' + repair.inserted +
                ' 条，更新 ' + repair.updated + ' 条，校验通过 ' + repair.verified + ' 条。';
            const rows = repair.rows || [];
            if (rows.length) {
                const details = document.getElementById('parity-repair-result');
                document.getElementById('parity-repair-rows').replaceChildren(repairRowsTable(rows));
                details.classList.remove('hidden');
                details.open = true;
            }
            if (repair.verified < rows.length) {
                state.parityRecheck = data.id;
                document.getElementById('parity-recheck').classList.remove('hidden');
                result.textContent += ' 请重新对账确认剩余差异。';
            }
            loadQuality(false).catch(error => showToast(error.message));
            return;
        }
        if (recheckPlanId) document.getElementById('parity-recheck').classList.add('hidden');
        const repairable = data.keys.filter(row => row.state !== 'TARGET_ONLY' && row.expected);
        const keys = repairable.map(row => row.key);
        state.parityRun = { task, scope: JSON.stringify(payload), rows: data.keys,
            repairable: new Set(state.user.role === 'ADMIN' && data.previewId ? keys : []),
            selected: new Set(state.user.role === 'ADMIN' && data.previewId && recheckPlanId ? keys : []),
            previewId: data.previewId };
        document.getElementById('parity-difference-picker').classList.toggle('hidden', !data.keys.length);
        renderParityDifferences();
        const {previewId, previewExpiresAt, ...report}=data;
        state.parityReport = { task, scope: payload, generatedAt: new Date().toISOString(),
            ...(recheckPlanId ? {recheckPlanId} : {}), ...report, keys: data.keys.map(({key, state}) => ({key, state})) };
        document.getElementById('export-parity').disabled = false;
        loadQuality(false).catch(e=>showToast(e.message));

        const checksums = data.segments.map(segment => `${segment.firstKey} ～ ${segment.lastKey}
  源 ${segment.sourceRows} 行  ${segment.sourceChecksum}
  目标 ${segment.targetRows} 行  ${segment.targetChecksum}`);
        result.textContent = [recheckPlanId ? '仅复查本次补数未验证的主键。' : '', `源 ${data.sourceRows} 行 · 目标 ${data.targetRows} 行 · 差异 ${data.differences} 条`,
            `目标缺失 ${data.missingTarget} · 仅目标存在 ${data.targetOnly} · 内容差异 ${data.changed}`,
            data.differences > data.keys.length ? '差异明细达到数量或主键长度预算，仅展示前部分记录。' : '',
            data.truncationEnabled
                ? `截断规则：源端 ${data.truncatedSourceRows} 行含超限文本，其中 ${data.matchedAfterTruncation} 行按截断规则一致。`
                : '',
            data.segmentsTruncated ? '分段详情达到上限；总计仍包含所有扫描行。' : '',
            keys.length ? `本次预览可补数 ${keys.length} 条。` : '',
            recheckPlanId ? `已勾选 ${state.parityRun.selected.size} 条本次仍有差异的待补记录。` : '',
            '运行期间的结果仅供诊断，补数必须停写。'].filter(Boolean).join('\n');
        document.getElementById('parity-detail-content').textContent = checksums.join('\n');
        document.getElementById('parity-details').classList.toggle('hidden', checksums.length === 0);
    } catch (error) {
        if (state.parityRequest === request) result.textContent = error.message;
    } finally {
        if (state.parityRequest === request) checkButton.disabled = false;
    }
}

function fillQualitySettings() {
    const table = document.getElementById('quality-table').value;
    const schedule = state.parityView?.qualitySchedules?.find(item => item.settings.table === table);
    const cfg = schedule?.settings;
    document.getElementById('quality-time-column').value = cfg?.timeColumn || '';
    document.getElementById('quality-interval').value = cfg?.intervalMinutes ?? 60;
    document.getElementById('quality-lookback').value = cfg?.lookbackMinutes ?? 60;
    document.getElementById('quality-lag').value = cfg?.lagMinutes ?? 5;
    document.getElementById('quality-enabled').checked = !!cfg?.enabled;
    showQualityNext(schedule);
}

function showQualityNext(schedule) {
    document.getElementById('quality-next').textContent = schedule?.settings.enabled
        ? `下次执行 ${diagnosticTime(schedule.nextAt)} · ${schedule.settings.table}`
        : '所选表未启用定时对账';
    document.getElementById('quality-save').disabled = state.user?.role !== 'ADMIN'
        || !document.getElementById('quality-table').value || !state.parityView?.qualitySchedules;
}

document.getElementById('quality-table').addEventListener('change', fillQualitySettings);

function renderQualityReports(reports, view) {
    const history = document.getElementById('quality-history');
    const entries = reports.filter(report => report.origin === 'SCHEDULED');
    const labels = {MATCH: '一致', DIFFERENCES: '有差异', FAILED: '失败',
        RUNNING: '运行中', INTERRUPTED: '已中断', CANCELLED: '已取消'};
    history.replaceChildren();
    if (!entries.length) history.textContent = '暂无定时对账记录';
    for (const report of entries) {
        const row = document.createElement('article');
        row.className = 'task-incident';
        const title = document.createElement('strong');
        title.textContent = `${report.table} · ${labels[report.status] || report.status}`;
        const summary = document.createElement('p');
        summary.textContent = `${diagnosticTime(report.startedAt)} · 源 ${report.sourceRows} · 目标 ${report.targetRows} · 缺失 ${report.missing} · 仅目标 ${report.extra} · 内容差异 ${report.changed}`;
        const scope = document.createElement('p');
        scope.textContent = report.from ? `${report.timeColumn || '时间窗口'} [${report.from}, ${report.to})` : '整表';
        if (report.error) scope.textContent += ` · ${report.error}`;
        row.append(title, summary, scope);
        if (['DIFFERENCES', 'FAILED', 'INTERRUPTED'].includes(report.status)) {
            const button = document.createElement('button');
            button.className = 'btn btn-outline btn-sm';
            button.textContent = '按此范围重新对账';
            button.addEventListener('click', () => {
                if (view !== state.parityView) return;
                const table = document.getElementById('parity-table');
                if (![...table.options].some(item => item.value === report.table) || (report.from && !report.timeColumn)) {
                    showToast('历史记录的表或时间字段不可用，请手动选择对账范围');
                    return;
                }
                table.value = report.table;
                for (const [id, value] of Object.entries({
                    'parity-time-column': report.timeColumn, 'parity-from': report.from, 'parity-to': report.to,
                    'parity-key-from': report.keyFrom, 'parity-key-to': report.keyTo
                })) document.getElementById(id).value = value || '';
                updateParityTargetTable();
                runParity(false).catch(error => showToast(error.message));
            });
            row.append(button);
        }
        history.append(row);
    }
}

async function loadQuality(loadSettings) {
    const task=state.parityTask;
    const view = state.parityView;
    if(!task)return;
    const base='/api/tasks/'+encodeURIComponent(task);
    const [schedules,reports,plans]=await Promise.all([
        api(base+'/quality-schedules'),api(base+'/quality-reports'),api(base+'/repair-plans')]);
    if(view !== state.parityView)return;
    view.qualitySchedules = schedules;
    const table = document.getElementById('quality-table');
    if (!table.value && schedules.length) table.value = schedules[0].settings.table;
    if (loadSettings) fillQualitySettings();
    else showQualityNext(schedules.find(item => item.settings.table === table.value));
    renderQualityReports(reports, view);
    const list=document.getElementById('quality-plans');
    list.replaceChildren();
    for(const p of plans){
        const box=document.createElement('div');
        const label=document.createElement('p');
        label.textContent=p.state+' | '+p.table+' | '+p.keys.length+' 条 | 申请 '+p.requester+
            (p.approver?' / 审批 '+p.approver:'')+' | 到期 '+new Date(p.expiresAt).toLocaleString()+
            (p.timeColumn?' | 时间字段 '+p.timeColumn:'')+(p.from?' | 范围 '+p.from+' ~ '+p.to:'')+(p.result?' | 已验证 '+p.result.verified+' 条':'');
        const detail=document.createElement('details');
        const summary=document.createElement('summary');summary.textContent=p.result?.rows?.length?'查看逐行结果':'查看主键';
        const pre=document.createElement('pre');pre.textContent=p.keys.join('\n');
        detail.append(summary,p.result?.rows?.length ? repairRowsTable(p.result.rows) : pre);box.append(label,detail);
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
    const settings={table:document.getElementById('quality-table').value,
        timeColumn:document.getElementById('quality-time-column').value.trim(),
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
    if (id === 'table-coverage-modal') state.tableCoverage = null;
    if (id === 'task-sla-modal') state.taskSla = null;
    if (id === 'task-rebalance-modal') state.taskRebalance = null;
    if (id === 'api-pull-action-modal') {
        state.apiPullActions = null;
        for (const name of ['rotate-user','rotate-secret','rotate-headers']) pullField(name).value = '';
    }
    if (id === 'flink-diagnostics-modal') state.flinkDiagnostics = null;
    if (id === 'task-trends-modal') state.taskTrends = null;
    if (id === 'task-wal-modal') state.taskWal = null;
    if (id === 'batch-table-config-modal') state.batchTableConfig = null;
    if (id === 'task-modal') {
        state.taskOpenRequest = state.taskSourceRequest = state.taskSinkRequest = state.mappingColumnRequest = null;
        if (state.tiDbMapping) closeModal('tidb-mapping-modal');
    }
    if (id === 'tidb-mapping-modal') {
        invalidateTiDbMapping('');
        state.tiDbMapping = null;
        document.getElementById('task-modal').inert = false;
        document.getElementById('open-tidb-mapping').focus({preventScroll:true});
    }
    if (id === 'task-group-modal') state.taskGrouping = null;
    if (id === 'task-change-modal') state.taskChange = null;
    if (id === 'task-schema-modal') state.taskSchema = null;
    if (id === 'task-diagnostics-modal') state.taskDiagnostics = null;
    if (id === 'table-progress-modal') state.tableProgressView = null;
    if (id === 'table-resync-modal') state.tableResync = null;
    if (id === 'launch-inspection-modal') state.launchInspection = null;
    if (id === 'task-incidents-modal') state.incidentView = null;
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
        case 'clear-parity-selection': clearParitySelection(); break;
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
        case 'open-table-resync': openTableResync().catch(error => showToast(error.message)); break;
        case 'start-table-resync': startTableResync(); break;
        case 'resume-table-resync': startTableResync(true); break;
        case 'cancel-table-resync': cancelTableResync().catch(error => showToast(error.message)); break;
        case 'check-parity': runParity(false).catch(error => showToast(error.message)); break;
        case 'cancel-parity-job': cancelParityJob().catch(error => showToast(error.message)); break;
        case 'heal-parity': runParity(true).catch(error => showToast(error.message)); break;
        case 'recheck-parity':
            if (state.parityRecheck && !document.getElementById('check-parity').disabled) {
                runParity(false, state.parityRecheck).catch(error => showToast(error.message));
            }
            break;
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
        case 'preview-yaml': previewTaskYaml().catch(error => showToast(error.message)); break;
        case 'copy-text-modal': copyTextModal(); break;
        case 'diag-ds': runDataSourceDiagnostic(id); break;
        case 'edit-ds': editDataSource(id); break;
        case 'delete-ds': deleteDataSource(id); break;
        case 'tidb-handoff': manageTiDbHandoff(id).catch(error => showToast(error.message)); break;
        case 'migrate-task': migrateWorkerTask(id).catch(e=>showToast(e.message)); break;
        case 'starrocks-load-ops': {
            const task = state.tasks.find(x => x.id === id);
            window.DataSyncModules?.openStarRocksLoadOpsModal(id, task?.name || id, api, showToast);
            break;
        }
        case 'confirm-initial-complete':
            if (confirm('已确认该任务的全量快照结束？确认后，队列可启动同端点的下一个全量任务。')) {
                api('/api/tasks/' + encodeURIComponent(id) + '/confirm-initial-complete', {method: 'POST'})
                    .then(() => loadTasks()).catch(error => showToast(error.message));
            }
            break;
        case 'check-target-conflicts': showTargetConflicts().catch(error => showToast(error.message)); break;
        case 'table-progress': showTableProgress(id); break;
        case 'refresh-table-progress':
            if (state.tableProgressView) showTableProgress(state.tableProgressView.id);
            break;
        case 'select-visible-tasks': selectVisibleTasks(); break;
        case 'clear-task-selection': selectedTaskIds.clear(); updateTaskSelection(); break;
        case 'batch-start-tasks': operateSelectedTasks(true).catch(error => showToast(error.message)); break;
        case 'batch-stop-tasks': operateSelectedTasks(false).catch(error => showToast(error.message)); break;
        case 'open-tidb-mapping': openTiDbMapping(); break;
        case 'preview-tidb-mapping': requestTiDbMapping('preview'); break;
        case 'export-tidb-mapping': requestTiDbMapping('export'); break;
        case 'import-tidb-mapping': tiDbMappingField('file').click(); break;
        case 'apply-tidb-mapping': applyTiDbMapping(); break;
        case 'open-batch-table-config': openBatchTableConfig(); break;
        case 'preview-batch-table-config': previewBatchTableConfig().catch(error => showToast(error.message)); break;
        case 'apply-batch-table-config': applyBatchTableConfig(); break;
        case 'open-table-coverage': openTableCoverage(); break;
        case 'scan-table-coverage': scanTableCoverage().catch(error=>showToast(error.message));break;
        case 'preview-table-coverage': previewTableCoverage().catch(error=>showToast(error.message));break;
        case 'apply-table-coverage': applyTableCoverage().catch(error=>showToast(error.message));break;
        case 'open-history-retention': openHistoryRetention().catch(error=>showToast(error.message));break;
        case 'save-history-retention': saveHistoryRetention().catch(error=>showToast(error.message));break;
        case 'sweep-history-retention': sweepHistoryRetention().catch(error=>showToast(error.message));break;
        case 'diagnostic-table-sla': if(state.taskDiagnostics)openTaskSla(state.taskDiagnostics.id);break;
        case 'save-table-sla': saveTableSla(true).catch(error=>showToast(error.message));break;
        case 'disable-table-sla': saveTableSla(false).catch(error=>showToast(error.message));break;
        case 'open-task-rebalance': openTaskRebalance(id); break;
        case 'preview-task-rebalance': previewTaskRebalance().catch(error=>showToast(error.message)); break;
        case 'apply-task-rebalance': applyTaskRebalance().catch(error=>showToast(error.message)); break;
        case 'diagnostic-trends': if(state.taskDiagnostics) openTaskTrends(state.taskDiagnostics.id).catch(error=>showToast(error.message)); break;
        case 'save-task-probe': saveTaskProbe().catch(error=>showToast(error.message)); break;
        case 'api-pull-preview': previewApiPull().catch(error=>showToast(error.message)); break;
        case 'api-pull-ddl': apiPullDdl(false).catch(error=>showToast(error.message)); break;
        case 'api-pull-create': apiPullDdl(true).catch(error=>showToast(error.message)); break;
        case 'api-pull-save': saveApiPull().catch(error=>showToast(error.message)); break;
        case 'api-pull-refresh': loadApiPullTasks(); break;
        case 'api-pull-limits': saveApiPullPool().catch(error=>showToast(error.message)); break;
        case 'api-pull-new': clearApiPullForm(); loadApiPullPool(true); loadApiPullTasks(); break;
        case 'api-pull-confirm': submitApiPullAction().catch(error=>showToast(error.message)); break;
        case 'api-pull-edit':
        case 'api-pull-template':
        case 'api-pull-rotate':
        case 'api-pull-backfill':
        case 'api-pull-discard-backfill':
        case 'api-pull-pause':
        case 'api-pull-resume':
        case 'api-pull-cancel':
        case 'api-pull-run':
        case 'api-pull-schedule':
        case 'api-pull-delete':
            apiPullAction(action.slice('api-pull-'.length),id,btn).catch(error=>showToast(error.message)); break;
        case 'csv-preview': previewCsv().catch(error => showToast(error.message)); break;
        case 'csv-start': startCsv().catch(error => showToast(error.message)); break;
        case 'csv-discard': discardCsvPreview(); break;
        case 'csv-history': loadCsvHistory(); break;
        case 'csv-retry': downloadCsvRetry(id).catch(error => showToast(error.message)); break;
        case 'csv-report': {
            const batch = state.csvHistory?.find(item => item.id === id);
            if (batch) {
                const link = document.createElement('a');
                link.href = URL.createObjectURL(new Blob([JSON.stringify(batch, null, 2)], {type:'application/json'}));
                link.download = 'csv-import-' + batch.id + '.json';
                link.click();
                setTimeout(() => URL.revokeObjectURL(link.href), 1000);
            }
            break;
        }
        case 'flink-diagnostics': openFlinkDiagnostics(id); break;
        case 'refresh-flink-diagnostics': if (state.flinkDiagnostics) openFlinkDiagnostics(state.flinkDiagnostics.id); break;
        case 'diagnostics-trends': {
            const taskId = state.flinkDiagnostics?.id;
            if (taskId) {
                closeModal('flink-diagnostics-modal');
                openTaskTrends(taskId).catch(error => showToast(error.message));
            }
            break;
        }
        case 'refresh-task-trends': if(state.taskTrends) openTaskTrends(state.taskTrends.id,false).catch(error=>showToast(error.message)); break;
        case 'open-task-wal': openTaskWal(id); break;
        case 'refresh-task-wal': if (state.taskWal) openTaskWal(state.taskWal.id,true); break;
        case 'open-task-groups': openTaskGroups(id); break;
        case 'suggest-task-groups': suggestTaskGroups(); break;
        case 'apply-task-groups': applyTaskGroups().catch(error => showToast(error.message)); break;
        case 'start-task-family':
        case 'stop-task-family': operateTaskFamily(id,action === 'start-task-family').catch(error => showToast(error.message)); break;
        case 'start-task': startTask(id); break;
        case 'launch-inspection': openLaunchInspection(id); break;
        case 'inspection-previous':
        case 'inspection-next':
        case 'inspection-refresh': {
            const view = state.launchInspection;
            if (!view) break;
            if (action === 'inspection-next' && view.nextOffset != null)
                openLaunchInspection(view.id, view.nextOffset, [...view.previousOffsets, view.offset]);
            else if (action === 'inspection-previous' && view.previousOffsets.length)
                openLaunchInspection(view.id, view.previousOffsets.at(-1), view.previousOffsets.slice(0, -1));
            else if (action === 'inspection-refresh') openLaunchInspection(view.id, view.offset, view.previousOffsets);
            break;
        }
        case 'preflight-task': showStartPreflight(id).catch(error => showToast(error.message)); break;
        case 'stop-task': stopTask(id); break;
        case 'reset-position': resetTaskPosition(id); break;
        case 'clone-task': openCloneTaskModal(id); break;
        case 'yaml-task': showTaskYaml(id); break;
        case 'logs-task': showTaskLogs(id).catch(error => showToast(error.message)); break;
        case 'refresh-task-diagnostics':
            if (state.taskDiagnostics) showTaskLogs(state.taskDiagnostics.id).catch(error => showToast(error.message));
            break;
        case 'confirm-task-change': confirmTaskChange(); break;
        case 'diagnostic-schema': {
            const taskId = state.taskDiagnostics?.id;
            if (taskId) openTaskSchema(taskId);
            break;
        }
        case 'sample-task-schema':
        case 'next-task-schema': {
            const view = state.taskSchema;
            if (view) openTaskSchema(view.id, action === 'sample-task-schema' ? 0 : view.next);
            break;
        }
        case 'diagnostic-incidents':
        case 'diagnostic-parity': {
            const diagnosticId = state.taskDiagnostics?.id;
            if (diagnosticId) {
                closeModal('task-diagnostics-modal');
                if (action === 'diagnostic-incidents') openIncidents(diagnosticId).catch(error => showToast(error.message));
                else openParity(diagnosticId);
            }
            break;
        }
        case 'select-incidents': {
            const view = state.incidentView;
            if (view?.page?.replayAvailable && !view.replaying) {
                view.selected = new Set(view.selectable.slice(0, 25));
                renderIncidents();
            }
            break;
        }
        case 'replay-incidents': replayIncidents().catch(error => showToast(error.message)); break;
        case 'refresh-incidents':
            if (state.incidentView) openIncidents(state.incidentView.id, true).catch(error => showToast(error.message));
            break;
        case 'incident-parity': openIncidentParity(btn.dataset.table).catch(error => showToast(error.message)); break;
        case 'incident-resume': handleIncident(id, 'resume').catch(error => showToast(error.message)); break;
        case 'incident-verified': handleIncident(id, 'verified').catch(error => showToast(error.message)); break;

        case 'edit-task': openTaskModal(id); break;
        case 'delete-task': deleteTask(id); break;
        case 'delete-user': deleteUser(id); break;
        default: break;
    }
});

document.addEventListener('change', e => {
    const selectedId = e.target.dataset.taskSelect;
    if (selectedId) {
        if (!e.target.checked) selectedTaskIds.delete(selectedId);
        else if (selectedTaskIds.size < MAX_BATCH_TASKS) selectedTaskIds.add(selectedId);
        else showToast(`每次最多选择 ${MAX_BATCH_TASKS} 项`);
        updateTaskSelection();
    }
    const el = e.target;
    if (el.dataset && el.dataset.action === 'toggle-table') {
        toggleTablePick(el.dataset.table, el.checked);
    }
});

document.getElementById('verify-sink-id').addEventListener('change', loadVerifyDatabases);
pullField('import').addEventListener('change', () => importApiPullTemplate().catch(error=>showToast(error.message)));
for (const key of ['auth','method','pagination','incremental']) pullField(key).addEventListener('change', updateApiPullVisibility);
pullField('sink').addEventListener('change',loadPullNamespaces);
pullField('schema').addEventListener('change',loadPullTables);
csvField('sink').addEventListener('change', () => loadCsvTargets('database'));
csvField('database').addEventListener('change', () => loadCsvTargets('table'));
for (const field of ['table', 'file', 'sheet']) csvField(field).addEventListener('change', () => {
    if (field === 'file') resetImportSheets();
    discardCsvPreview();
    updateCsvPreviewButton();
});

document.getElementById('verify-db').addEventListener('change', loadVerifyTables);
document.getElementById('verify-table').addEventListener('change', clearVerifyResult);
document.getElementById('ds-type').addEventListener('change', () => onDataSourceTypeChange(false));
document.getElementById('ds-capture-engine').addEventListener('change',
    () => refreshEndpointFields(!!document.getElementById('ds-id').value));
document.getElementById('task-source-id').addEventListener('change', () => {
    state.tiDbPatterns = state.tiDbNaming = null;
    if (!document.getElementById('task-id').value) setNewTaskDefaults(false);
    document.getElementById('table-search').value = '';
    updateStarRocksTextOption();
    updateTaskParameterVisibility();
    state.selectedTables.clear();
    state.editingTablePrimaryKeys = {};
    state.batchTableKeys = {};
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
