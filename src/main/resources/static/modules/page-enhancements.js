/**
 * 全站页面交互增强模块（原生 ES Module，零外部依赖，零 innerHTML）：
 * 1. 数据源按数据库类型筛选；
 * 2. 实时引擎日志流关键字与级别（WARN/ERROR）本地过滤 + 一键复制；
 * 3. 安全审计日志一键导出 UTF-8 BOM CSV（兼容国产 WPS / Excel 直接打开无乱码）；
 * 4. 概览页控制器高可用（HA）状态同步展示。
 */

function initDataSourceTypeFilter() {
    const select = document.getElementById('datasources-type-filter');
    const grid = document.getElementById('datasources-grid');
    if (!select || !grid) return;

    const applyFilter = () => {
        const chosen = select.value.trim().toLowerCase();
        const cards = grid.querySelectorAll('.ds-card');
        let visible = 0;
        cards.forEach(card => {
            if (!chosen) {
                card.style.display = '';
                visible++;
                return;
            }
            const text = (card.textContent || '').toLowerCase();
            const match = text.includes(chosen);
            card.style.display = match ? '' : 'none';
            if (match) visible++;
        });
        const countEl = document.getElementById('datasources-count');
        if (countEl && chosen) {
            countEl.textContent = `按类型筛选显示 ${visible} / ${cards.length} 个数据源`;
        }
    };

    select.addEventListener('change', applyFilter);
    new MutationObserver(applyFilter).observe(grid, { childList: true });
}

function initMonitorLogTools() {
    const logBox = document.getElementById('global-log-box');
    const searchInput = document.getElementById('log-filter-input');
    const levelSelect = document.getElementById('log-level-filter');
    const copyBtn = document.getElementById('log-copy-btn');
    if (!logBox) return;

    let rawLogText = logBox.textContent || '';
    const observer = new MutationObserver(() => {
        rawLogText = logBox.textContent || '';
        renderFiltered();
    });

    const displayLog = text => {
        if (logBox.textContent === text) return;
        logBox.textContent = text;
        // MutationObserver delivers asynchronously. Discard only this render's records.
        observer.takeRecords();
    };

    const renderFiltered = () => {
        const keyword = (searchInput?.value || '').trim().toLowerCase();
        const level = (levelSelect?.value || '').toUpperCase();
        if (!keyword && !level) {
            displayLog(rawLogText);
            return;
        }
        const lines = rawLogText.split(/\r?\n/);
        const filtered = lines.filter(line => {
            if (level === 'ERROR' && !/\b(ERROR|FATAL|Exception)\b/i.test(line)) return false;
            if (level === 'WARN' && !/\b(WARN|ERROR|FATAL|Exception)\b/i.test(line)) return false;
            if (keyword && !line.toLowerCase().includes(keyword)) return false;
            return true;
        });
        displayLog(filtered.length ? filtered.join('\n') : '当前筛选条件无匹配日志');
    };

    observer.observe(logBox, { childList: true, characterData: true, subtree: true });

    searchInput?.addEventListener('input', renderFiltered);
    levelSelect?.addEventListener('change', renderFiltered);
    copyBtn?.addEventListener('click', async () => {
        try {
            await navigator.clipboard.writeText(logBox.textContent || '');
            copyBtn.textContent = '已复制';
            setTimeout(() => {
                copyBtn.textContent = '复制日志';
            }, 1500);
        } catch {
            copyBtn.textContent = '复制失败';
            setTimeout(() => {
                copyBtn.textContent = '复制日志';
            }, 1500);
        }
    });
}

function csvCell(val) {
    const s = val == null ? '' : String(val);
    return /[",\r\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
}

function initAuditCsvExport() {
    const btn = document.getElementById('export-audit-csv-btn');
    if (!btn) return;
    btn.addEventListener('click', async () => {
        const token = sessionStorage.getItem('cdc_token') || localStorage.getItem('cdc_token') || '';
        const params = new URLSearchParams();
        const user = document.getElementById('audit-user')?.value.trim();
        const from = document.getElementById('audit-from')?.value;
        const to = document.getElementById('audit-to')?.value;
        if (user) params.set('user', user);
        if (from) params.set('from', String(new Date(from).getTime()));
        if (to) params.set('to', String(new Date(to).getTime()));
        btn.disabled = true;
        try {
            const resp = await fetch(`/api/audit?${params.toString()}`, {
                headers: token ? { Authorization: `Bearer ${token}` } : {}
            });
            if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
            const data = await resp.json();
            const entries = Array.isArray(data) ? data : (data.entries || data.logs || []);
            const lines = ['时间,操作人,方法,路径,状态码,结果'];
            for (const row of entries) {
                const ts = row.timestamp ? new Date(row.timestamp).toLocaleString() : (row.time || '');
                lines.push([
                    csvCell(ts),
                    csvCell(row.user || row.actor || ''),
                    csvCell(row.method || ''),
                    csvCell(row.resource || row.path || ''),
                    csvCell(row.status ?? ''),
                    csvCell(row.outcome || row.result || '')
                ].join(','));
            }
            const blob = new Blob(['\uFEFF' + lines.join('\r\n')], { type: 'text/csv;charset=utf-8;' });
            const url = URL.createObjectURL(blob);
            const a = document.createElement('a');
            a.href = url;
            a.download = `datasyncpilot-audit-${new Date().toISOString().slice(0, 10)}.csv`;
            document.body.append(a);
            a.click();
            a.remove();
            URL.revokeObjectURL(url);
        } catch (err) {
            alert(`导出审计 CSV 失败: ${err.message}`);
        } finally {
            btn.disabled = false;
        }
    });
}

async function syncDashboardHaSummary() {
    const strip = document.getElementById('dashboard-ha-summary');
    if (!strip) return;
    try {
        const resp = await fetch('/api/health');
        if (!resp.ok) return;
        const h = await resp.json();
        const mode = h.haEnabled
            ? `多控制器高可用（${h.controllerRole || 'LEADER'} · 节点 ${h.controllerNodeId || '-'} · Epoch ${h.controllerEpoch ?? 1}）`
            : `单机控制器模式（节点 ${h.controllerNodeId || 'standalone'}）`;
        strip.textContent = `当前部署拓扑：${mode} · 镜像版本：${h.edition === 'core' ? '精简版 (core)' : '完整版 (full)'} · 内网指标端点：/metrics`;
    } catch {
        // ignore transient startup probe
    }
}

function initAll() {
    initDataSourceTypeFilter();
    initMonitorLogTools();
    initAuditCsvExport();
    syncDashboardHaSummary();
}

if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', initAll);
} else {
    initAll();
}
