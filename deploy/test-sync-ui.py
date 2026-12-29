"""Offline Chromium regression test for the TiDB and JDBC task pages. Set CHROME_BIN if needed."""
import os
import pathlib
import shutil
import subprocess
import tempfile

static = pathlib.Path(__file__).resolve().parents[1] / 'src/main/resources/static'
chrome = (os.getenv('CHROME_BIN') or shutil.which('chromium') or shutil.which('google-chrome')
          or '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome')
index = (static / 'index.html').read_text()
page = ''
for tab in ['tidb-mirror', 'jdbc-batch']:
    start = index.index('<section id="tab-' + tab + '"')
    page += index[start:index.index('</section>', start)] + '</section>'

page += """
<script type="module">
import {createTiDbMirrorController} from './modules/tidb-mirror.js';
import {createJdbcBatchController} from './modules/jdbc-batch.js';
const tick = () => new Promise(resolve => setTimeout(resolve, 1));
const check = (ok, message) => { if (!ok) throw Error(message); };
const state = {user:{role:'ADMIN'},token:'demo',dataSources:[{id:'ds',type:'tidb',databaseName:'biz'}]};
const field = id => document.getElementById('tm-' + id);
const getState = () => state;
const showToast = () => {};
try {
    let reads = 0, writes = 0, release, finish, block = false, preview, releasePreview;
    const job = {id:'abc',status:'PAUSED',row:{table:'biz.orders',target:'ods.orders',keys:['id']},
                 config:{sourceId:'ds',sourceTable:'orders',targetTable:'orders'}};
    const api = async (url, opts) => {
        if (url.endsWith('/preview')) {
            preview = JSON.parse(opts.body);
            if (block) await new Promise(resolve => releasePreview = resolve);
            return [job.row];
        }
        if (opts?.method === 'POST') {
            writes++;
            await new Promise(resolve => finish = resolve);
            return {};
        }
        reads++;
        if (block) await new Promise(resolve => release = resolve);
        return [{...job}];
    };
    const mirror = createTiDbMirrorController({getState,api,showToast});
    const batch = createJdbcBatchController({getState,api,showToast});
    mirror.bindEvents(); mirror.bindEvents(); await mirror.open();
    batch.bindEvents(); batch.bindEvents(); await batch.load();
    for (const [controller, selector] of [[mirror, '#tm-list'],[batch, '#jb-list']]) {
        const button = () => document.querySelector(selector + ' button');
        reads = writes = 0;
        button().click(); button().click();
        check(writes === 1 && button().disabled, 'duplicate task action ' + selector);
        job.scanned = (job.scanned || 0) + 1;
        await controller.load();
        check(button().disabled, 'lost task lock during redraw');
        block = true;
        const poll = controller.load();
        controller.load(); controller.load();
        check(reads === 2, 'poll overlap');
        finish(); await tick();
        block = false; release(); await poll; await tick();
        check(reads === 3 && !button().disabled, 'missing post-action refresh');
        block = true;
        const pending = controller.load();
        controller.reset();
        document.querySelector(selector).replaceChildren();
        block = false; release(); await pending;
        check(!button(), 'late response after reset');
    }
    await mirror.open();
    field('target-db').value = 'ods';
    field('tables').value = 'orders';
    const files = {};
    window.FileReader = class {
        readAsDataURL(file) { files[file.name] = this; }
        abort() {} // Simulate an already queued onload event arriving after cancellation.
    };
    function select(name) {
        const dt = new DataTransfer();
        dt.items.add(new File(['x'], name));
        field('workbook').files = dt.files;
        field('workbook').dispatchEvent(new Event('change',{bubbles:true}));
    }
    async function complete(name, value) {
        files[name].result = 'data:application/octet-stream;base64,' + value;
        files[name].onload(); await tick();
    }
    select('a.xlsx'); select('b.xlsx');
    check(field('preview-btn').disabled, 'preview during file read');
    await complete('b.xlsx','Qg=='); await complete('a.xlsx','QQ==');
    field('preview-btn').click(); await tick();
    check(preview.workbook === 'Qg==' && !field('create-btn').disabled, 'stale workbook');
    block = true; field('preview-btn').click();
    select('c.xlsx'); field('workbook-clear').click();
    await complete('c.xlsx','Qw==');
    block = false; releasePreview(); await tick();
    check(field('create-btn').disabled && field('preview-box').classList.contains('hidden'), 'stale preview');
    field('preview-btn').click(); await tick();
    check(preview.workbook === '', 'clear lost');
    select('d.xlsx'); mirror.reset(); await complete('d.xlsx','RA==');
    check(!field('workbook-status').textContent.includes('d.xlsx'), 'late file after logout');
    document.body.textContent = 'PASS';
} catch(error) { document.body.textContent = error.stack; }
</script>
"""
with tempfile.TemporaryDirectory() as tmp:
    root = pathlib.Path(tmp)
    shutil.copytree(static / 'modules', root / 'modules')
    fixture = root / 'test.html'
    fixture.write_text('<!doctype html><meta charset="utf-8"><body>' + page)
    result = subprocess.run(
        [chrome, '--headless', '--disable-background-networking', '--no-first-run',
         '--user-data-dir=' + str(root / 'profile'), '--allow-file-access-from-files',
         '--virtual-time-budget=3000', '--dump-dom', fixture.as_uri()],
        capture_output=True, text=True, timeout=30, check=True)
    if '<body>PASS</body>' not in result.stdout:
        raise SystemExit(result.stdout.split('<body>')[-1][:800])
    print('PASS: task locks, poll coalescing, refresh, file races, stale preview and logout')
