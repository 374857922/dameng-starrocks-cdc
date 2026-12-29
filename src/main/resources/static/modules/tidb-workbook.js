const MAX_WORKBOOK_BYTES = 8 * 1024 * 1024;
const XLSX_MIME = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet';

function stripBase64Prefix(dataUrl) {
    const raw = String(dataUrl || '');
    const comma = raw.indexOf(',');
    return comma >= 0 ? raw.slice(comma + 1) : raw;
}

export function readWorkbookAsBase64(file, signal) {
    return new Promise((resolve, reject) => {
        if (!file) {
            resolve('');
            return;
        }
        if (!file.name.toLowerCase().endsWith('.xlsx')) {
            reject(new Error('仅支持 .xlsx 格式的映射工作簿'));
            return;
        }
        if (!file.size || file.size > MAX_WORKBOOK_BYTES) {
            reject(new Error('工作簿必须非空且不超过 8 MiB'));
            return;
        }
        const reader = new FileReader();
        reader.onload = () => resolve(stripBase64Prefix(reader.result));
        reader.onerror = () => reject(new Error('读取 Excel 文件失败'));
        const abort = () => reader.abort();
        reader.onabort = () => reject(new DOMException('读取已取消', 'AbortError'));
        reader.onloadend = () => signal?.removeEventListener('abort', abort);
        if (signal?.aborted) return reader.onabort();
        signal?.addEventListener('abort', abort, { once: true });
        reader.readAsDataURL(file);
    });
}

export function downloadBase64Workbook(base64, filename) {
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
