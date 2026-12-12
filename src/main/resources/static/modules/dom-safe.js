/**
 * 安全 DOM 构造工具（纯原生 ES Module，零外网依赖，禁用 innerHTML 防范 XSS）。
 */
export function clear(node) {
    if (node) {
        node.replaceChildren();
    }
    return node;
}

export function text(value) {
    return document.createTextNode(value == null ? '' : String(value));
}

export function el(tag, attrs = {}, ...children) {
    const node = document.createElement(tag);
    if (attrs && typeof attrs === 'object') {
        for (const [key, val] of Object.entries(attrs)) {
            if (val === undefined || val === null || val === false) continue;
            if (key === 'className') {
                node.className = String(val);
            } else if (key === 'textContent') {
                node.textContent = String(val);
            } else if (key === 'dataset' && typeof val === 'object') {
                for (const [dk, dv] of Object.entries(val)) {
                    node.dataset[dk] = String(dv);
                }
            } else if (key.startsWith('on') && typeof val === 'function') {
                node.addEventListener(key.slice(2).toLowerCase(), val);
            } else if (val === true) {
                node.setAttribute(key, '');
            } else {
                node.setAttribute(key, String(val));
            }
        }
    }
    for (const child of children.flat()) {
        if (child === undefined || child === null || child === false) continue;
        node.append(child instanceof Node ? child : text(child));
    }
    return node;
}

export function badge(label, className = 'badge') {
    return el('span', { className, textContent: label });
}
