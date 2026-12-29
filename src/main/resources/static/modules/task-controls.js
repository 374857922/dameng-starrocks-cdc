// Each page owns one request queue. Ordinary polls join a pending read. Mutations
// require one fresh snapshot after that read, even when several jobs finish together.
export function taskControls({ getState, api, path, render }) {
    let current;
    const pending = new Map();

    function reset() {
        current?.abort();
        current = null;
        pending.clear();
    }

    function load(fresh = false) {
        const { user, token } = getState();
        if (user?.role !== 'ADMIN') return Promise.resolve();
        if (current) {
            if (fresh) current.again = true;
            return current.promise;
        }
        const read = current = new AbortController();
        read.promise = (async () => {
            try {
                do {
                    read.again = false;
                    let rows;
                    try {
                        rows = await api(path, { signal: read.signal });
                    } catch (error) {
                        if (read.signal.aborted) return;
                        if (read.again) continue;
                        throw error;
                    }
                    const state = getState();
                    if (read.signal.aborted || state.user !== user || state.token !== token) return;
                    if (!read.again) render(rows);
                } while (read.again);
            } finally {
                if (current === read) current = null;
            }
        })();
        return read.promise;
    }

    // New rows rendered by a poll must inherit the lock until the POST and refresh settle.
    function lock(id, button) {
        const buttons = pending.get(id);
        if (buttons && !button.disabled) {
            buttons.add(button);
            button.disabled = true;
        }
    }

    async function perform(id, group, operation) {
        if (pending.has(id)) return;
        const buttons = new Set();
        pending.set(id, buttons);
        try {
            group.querySelectorAll('button').forEach(button => lock(id, button));
            await operation();
        } finally {
            if (pending.get(id) === buttons) pending.delete(id);
            for (const button of buttons) button.disabled = false;
        }
    }

    return { load, reset, lock, perform };
}
