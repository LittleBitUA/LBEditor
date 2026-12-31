'use strict';
// Міст між інтерфейсом і Rust (src-tauri). Замінює fs, path, electron і fork
// з версії 1.x. Правило: усе важке — асинхронні команди host.call(), а `fs` —
// лише дрібні синхронні операції (існування файлу, налаштування, резервні копії).

const host = (() => {
  const { core, event } = window.__TAURI__;
  const BRIDGE = (navigator.userAgent.includes('Windows') ? 'http://lb.localhost' : 'lb://localhost') + '/fs';

  function sync(req) {
    const xhr = new XMLHttpRequest();
    xhr.open('POST', BRIDGE, false);
    xhr.send(JSON.stringify(req));
    const value = JSON.parse(xhr.responseText);
    if (xhr.status !== 200) throw new Error(value);
    return value;
  }

  // tauri повертає помилки рядками, а код інтерфейсу скрізь читає e.message
  const call = (cmd, args, options) =>
    core.invoke(cmd, args, options).catch(e => { throw e instanceof Error ? e : new Error(String(e)); });

  // ── Черга фонових записів ─────────────────────────────────
  // Записи виконуються строго по черзі. `pending` тримає ще не записаний текст,
  // щоб читання одразу після запису бачило новий вміст, а не старий файл.
  let tail = Promise.resolve();
  const pending = new Map();

  function enqueue(job) {
    const run = tail.then(job);
    tail = run.catch(e => logError('host:queue', e));
    return run;
  }

  function queueWrite(path, text) {
    const token = { text };
    pending.set(path, token);
    enqueue(async () => {
      if (pending.get(path) !== token) return; // є новіша версія або файл видалено
      try {
        await call('write_text', { path, text });
      } finally {
        if (pending.get(path) === token) pending.delete(path);
        // Файл видалили, поки цей запис уже виконувався
        else if (!pending.has(path)) { try { sync({ op: 'unlink', path }); } catch (_) {} }
      }
    }).catch(() => {});
  }

  return {
    env: sync({ op: 'env', path: '' }),
    sync, call, enqueue, queueWrite, pending,
    flush: () => tail,

    readText: (path, delimiter) => call('read_text', { path, delimiter: delimiter || null }),
    writeText: (path, text, encoding) => enqueue(() => call('write_text', { path, text, encoding: encoding || null })),
    mergeJson: (path, key, value) => enqueue(() => call('merge_json', { path, key, value })),

    async readWorkbook(path, options) {
      const data = await call('read_bytes', { path });
      return XLSX.read(new Uint8Array(data), { type: 'array', ...options });
    },
    writeWorkbook(wb, path) {
      const bookType = nodePath.extname(path).slice(1).toLowerCase();
      const data = new Uint8Array(XLSX.write(wb, { type: 'array', bookType }));
      return enqueue(() => call('write_bytes', data, { headers: { 'x-path': encodeURIComponent(path) } }));
    },

    dialog: (kind, defaultPath) => call('dialog', { kind, defaultPath: defaultPath || null }),
    readClipboard: () => call('plugin:clipboard-manager|read_text').catch(() => ''),
    restoreFile: (from, to, keep) => enqueue(() => call('restore_file', { from, to, keep })),
    writeClipboard: (text) => call('plugin:clipboard-manager|write_text', { text }),
    setTitle: (title) => call('set_title', { title }),
    setBackground: (color) => call('set_background', { color }).catch(e => logError('setBackground', e)),
    reveal: (path) => call('reveal', { path }),
    openExternal: (url) => call('open_external', { url }),
    on: (name, fn) => event.listen(name, e => fn(e.payload)),

    /** Вийти, дочекавшись усіх фонових записів. */
    async quit() {
      await tail;
      await call('quit');
    },
  };
})();

const fs = {
  existsSync: (path) => host.pending.has(path) || host.sync({ op: 'exists', path }),
  statSync(path) {
    const s = host.sync({ op: 'stat', path });
    return { size: s.size, mtimeMs: s.mtimeMs, isDirectory: () => s.isDir };
  },
  readFileSync: (path) => host.pending.get(path)?.text ?? host.sync({ op: 'read', path }),
  writeFileSync(path, data) {
    host.sync({ op: 'write', path, data });
    if (host.pending.has(path)) host.queueWrite(path, data); // старіший запис ще в черзі — цей має бути останнім
  },
  appendFileSync: (path, data) => host.sync({ op: 'append', path, data }),
  mkdirSync: (path) => host.sync({ op: 'mkdir', path }),
  readdirSync: (path) => host.sync({ op: 'readdir', path }),
  unlinkSync(path) {
    const wasPending = host.pending.delete(path);
    try { host.sync({ op: 'unlink', path }); }
    catch (e) { if (!wasPending) throw e; }
  },
  copyFileSync: (path, to) => host.sync({ op: 'copy', path, to }),
};

const nodePath = LBLib.paths.create(host.env.windows, host.env.cwd);

// Необроблені помилки — у той самий журнал, що й logError. Пишемо напряму:
// помилка могла статися ще до завантаження renderer.js.
function reportUncaught(kind, err, where) {
  try {
    const text = err && err.stack ? `${err.message || ''}\n${err.stack}` : String(err);
    fs.appendFileSync(nodePath.join(host.env.dataDir, 'editor_errors.log'), `${new Date().toISOString()} [${kind}] ${text} ${where || ''}\n`);
  } catch (_) {}
}
window.addEventListener('error', e => reportUncaught('error', e.error || e.message, `${e.filename}:${e.lineno}`));
window.addEventListener('unhandledrejection', e => {
  // Так Monaco скасовує власні незавершені дії, коли вікно втрачає фокус
  if (e.reason?.name === 'Canceled') return;
  reportUncaught('unhandledrejection', e.reason);
});
