'use strict';
// Завантаження Monaco з локальних файлів застосунку.
function initMonaco() {
  // Відносний шлях: завантажувач Monaco не вважає tauri:// абсолютною адресою
  const base = './monaco';
  return new Promise((resolve, reject) => {
    const css = document.createElement('link');
    css.rel = 'stylesheet';
    css.href = base + '/vs/editor/editor.main.css';
    document.head.appendChild(css);

    const loader = document.createElement('script');
    loader.src = base + '/vs/loader.js';
    loader.onload = () => {
      window.require.config({ baseUrl: base, 'vs/css': { disabled: true } });
      window.require(['vs/editor/editor.main'], (m) => {
        // Саме після завантаження: editor.main ставить власний варіант із blob:,
        // який забороняє політика безпеки сторінки.
        window.MonacoEnvironment = {
          getWorker: (_, label) => new Worker(`${base}/${label === 'json' ? 'json' : 'editor'}.worker.js`),
        };
        resolve(m && m.editor ? m : window.monaco);
      }, reject);
    };
    loader.onerror = () => reject(new Error('Не вдалося завантажити Monaco'));
    document.head.appendChild(loader);
  });
}
