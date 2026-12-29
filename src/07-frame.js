// ═══════════════════════════════════════════════════════════
//  Власний заголовок вікна (Windows): логотип, меню, кнопки вікна.
//  Вміст меню приходить із Rust (menu.rs) — той самий, що й у системному.
// ═══════════════════════════════════════════════════════════

const appMenu = { spec: [], open: -1, panels: [], buttons: [] };

const WINDOW_ICONS = {
  minimize: '<path d="M1 5.5h9"/>',
  maximize: '<rect x="1.5" y="1.5" width="8" height="8" rx="1.6"/>',
  restore: '<rect x="1" y="3" width="7" height="7" rx="1.4"/><path d="M3.5 1h5A1.5 1.5 0 0 1 10 2.5v5"/>',
  close: '<path d="M1.5 1.5l8 8M9.5 1.5l-8 8"/>',
};
const windowIcon = (name) => `<svg width="11" height="11" viewBox="0 0 11 11" fill="none" stroke="currentColor" stroke-width="1.1" stroke-linecap="round" aria-hidden="true">${WINDOW_ICONS[name]}</svg>`;

/** Дії «Редагування», які системне меню виконувало саме. */
async function runEditAction(id) {
  const field = document.activeElement;
  const editor = _monaco?.editor.getEditors().find(e => e.hasTextFocus());
  if (id === 'edit-cut' || id === 'edit-copy') { document.execCommand(id.slice(5)); return; }
  if (id === 'edit-select-all') {
    if (editor) editor.setSelection(editor.getModel().getFullModelRange());
    else if (field?.select) field.select();
    return;
  }
  const text = await host.readClipboard();
  if (!text) return;
  if (editor) editor.trigger('menu', 'paste', { text });
  else if (field?.matches('input, textarea')) document.execCommand('insertText', false, text);
}

function closeAppMenu() {
  appMenu.panels.forEach(p => p.remove());
  appMenu.panels = [];
  appMenu.buttons[appMenu.open]?.setAttribute('aria-expanded', 'false');
  appMenu.open = -1;
}

function _runMenuItem(item) {
  closeAppMenu();
  if (item.id.startsWith('edit-')) runEditAction(item.id).catch(e => logError('runEditAction', e));
  else host.call('menu_click', { id: item.id }).catch(e => logError('menu_click', e));
}

function _menuPanel(items, x, y, depth) {
  while (appMenu.panels.length > depth) appMenu.panels.pop().remove();
  const panel = document.createElement('div');
  panel.className = 'entry-context-menu app-menu';
  panel.setAttribute('role', 'menu');
  for (const item of items) {
    const el = document.createElement('div');
    if (!item) { el.className = 'ctx-sep'; panel.appendChild(el); continue; }
    el.className = 'ctx-item' + (item.disabled ? ' app-menu-disabled' : '');
    el.setAttribute('role', 'menuitem');
    const name = document.createElement('span');
    name.className = 'app-menu-name';
    name.textContent = item.label;
    const hint = document.createElement('span');
    hint.className = 'app-menu-keys';
    hint.textContent = item.items ? '›' : item.keys || '';
    el.append(name, hint);
    if (item.hint) el.title = item.hint;
    el._open = item.items && (() => {
      const r = el.getBoundingClientRect();
      _menuPanel(item.items, r.right + 4, r.top - 6, depth + 1);
    });
    el._run = () => { if (item.disabled) return; if (el._open) el._open(); else _runMenuItem(item); };
    el.addEventListener('mouseenter', () => {
      _markMenuItem(panel, el);
      while (appMenu.panels.length > depth + 1) appMenu.panels.pop().remove();
      el._open?.();
    });
    el.addEventListener('click', el._run);
    panel.appendChild(el);
  }
  document.body.appendChild(panel);
  panel.style.left = Math.max(6, Math.min(x, innerWidth - panel.offsetWidth - 8)) + 'px';
  panel.style.top = Math.max(6, Math.min(y, innerHeight - panel.offsetHeight - 8)) + 'px';
  appMenu.panels.push(panel);
  return panel;
}

function _markMenuItem(panel, el) {
  panel.querySelector('.app-menu-active')?.classList.remove('app-menu-active');
  el?.classList.add('app-menu-active');
}

async function openAppMenu(index, viaKeyboard) {
  closeAppMenu();
  appMenu.open = index;
  appMenu.buttons[index].setAttribute('aria-expanded', 'true');
  // Перечитуємо щоразу: список недавніх змінюється
  const spec = await host.call('menu_spec');
  if (appMenu.open !== index) return;
  appMenu.spec = spec;
  const r = appMenu.buttons[index].getBoundingClientRect();
  const panel = _menuPanel(spec[index].items, r.left, r.bottom + 5, 0);
  if (viaKeyboard) _markMenuItem(panel, panel.querySelector('.ctx-item'));
}

function _menuKey(e) {
  if (appMenu.open < 0) return;
  e.preventDefault();
  e.stopImmediatePropagation();
  const panel = appMenu.panels.at(-1);
  if (!panel) return;
  const items = [...panel.querySelectorAll('.ctx-item:not(.app-menu-disabled)')];
  const at = items.findIndex(el => el.classList.contains('app-menu-active'));
  const count = appMenu.buttons.length, nested = appMenu.panels.length > 1;
  switch (e.key) {
    case 'Escape': if (nested) appMenu.panels.pop().remove(); else closeAppMenu(); break;
    case 'ArrowDown': _markMenuItem(panel, items[(at + 1) % items.length]); break;
    case 'ArrowUp': _markMenuItem(panel, items[(at <= 0 ? items.length : at) - 1]); break;
    case 'ArrowLeft':
      if (nested) appMenu.panels.pop().remove();
      else openAppMenu((appMenu.open - 1 + count) % count, true);
      break;
    case 'ArrowRight':
      if (items[at]?._open) { items[at]._open(); const sub = appMenu.panels.at(-1); _markMenuItem(sub, sub.querySelector('.ctx-item')); }
      else openAppMenu((appMenu.open + 1) % count, true);
      break;
    case 'Enter': items[at]?._run(); break;
  }
}

async function setupTitlebar() {
  if (!host.env.customFrame) return;
  document.documentElement.classList.add('custom-frame');
  const bar = document.createElement('header');
  bar.id = 'titlebar';
  bar.dataset.tauriDragRegion = '';
  bar.innerHTML = `<svg class="titlebar-mark" width="33" height="17" aria-hidden="true"><use href="#lb-mark"/></svg><nav role="menubar"></nav><div class="titlebar-window">
    <button data-act="minimize" title="Згорнути" tabindex="-1">${windowIcon('minimize')}</button>
    <button data-act="toggle_maximize" title="Розгорнути" tabindex="-1">${windowIcon('maximize')}</button>
    <button data-act="close" title="Закрити" tabindex="-1">${windowIcon('close')}</button></div>`;
  document.body.prepend(bar);

  // Клік по меню не забирає фокус: «Копіювати» має діяти на поле, де був курсор
  document.addEventListener('mousedown', (e) => {
    const own = e.target.closest?.('#titlebar button, .app-menu');
    if (own) e.preventDefault(); else closeAppMenu();
  }, true);
  bar.querySelector('.titlebar-window').addEventListener('click', (e) => {
    const act = e.target.closest('button')?.dataset.act;
    if (act) host.call('plugin:window|' + act, { label: 'main' }).catch(err => logError('titlebar', err));
  });

  const maxBtn = bar.querySelector('[data-act="toggle_maximize"]');
  const syncMax = async () => {
    const on = await host.call('plugin:window|is_maximized', { label: 'main' });
    maxBtn.innerHTML = windowIcon(on ? 'restore' : 'maximize');
    maxBtn.title = on ? 'Відновити розмір' : 'Розгорнути';
  };
  window.addEventListener('resize', () => { closeAppMenu(); syncMax().catch(() => {}); });
  window.addEventListener('blur', () => { closeAppMenu(); altArmed = false; bar.classList.add('inactive'); });
  window.addEventListener('focus', () => bar.classList.remove('inactive'));

  // Alt відкриває меню, як у звичайних програмах; Alt+Shift — це зміна розкладки
  let altArmed = false;
  document.addEventListener('keydown', (e) => {
    altArmed = e.key === 'Alt' && !e.repeat && !e.shiftKey && !e.ctrlKey;
    if (e.key !== 'Alt') _menuKey(e);
  }, true);
  document.addEventListener('keyup', (e) => {
    if (e.key !== 'Alt' || !altArmed) return;
    altArmed = false;
    e.preventDefault();
    if (appMenu.open >= 0) closeAppMenu(); else openAppMenu(0, true);
  }, true);

  const nav = bar.querySelector('nav');
  appMenu.spec = await host.call('menu_spec');
  appMenu.buttons = appMenu.spec.map(({ title }, i) => {
    const btn = document.createElement('button');
    btn.textContent = title;
    btn.tabIndex = -1;
    btn.setAttribute('aria-haspopup', 'menu');
    btn.setAttribute('aria-expanded', 'false');
    btn.addEventListener('click', () => { if (appMenu.open === i) closeAppMenu(); else openAppMenu(i); });
    btn.addEventListener('mouseenter', () => { if (appMenu.open >= 0 && appMenu.open !== i) openAppMenu(i); });
    nav.appendChild(btn);
    return btn;
  });
  syncMax().catch(() => {});
}
