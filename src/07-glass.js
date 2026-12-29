// ═══════════════════════════════════════════════════════════
//  Скло: світло на гранях, заломлення, рух показників і вкладок
// ═══════════════════════════════════════════════════════════

const GLASS_PANELS = '.search-box, #entry-list-row, .editor-header, .editor-toolbar, #status-bar, .side-panel-header, ' +
  '.welcome-recent-section, .welcome-opener, .monaco-container, .modal, .find-dialog, .cmd-palette, .entry-context-menu, .note-prompt';
const GLASS_LENSES = '.modal, .find-dialog, .cmd-palette, .entry-context-menu, .note-prompt';

const _calmMotion = window.matchMedia('(prefers-reduced-motion: reduce)');
let _nativeGlass = false;

function isGlassTheme() { return document.documentElement.dataset.theme === 'glass'; }
function motionAllowed() {
  return !_calmMotion.matches && !document.hidden && !document.body.matches('.reduced-fx, .minimal-fx');
}

/** Показує число, плавно дораховуючи до нього від попереднього. */
function setMetric(el, value) {
  const from = el._metric;
  const show = (v) => { el.textContent = v.toFixed(1) + '%'; };
  cancelAnimationFrame(el._metricFrame);
  el._metric = value;
  if (from === undefined || from === value || !isGlassTheme() || !motionAllowed()) { show(value); return; }
  const start = performance.now();
  const step = (now) => {
    const t = Math.min(1, Math.max(0, (now - start) / 300));
    show(from + (value - from) * (1 - (1 - t) ** 3));
    if (t < 1) el._metricFrame = requestAnimationFrame(step);
  };
  el._metricFrame = requestAnimationFrame(step);
}

/** Пересуває підсвітку вкладки від попередньої активної до нової. */
let _tabFrom = null;
function glideActiveTab() {
  const el = dom.tabBar.querySelector('.tab-item.active');
  if (!el || !isGlassTheme()) { _tabFrom = null; return; }
  const now = { index: state.currentIndex, x: el.offsetLeft, w: el.offsetWidth };
  if (_tabFrom && _tabFrom.index !== now.index && motionAllowed()) {
    el.style.setProperty('--from-x', (_tabFrom.x - now.x) + 'px');
    el.style.setProperty('--from-w', _tabFrom.w / now.w);
    el.classList.add('tab-glide');
  }
  _tabFrom = now;
}

function _setupEdgeLight() {
  let lit = null, frame = 0, last = null;
  const update = () => {
    frame = 0;
    const panel = last.target.closest?.(GLASS_PANELS) || null;
    if (lit && lit !== panel) lit.classList.remove('glass-lit');
    lit = panel;
    if (!panel) return;
    const r = panel.getBoundingClientRect();
    panel.style.setProperty('--light-x', (last.clientX - r.left) + 'px');
    panel.style.setProperty('--light-y', (last.clientY - r.top) + 'px');
    panel.classList.add('glass-lit');
  };
  document.addEventListener('pointermove', (e) => {
    if (!isGlassTheme() || e.buttons || !motionAllowed()) return;
    last = e;
    if (!frame) frame = requestAnimationFrame(update);
  }, { passive: true });
  document.documentElement.addEventListener('pointerleave', () => {
    if (lit) lit.classList.remove('glass-lit');
    lit = null;
  });
}

// ── Заломлення ──
// backdrop-filter з SVG-фільтром малює лише Chromium (WebView2 на Windows).
// WebKit його мовчки ігнорує — там лишається розмиття, а на macOS ще й
// системне скло під вікном.

const LENS_RIM = 26;      // ширина заломлювальної кромки, px
const LENS_POWER = 44;    // найбільший зсув × 2, px
let _lensCount = 0;

/** Карта зсувів для скруглену прямокутника: R — по x, G — по y, 128 — без зсуву. */
function _lensMap(w, h, radius) {
  const S = 2, cw = Math.ceil(w / S), ch = Math.ceil(h / S);
  const canvas = document.createElement('canvas');
  canvas.width = cw; canvas.height = ch;
  const ctx = canvas.getContext('2d');
  const img = ctx.createImageData(cw, ch);
  const px = new Uint32Array(img.data.buffer);
  px.fill(0xff808080);
  for (let y = 0; y < ch; y++) {
    const dy = y * S + S / 2 - h / 2, qy = Math.abs(dy) - (h / 2 - radius);
    const rowInside = Math.abs(dy) < h / 2 - Math.max(LENS_RIM, radius);
    for (let x = 0; x < cw; x++) {
      // Середина рядка плоска — одразу до правої кромки
      if (rowInside && x * S > LENS_RIM && x * S < w - LENS_RIM - S) { x = Math.max(x, Math.floor((w - LENS_RIM) / S) - 1); }
      const dx = x * S + S / 2 - w / 2, qx = Math.abs(dx) - (w / 2 - radius);
      const ox = Math.max(qx, 0), oy = Math.max(qy, 0), len = Math.hypot(ox, oy);
      const depth = radius - len - Math.min(Math.max(qx, qy), 0);   // відстань від краю всередину
      if (depth < 0 || depth >= LENS_RIM) continue;
      let nx = 0, ny = 0;
      if (len > 0) { nx = ox / len * Math.sign(dx); ny = oy / len * Math.sign(dy); }
      else if (qx > qy) nx = Math.sign(dx); else ny = Math.sign(dy);
      const k = (1 - depth / LENS_RIM) ** 2 * 127;
      px[y * cw + x] = 0xff800000 | (Math.round(128 - ny * k) << 8) | Math.round(128 - nx * k);
    }
  }
  ctx.putImageData(img, 0, 0);
  return canvas.toDataURL();
}

function _fitLens(el) {
  const w = el.offsetWidth, h = el.offsetHeight;
  if (!w || !h || !isGlassTheme() || !motionAllowed()) return;
  if (el._lensSize === w + 'x' + h) return;
  el._lensSize = w + 'x' + h;
  const id = el._lensId || (el._lensId = 'lens-' + (++_lensCount));
  document.getElementById(id)?.remove();
  const radius = Math.min(parseFloat(getComputedStyle(el).borderTopLeftRadius) || 0, w / 2, h / 2);
  document.getElementById('lens-defs').insertAdjacentHTML('beforeend',
    `<filter id="${id}" x="0" y="0" width="${w}" height="${h}" filterUnits="userSpaceOnUse" color-interpolation-filters="sRGB">` +
    `<feImage href="${_lensMap(w, h, radius)}" x="0" y="0" width="${w}" height="${h}" preserveAspectRatio="none" result="map"/>` +
    `<feDisplacementMap in="SourceGraphic" in2="map" scale="${LENS_POWER}" xChannelSelector="R" yChannelSelector="G"/></filter>`);
  el.style.setProperty('--lens', `url(#${id})`);
}

function _setupLenses() {
  if (!window.chrome) return;
  document.documentElement.classList.add('refracts');
  document.body.insertAdjacentHTML('beforeend', '<svg id="lens-defs" width="0" height="0" style="position:absolute" aria-hidden="true"></svg>');
  const sizes = new ResizeObserver((list) => {
    for (const { target } of list) {
      if (target.isConnected) _fitLens(target);
      else { sizes.unobserve(target); document.getElementById(target._lensId)?.remove(); }
    }
  });
  document.querySelectorAll(GLASS_LENSES).forEach(el => sizes.observe(el));
  // Меню й підказки створюються на льоту просто в body
  new MutationObserver((list) => {
    for (const { addedNodes } of list) for (const node of addedNodes) {
      if (node.nodeType !== 1) continue;
      if (node.matches(GLASS_LENSES)) sizes.observe(node);
      node.querySelectorAll(GLASS_LENSES).forEach(el => sizes.observe(el));
    }
  }).observe(document.body, { childList: true });
}

/** Святковий логотип: від Миколая (6 грудня) до Маланки (13 січня) включно. */
function isWinterHolidays(date = new Date()) {
  const day = (date.getMonth() + 1) * 100 + date.getDate();
  return day >= 1206 || day <= 113;
}

function setupGlass() {
  if (isWinterHolidays()) {
    const logo = document.getElementById('welcome-logo');
    logo.src = 'assets/logo-winter.webp';
    logo.classList.add('winter');
  }
  _setupEdgeLight();
  _setupLenses();
  // Лише macOS 26+: вікно прозоре, під ним системне скло
  host.call('native_glass').then((on) => {
    _nativeGlass = on === true;
    document.documentElement.classList.toggle('native-glass', _nativeGlass);
    if (_nativeGlass) applyTheme(state.settings.theme);
  }).catch(e => logError('native_glass', e));
}
