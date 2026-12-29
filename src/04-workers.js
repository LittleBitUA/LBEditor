// ═══════════════════════════════════════════════════════════
//  Обчислення в Rust: орфографія, глосарій, фонові записи
// ═══════════════════════════════════════════════════════════

async function initSpellChecker() {
  try {
    await host.call('load_dictionary');
    state.spellCheckReady = true;
    updateHighlights(true);
  } catch (e) {
    logError('initSpellChecker', e);
  }
}

function sendGlossary() {
  host.call('set_glossary', { keys: Object.keys(state.glossary), values: Object.values(state.glossary) })
    .then(() => updateHighlights())
    .catch(e => logError('sendGlossary', e));
}

function getEntryTextString(entry) {
  return Array.isArray(entry.text) ? entry.text.join('\n') : (entry.text || '');
}

// ── Підказки глосарію для списку записів ───────────────────
const _navHintsCache = new Map(); // index → { count, names }
let _navHintsRequestId = 0;
let _navHintsTimer = null;

// Відкладено на такт: відкриття проєкту просить перерахунок кілька разів поспіль
function requestNavPrecompute() {
  const reqId = ++_navHintsRequestId;
  _navHintsCache.clear();
  clearTimeout(_navHintsTimer);
  _navHintsTimer = setTimeout(async () => {
    const keys = Object.keys(state.glossary);
    if (state.entries.length === 0 || keys.length === 0) return;
    const sent = state.entries.map(e => [e, e.text]);
    try {
      const hints = await host.call('nav_hints', {
        entries: sent.map(([e]) => ({ index: e.index, text: getEntryTextString(e) })), keys,
      });
      if (reqId !== _navHintsRequestId) return; // застаріла відповідь
      hints.forEach((h, i) => {
        // Запис могли змінити, поки тривав підрахунок
        if (sent[i][0].text === sent[i][1]) _navHintsCache.set(h.index, h);
      });
    } catch (e) {
      logError('requestNavPrecompute', e);
    }
  }, 0);
}

// ── Фонові записи ──────────────────────────────────────────
function ioWriteJSON(filePath, data) {
  host.queueWrite(filePath, JSON.stringify(data, null, 2));
}

function ioMergeWriteJSON(filePath, key, value) {
  host.mergeJson(filePath, key, value).catch(() => {}); // помилку вже записано в журнал
}
