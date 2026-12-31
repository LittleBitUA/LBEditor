'use strict';

// fs, nodePath, host — ui/host.js; initMonaco — ui/monaco.js; XLSX — SheetJS.
// Чиста логіка форматів живе в lib/ і тестується окремо.
const { srt: libSrt, csv: libCsv, kv: libKv, schemaPaths: libPaths, jsonEdit: libJsonEdit, xmlEdit: libXmlEdit, regexText: libRegex } = LBLib;

// ── Monaco Editor state ──────────────────────────────────────
let _monaco = null;       // monaco namespace
let _monacoFlat = null;   // monaco.editor.IStandaloneCodeEditor — flat/other/jojo
let _monacoText = null;   // split mode — text editor
let _monacoSp = null;     // split mode — speakers editor
let _lastFocusedEditor = null; // tracks which editor panel was focused last
let _glossDecorationIds = [];
let _spellDecorationIds = [];
let _findDecorationIds = [];
let _bookmarkDecoIds = [];
let _modifiedDecoIds = [];
let _monacoReady = false;
let _suppressMonacoChange = false; // suppress onDidChangeModelContent during setValue
let _sideMonaco = null;       // side panel Monaco editor (read-only)
let _sidePanelIdx = -1;       // entry index shown in side panel (-1 = hidden)
let _sideOriginalMode = false; // true = side panel shows original text (auto-follows current entry)
let _sideFollowMode = false;   // true = side panel follows current entry (set when opened via toolbar; cleared when pinned via context menu)
let _syncScrollEnabled = false; // sync scroll between main editor and side panel
let _syncScrollGuard = false;   // re-entrancy guard for sync scroll listeners
let _syncScrollDisposers = [];  // dispose handles for the active scroll listeners
let _schemaViewCurrentlyUsed = false; // whether current editor content is schema-filtered

// ═══════════════════════════════════════════════════════════
//  Monaco Editor — init & helpers
// ═══════════════════════════════════════════════════════════

const LIGHT_THEMES = new Set(['light', 'notepadpp', 'alucard', 'nier', 'nier-replicant']);

function registerLBTheme(monaco) {
  monaco.editor.defineTheme('lb-theme', {
    base: 'vs-dark',
    inherit: true,
    rules: [],
    colors: {
      'editor.background': '#00000000',
      'editor.foreground': '#e0e0e0',
      'editor.lineHighlightBackground': '#ffffff10',
      'editorLineNumber.foreground': '#888888',
      'editorCursor.foreground': '#ffffff',
      'editor.selectionBackground': '#5555ff44',
      'editorGutter.background': '#00000000',
    }
  });
  monaco.editor.defineTheme('lb-theme-light', {
    base: 'vs',
    inherit: true,
    rules: [],
    colors: {
      'editor.background': '#00000000',
      'editor.foreground': '#1e1e1e',
      'editor.lineHighlightBackground': '#00000008',
      'editorLineNumber.foreground': '#6e7781',
      'editorCursor.foreground': '#1e1e1e',
      'editor.selectionBackground': '#3366cc44',
      'editorGutter.background': '#00000000',
    }
  });
}

function registerGlassTheme(monaco) {
  monaco.editor.defineTheme('lb-theme-glass', {
    base: 'vs-dark',
    inherit: true,
    rules: [],
    colors: {
      'editor.background': '#00000000',
      'editorGutter.background': '#00000000',
      'editor.foreground': '#f5f5f5',
      'editorLineNumber.foreground': '#77777d',
      'editorLineNumber.activeForeground': '#ffc3a6',
      'editorCursor.foreground': '#ffad85',
      'editor.selectionBackground': '#ffad8540',
      'editor.inactiveSelectionBackground': '#ffad8522',
      'editorWarning.foreground': '#ff8a80',
      'editorInfo.foreground': '#ff8a80',
      'editorHoverWidget.background': '#28282b',
      'editorHoverWidget.border': '#46464a',
      'scrollbarSlider.background': '#ffffff38',
      'scrollbarSlider.hoverBackground': '#ffffff55',
      'scrollbarSlider.activeBackground': '#ffad8560',
    }
  });
}

function updateMonacoTheme(themeId) {
  if (!_monaco) return;
  const isLight = LIGHT_THEMES.has(themeId) ||
    (themeId && themeId.startsWith('custom:') && state.settings.custom_themes?.[themeId] &&
     LIGHT_THEMES.has(state.settings.custom_themes[themeId].base));
  _monaco.editor.setTheme(isGlassTheme() ? 'lb-theme-glass' : isLight ? 'lb-theme-light' : 'lb-theme');
}

async function initMonacoEditors() {
  _monaco = await initMonaco();
  registerLBTheme(_monaco);
  registerGlassTheme(_monaco);
  updateMonacoTheme(state.settings.theme);

  const commonOpts = {
    language: 'plaintext',
    minimap: { enabled: false },
    lineNumbers: 'on',
    wordWrap: (state.settings && state.settings.word_wrap) ? 'on' : 'off',
    scrollBeyondLastLine: false,
    automaticLayout: true,
    fontSize: (state.settings && state.settings.font_size) || 14,
    fontFamily: (state.settings && state.settings.font_family) || 'Consolas, monospace',
    renderWhitespace: (state.settings && state.settings.show_whitespace) ? 'all' : 'none',
    glyphMargin: true,
    folding: false,
    contextmenu: false,
    quickSuggestions: false,
    suggestOnTriggerCharacters: false,
    parameterHints: { enabled: false },
    overviewRulerLanes: 0,
    lineDecorationsWidth: 5,
    readOnly: false,
    // Відступ лише тут, не в CSS: CSS зсуває редактор униз і ховає нижню смугу прокрутки
    padding: { top: 10 },
    scrollbar: {
      horizontal: 'visible',
      verticalScrollbarSize: 10,
      horizontalScrollbarSize: 12,
    },
    unicodeHighlight: {
      ambiguousCharacters: false,
      invisibleCharacters: false,
      nonBasicASCII: false,
    },
    bracketPairColorization: { enabled: false },
    matchBrackets: 'never',
    guides: { bracketPairs: false, indentation: false, highlightActiveBracketPair: false },
    occurrencesHighlight: 'off',
    selectionHighlight: false,
    renderLineHighlight: 'none',
  };

  _monacoFlat = _monaco.editor.create(
    document.getElementById('flat-monaco'), commonOpts
  );
  _monacoText = _monaco.editor.create(
    document.getElementById('text-monaco'), commonOpts
  );
  _monacoSp = _monaco.editor.create(
    document.getElementById('sp-monaco'), { ...commonOpts, lineNumbers: 'off' }
  );

  // Redirect Monaco's built-in Find/Replace to our own dialogs
  for (const ed of [_monacoFlat, _monacoText, _monacoSp]) {
    ed.addCommand(_monaco.KeyMod.CtrlCmd | _monaco.KeyCode.KeyF, () => { showFindDialog('find'); });
    ed.addCommand(_monaco.KeyMod.CtrlCmd | _monaco.KeyCode.KeyH, () => { showFindDialog('replace'); });
    ed.addCommand(_monaco.KeyMod.CtrlCmd | _monaco.KeyCode.KeyL, () => { showFindDialog('goto'); });
  }

  // Event listeners
  for (const ed of [_monacoFlat, _monacoText, _monacoSp]) {
    let _prevUndoLine = -1;
    ed.onDidChangeModelContent(() => {
      if (!_suppressMonacoChange) onEditorChanged({ target: ed, isTrusted: true });
    });
    ed.onDidChangeCursorPosition((e) => {
      // Push undo stop when cursor moves to a different line — groups edits per line
      const line = e.position.lineNumber;
      if (_prevUndoLine >= 0 && line !== _prevUndoLine) {
        ed.pushUndoStop();
      }
      _prevUndoLine = line;
      updateCursorPosition();
      // Decorations (bookmarks, modified-line strip) don't depend on cursor —
      // only on the document content / bookmark state. Rescheduling them on
      // every arrow-key tap meant full-document scans for nothing. We refresh
      // them from onDidChangeModelContent and from loadEditor / toggleBookmark.
    });
    ed.onDidFocusEditorWidget(() => { _lastFocusedEditor = ed; });
    if (typeof setupEditorGlossaryHover === 'function') setupEditorGlossaryHover(ed);
  }

  _monacoReady = true;
}

function getActiveEditor() {
  // If side panel editor was last focused, return it for read operations (find, etc.)
  if (_lastFocusedEditor === _sideMonaco && _sidePanelIdx >= 0) return _sideMonaco;
  if (_schemaViewCurrentlyUsed) return _monacoFlat;
  if (state.appMode === 'other' || state.appMode === 'jojo') return _monacoFlat;
  // In split mode, return whichever editor was last focused
  if (state.splitMode && _lastFocusedEditor &&
      (_lastFocusedEditor === _monacoFlat || _lastFocusedEditor === _monacoText || _lastFocusedEditor === _monacoSp)) {
    return _lastFocusedEditor;
  }
  if (state.splitMode) return _monacoText;
  return _monacoFlat;
}

/** Convert character offset pair to Monaco Range */
function offsetToRange(model, startOffset, endOffset) {
  const startPos = model.getPositionAt(startOffset);
  const endPos = model.getPositionAt(endOffset);
  return new _monaco.Range(startPos.lineNumber, startPos.column, endPos.lineNumber, endPos.column);
}

/** Schedule decoration updates (bookmarks, modified lines) */
let _decoUpdateTimer = null;
function scheduleDecorationUpdate() {
  if (_decoUpdateTimer) return;
  _decoUpdateTimer = requestAnimationFrame(() => {
    _decoUpdateTimer = null;
    updateBookmarkDecorations();
    updateModifiedLineDecorations();
  });
}

function updateBookmarkDecorations() {
  if (!_monacoReady || state.currentIndex < 0) return;
  const editor = getActiveEditor();
  const bSet = state.bookmarks[state.currentIndex] || new Set();
  const decs = [...bSet].map(lineNum => ({
    range: new _monaco.Range(lineNum, 1, lineNum, 1),
    options: { glyphMarginClassName: 'bookmark-glyph' }
  }));
  _bookmarkDecoIds = editor.deltaDecorations(_bookmarkDecoIds, decs);
}

function updateModifiedLineDecorations() {
  if (!_monacoReady || state.currentIndex < 0) return;
  const editor = getActiveEditor();
  const current = editor.getValue().split('\n');
  const decs = [];
  for (let i = 0; i < current.length; i++) {
    if (i >= _originalEditorLines.length || current[i] !== _originalEditorLines[i]) {
      decs.push({
        range: new _monaco.Range(i + 1, 1, i + 1, 1),
        options: { linesDecorationsClassName: 'modified-line-deco' }
      });
    }
  }
  _modifiedDecoIds = editor.deltaDecorations(_modifiedDecoIds, decs);
}

// ═══════════════════════════════════════════════════════════
//  Constants
// ═══════════════════════════════════════════════════════════

const CYRILLIC_RE = /[\u0400-\u04FF]/;

const DATA_DIR = host.env.dataDir;

const SESSIONS_FILE = nodePath.join(DATA_DIR, 'editor_sessions.json');
const SESSIONS_BAK = nodePath.join(DATA_DIR, 'editor_sessions.bak.json');
const SETTINGS_FILE = nodePath.join(DATA_DIR, 'editor_settings.json');
const GLOSSARY_FILE = nodePath.join(DATA_DIR, 'editor_glossary.json');
const RECOVERY_FILE = nodePath.join(DATA_DIR, 'editor_recovery.json');
const ERROR_LOG_FILE = nodePath.join(DATA_DIR, 'editor_errors.log');

// Swallowed exceptions used to leave nothing behind, so "it just doesn't work"
// reports were undiagnosable. logError keeps the non-fatal behaviour but leaves
// a trail. It must never throw — it is called from inside catch blocks.
const ERROR_LOG_MAX_BYTES = 512 * 1024;
let _errorLogFailed = false;
function logError(context, err) {
  const msg = err && err.stack ? err.stack : String(err && err.message ? err.message : err);
  try { console.warn(`[${context}]`, err); } catch (_) {}
  if (_errorLogFailed) return;
  try {
    // Keep the file bounded: once it grows past the cap, start over rather
    // than let a repeating error fill the user's disk.
    try {
      const st = fs.statSync(ERROR_LOG_FILE);
      if (st.size > ERROR_LOG_MAX_BYTES) fs.writeFileSync(ERROR_LOG_FILE, '');
    } catch (_) {}
    fs.appendFileSync(ERROR_LOG_FILE, `${new Date().toISOString()} [${context}] ${msg}\n`);
  } catch (_) {
    // Data dir unwritable — stop trying so we don't burn IO on every catch.
    _errorLogFailed = true;
  }
}
