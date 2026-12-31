//! Системне меню. Дії виконує інтерфейс: меню лише надсилає йому подію.
//!
//! Скорочення показано текстом, а не зареєстровано: їх обробляє інтерфейс,
//! інакше одна комбінація спрацьовувала б двічі.

use crate::paths::data_dir;
use serde_json::{json, Value};
use std::path::Path;
use tauri::menu::{Menu, MenuBuilder, MenuItemBuilder, PredefinedMenuItem, Submenu, SubmenuBuilder};
use tauri::{AppHandle, Emitter, Manager, Wry};

const RECENT_LIMIT: usize = 12;
const RECENT: &str = "recent:";

/// (назва, скорочення, дія); порожня назва — роздільник.
type Item = (&'static str, &'static str, &'static str);
const SEP: Item = ("", "", "");

const FILE_1: &[Item] = &[("Відкрити...", "Ctrl+O", "open-file"), ("Відкрити теку...", "Ctrl+Shift+O", "open-folder")];
const FILE_2: &[Item] = &[
    SEP,
    ("Зберегти", "Ctrl+S", "save-file"),
    ("Зберегти як...", "Ctrl+Shift+S", "save-file-as"),
    ("Зберегти все", "Ctrl+Alt+S", "save-all"),
    ("Повернути з копії...", "", "restore-backup"),
    SEP,
    ("Закрити все", "", "close-all"),
    SEP,
    ("Відкрити проєкт...", "", "open-project"),
    ("Зберегти проєкт...", "", "save-project"),
    SEP,
    ("Пакетний експорт...", "", "batch-export"),
    ("Пакетний імпорт...", "", "batch-import"),
    SEP,
    ("Вийти", "Ctrl+Q", "quit"),
];
const EDIT: &[Item] = &[
    SEP,
    ("Порівняти зі збереженим", "Ctrl+D", "diff"),
    SEP,
    ("Пошук у файлі", "Ctrl+F", "inline-find"),
    ("Пошук у списку", "", "focus-search"),
    ("Знайти та замінити...", "Ctrl+H", "find-replace"),
    ("Перейти до рядка...", "Ctrl+L", "goto-line"),
    SEP,
    ("Роздільний режим", "Ctrl+T", "toggle-split"),
    ("Розбити на рядки...", "Ctrl+Shift+W", "auto-wrap"),
    SEP,
    ("Статистика перекладу...", "Ctrl+Shift+I", "translation-stats"),
    ("Синхронізація прогресу...", "Ctrl+Shift+P", "progress-sync"),
    SEP,
    ("Історія змін запису...", "Ctrl+Shift+H", "entry-history"),
];
const REST: &[(&str, &[Item])] = &[
    (
        "Словник",
        &[
            ("Відкрити словник...", "Ctrl+G", "open-glossary"),
            ("Замінити зі словника", "Ctrl+Shift+G", "apply-glossary"),
            SEP,
            ("Проаналізувати переклад...", "", "analyze-translation"),
            ("Часті слова...", "Ctrl+Shift+A", "freq-words"),
        ],
    ),
    (
        "Закладки",
        &[
            ("Закладка", "F2", "toggle-bookmark"),
            ("Наступна закладка", "Ctrl+F2", "next-bookmark"),
            ("Попередня закладка", "Ctrl+Shift+F2", "prev-bookmark"),
            SEP,
            ("Панель закладок...", "Ctrl+B", "bookmarks-panel"),
        ],
    ),
    ("Налаштування", &[("Параметри...", "Ctrl+,", "open-settings"), SEP, ("Палітра команд...", "F1", "cmd-palette")]),
    ("Перенесення", &[("Файл...", "", "migrate-file"), ("Тека...", "", "migrate-dir")]),
    ("Довідка", &[("Довідка перекладача", "", "translator-ref")]),
];

fn label(name: &str, keys: &str) -> String {
    if keys.is_empty() {
        name.into()
    } else if cfg!(target_os = "macos") {
        let keys = keys.replace("Ctrl+", "⌘").replace("Shift+", "⇧").replace("Alt+", "⌥");
        format!("{name}   {keys}")
    } else {
        format!("{name}\t{keys}")
    }
}

fn add<'m>(
    app: &'m AppHandle,
    mut sub: SubmenuBuilder<'m, Wry, AppHandle>,
    items: &[Item],
) -> tauri::Result<SubmenuBuilder<'m, Wry, AppHandle>> {
    for (name, keys, id) in items {
        sub = if name.is_empty() {
            sub.separator()
        } else {
            sub.item(&MenuItemBuilder::with_id(*id, label(name, keys)).build(app)?)
        };
    }
    Ok(sub)
}

fn recent() -> Vec<(String, String)> {
    let Ok(raw) = std::fs::read(data_dir().join("editor_sessions.json")) else { return vec![] };
    let Ok(Value::Object(map)) = serde_json::from_slice(&raw) else { return vec![] };
    let mut items: Vec<(String, String, String)> = map
        .into_iter()
        .map(|(key, data)| {
            let dir = key.strip_prefix("txtdir:");
            let mode = data["mode"].as_str().unwrap_or(if dir.is_some() { "other" } else { "ishin" }).to_string();
            (data["timestamp"].as_str().unwrap_or_default().to_string(), dir.unwrap_or(&key).to_string(), mode)
        })
        .collect();
    items.sort_by(|a, b| b.0.cmp(&a.0));
    items.into_iter().take(RECENT_LIMIT).map(|(_, path, mode)| (path, mode)).collect()
}

fn recent_menu(app: &AppHandle) -> tauri::Result<Submenu<Wry>> {
    let items = recent();
    let mut sub = SubmenuBuilder::new(app, "Відкрити недавнє");
    if items.is_empty() {
        return sub.item(&MenuItemBuilder::new("Порожньо").enabled(false).build(app)?).build();
    }
    for (path, mode) in items {
        let p = Path::new(&path);
        let name = p.file_name().unwrap_or(p.as_os_str()).to_string_lossy();
        let dir = p.parent().unwrap_or(Path::new("")).to_string_lossy();
        // `&` у Windows позначає клавішу доступу.
        let text = format!("{name}   {dir}").replace('&', "&&");
        sub = sub.item(&MenuItemBuilder::with_id(format!("{RECENT}{mode}:{path}"), text).build(app)?);
    }
    sub.separator().item(&MenuItemBuilder::with_id("clear-recent", "Очистити список").build(app)?).build()
}

fn build(app: &AppHandle) -> tauri::Result<Menu<Wry>> {
    let file = add(app, SubmenuBuilder::new(app, "Файл"), FILE_1)?.item(&recent_menu(app)?);
    let edit = SubmenuBuilder::new(app, "Редагування")
        .item(&PredefinedMenuItem::cut(app, Some("Вирізати"))?)
        .item(&PredefinedMenuItem::copy(app, Some("Копіювати"))?)
        .item(&PredefinedMenuItem::paste(app, Some("Вставити"))?)
        .item(&PredefinedMenuItem::select_all(app, Some("Виділити все"))?);
    let mut menu = MenuBuilder::new(app);
    if cfg!(target_os = "macos") {
        // Перше меню macOS завжди належить самій програмі.
        let own = SubmenuBuilder::new(app, "LB Editor")
            .item(&PredefinedMenuItem::hide(app, Some("Сховати LB Editor"))?)
            .item(&PredefinedMenuItem::hide_others(app, Some("Сховати інші"))?)
            .item(&PredefinedMenuItem::show_all(app, Some("Показати все"))?);
        menu = menu.item(&add(app, own, &[SEP, ("Вийти", "Ctrl+Q", "quit")])?.build()?);
    }
    menu = menu.item(&add(app, file, FILE_2)?.build()?).item(&add(app, edit, EDIT)?.build()?);
    for (title, items) in REST {
        menu = menu.item(&add(app, SubmenuBuilder::new(app, *title), items)?.build()?);
    }
    menu.build()
}

/// Те саме меню для власного заголовка вікна (src/07-frame.js).
pub fn spec() -> Value {
    let list = |items: &[Item]| -> Vec<Value> {
        items.iter().map(|(name, keys, id)| if name.is_empty() { Value::Null } else { json!({ "label": name, "keys": keys, "id": id }) }).collect()
    };
    let mut recents: Vec<Value> = recent()
        .into_iter()
        .map(|(path, mode)| {
            let name = Path::new(&path).file_name().unwrap_or(path.as_ref()).to_string_lossy().into_owned();
            json!({ "label": name, "hint": path, "id": format!("{RECENT}{mode}:{path}") })
        })
        .collect();
    if recents.is_empty() {
        recents.push(json!({ "label": "Порожньо", "id": "", "disabled": true }));
    } else {
        recents.extend([Value::Null, json!({ "label": "Очистити список", "id": "clear-recent" })]);
    }
    let mut file = list(FILE_1);
    file.push(json!({ "label": "Відкрити недавнє", "items": recents }));
    file.extend(list(FILE_2));
    // У системному меню ці чотири виконує сама ОС, тут — інтерфейс.
    let mut edit = list(&[
        ("Вирізати", "Ctrl+X", "edit-cut"),
        ("Копіювати", "Ctrl+C", "edit-copy"),
        ("Вставити", "Ctrl+V", "edit-paste"),
        ("Виділити все", "Ctrl+A", "edit-select-all"),
    ]);
    edit.extend(list(EDIT));
    let mut menus = vec![json!({ "title": "Файл", "items": file }), json!({ "title": "Редагування", "items": edit })];
    menus.extend(REST.iter().map(|(title, items)| json!({ "title": title, "items": list(items) })));
    menus.into()
}

pub fn install(app: &AppHandle) -> tauri::Result<()> {
    if crate::CUSTOM_FRAME {
        return Ok(());
    }
    app.set_menu(build(app)?).map(|_| ())
}

pub fn on_event(app: &AppHandle, id: &str) {
    let Some(window) = app.get_webview_window("main") else { return };
    let _ = match id.strip_prefix(RECENT).and_then(|r| r.split_once(':')) {
        Some((mode, path)) => window.emit("menu:open-recent", json!({ "mode": mode, "path": path })),
        None => window.emit("menu:action", id),
    };
}
