#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
//! Оболонка LB Editor: вікно, меню, діалоги й команди для інтерфейсу.

mod menu;
mod paths;
mod update;

use lb_core::{analysis, compare, files, glossary, migrate, terms, text};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::RwLock;
use tauri::http::{header, Response};
use tauri::{AppHandle, Emitter, Manager, RunEvent, State, WebviewWindow, WindowEvent};
use tauri_plugin_dialog::{DialogExt, FilePath};
use tauri_plugin_opener::OpenerExt;

#[derive(Default)]
struct Shared {
    highlighter: RwLock<glossary::Highlighter>,
    /// Інтерфейс готовий сам запитати про незбережені зміни.
    ui_ready: AtomicBool,
    native_glass: AtomicBool,
}

type Res<T> = Result<T, String>;

/// Важка робота виконується поза головним потоком і потоками async-рушія.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> Res<T> {
    tauri::async_runtime::spawn_blocking(f).await.map_err(|e| e.to_string())
}

// ── Файли ────────────────────────────────────────────────────

#[tauri::command]
async fn read_text(path: PathBuf, delimiter: Option<String>) -> Res<text::TextFile> {
    blocking(move || text::read_text(&path, delimiter.as_deref())).await?
}

#[tauri::command]
async fn restore_file(from: PathBuf, to: PathBuf, keep: PathBuf) -> Res<()> {
    blocking(move || files::restore(&from, &to, &keep)).await?.map_err(|e| e.to_string())
}

#[tauri::command]
async fn read_raw(path: PathBuf) -> Res<String> {
    let data = blocking(move || std::fs::read(path)).await?.map_err(|e| e.to_string())?;
    Ok(String::from_utf8_lossy(&data).into_owned())
}

#[tauri::command]
async fn write_text(path: PathBuf, text: String, encoding: Option<String>) -> Res<&'static str> {
    blocking(move || text::write_text(&path, &text, encoding.as_deref().unwrap_or("utf-8"))).await?
}

#[tauri::command]
async fn read_bytes(path: PathBuf) -> Res<tauri::ipc::Response> {
    let data = blocking(move || std::fs::read(path)).await?.map_err(|e| e.to_string())?;
    Ok(tauri::ipc::Response::new(data))
}

/// Тіло запиту — самі байти; шлях передається в заголовку, закодований як URI.
#[tauri::command]
async fn write_bytes(request: tauri::ipc::Request<'_>) -> Res<()> {
    let tauri::ipc::InvokeBody::Raw(data) = request.body() else { return Err("очікувались байти".into()) };
    let data = data.clone();
    let raw = request.headers().get("x-path").ok_or("немає шляху")?.to_str().map_err(|e| e.to_string())?;
    let path = percent_encoding::percent_decode_str(raw).decode_utf8().map_err(|e| e.to_string())?.into_owned();
    blocking(move || files::write_atomic(path.as_ref(), &data)).await?.map_err(|e| e.to_string())
}

#[tauri::command]
async fn exists_batch(paths: Vec<String>) -> Res<std::collections::HashMap<String, bool>> {
    blocking(move || paths.into_iter().map(|p| (p.clone(), PathBuf::from(p).exists())).collect()).await
}

#[tauri::command]
async fn merge_json(path: PathBuf, key: String, value: Value) -> Res<()> {
    blocking(move || files::merge_json(&path, &key, value)).await?
}

#[tauri::command]
async fn load_dir(req: text::LoadDir) -> Res<Vec<text::DirFile>> {
    blocking(move || text::load_dir(&req)).await?
}

// ── Аналіз ───────────────────────────────────────────────────

#[tauri::command]
async fn calc_stats(entries: Vec<Vec<String>>) -> Res<analysis::Stats> {
    blocking(move || analysis::stats(&entries)).await
}

#[tauri::command]
async fn scan_freq(
    texts: Vec<String>,
    glossary: HashSet<String>,
    min_count: usize,
    case_sensitive: bool,
    whole_line: bool,
) -> Res<Vec<analysis::Freq>> {
    blocking(move || analysis::frequent(&texts, &glossary, min_count, case_sensitive, whole_line)).await
}

#[tauri::command]
async fn analyze_translation(pairs: Vec<(String, String)>, min_count: usize) -> Res<terms::Report> {
    blocking(move || terms::analyze(pairs, min_count)).await
}

#[tauri::command]
async fn nav_hints(entries: Vec<glossary::NavEntry>, keys: Vec<String>) -> Res<Vec<glossary::Hint>> {
    blocking(move || glossary::nav_hints(&entries, keys)).await
}

#[tauri::command]
async fn diff_lines(a: Vec<String>, b: Vec<String>) -> Res<Vec<compare::Row>> {
    blocking(move || compare::side_by_side(&a, &b)).await
}

#[tauri::command]
async fn migrate_file(old: PathBuf, new: PathBuf, ua: PathBuf) -> Res<migrate::Migrated> {
    blocking(move || migrate::migrate_files(&old, &new, &ua)).await?
}

#[tauri::command]
async fn migrate_dir(old: PathBuf, new: PathBuf, ua: PathBuf, names: Vec<String>) -> Res<migrate::DirResult> {
    blocking(move || migrate::migrate_dir(&old, &new, &ua, &names)).await?
}

#[tauri::command]
async fn set_glossary(app: AppHandle, keys: Vec<String>, values: Vec<String>) -> Res<()> {
    blocking(move || app.state::<Shared>().highlighter.write().unwrap().set_glossary(keys, values)).await
}

#[tauri::command]
async fn load_dictionary(app: AppHandle) -> Res<()> {
    blocking(move || {
        let dict = paths::dictionary()?;
        app.state::<Shared>().highlighter.write().unwrap().dict = Some(dict);
        Ok(())
    })
    .await?
}

#[tauri::command]
async fn highlight(app: AppHandle, text: String, spell: bool, gloss: bool) -> Res<glossary::Highlights> {
    blocking(move || app.state::<Shared>().highlighter.read().unwrap().run(&text, spell, gloss)).await
}

// ── Вікно й система ──────────────────────────────────────────

type Filters = &'static [(&'static str, &'static [&'static str])];

#[tauri::command]
async fn dialog(window: WebviewWindow, kind: String, default_path: Option<String>) -> Res<Option<String>> {
    const ALL: (&str, &[&str]) = ("Усі файли", &["*"]);
    const TXT: (&str, &[&str]) = ("Текст", &["txt"]);
    const PROJECT: (&str, &[&str]) = ("Проєкт LB", &["lbproj"]);
    let (title, save, filters): (&str, bool, Filters) = match kind.as_str() {
        "open-file" => (
            "Відкрити файл",
            false,
            &[
                ("Підтримувані", &["json", "txt", "int", "csv", "tsv", "srt", "xlsx", "xls", "ods"]),
                ("JSON", &["json"]),
                ("Текст і CSV", &["txt", "int", "csv", "tsv"]),
                ("Субтитри", &["srt"]),
                ("Excel", &["xlsx", "xls", "ods"]),
                ALL,
            ],
        ),
        "open-folder" => ("Оберіть теку", false, &[]),
        "open-txt" => ("Оберіть текстовий файл", false, &[TXT, ALL]),
        "open-project" => ("Відкрити проєкт", false, &[PROJECT, ALL]),
        "open-ts" => ("Оберіть файл games.ts", false, &[("TypeScript", &["ts"]), ALL]),
        "save-file" => ("Зберегти як...", true, &[("JSON", &["json"]), ALL]),
        "save-txt" => ("Експорт", true, &[TXT]),
        "save-project" => ("Зберегти проєкт", true, &[PROJECT]),
        _ => return Err(format!("невідомий діалог {kind}")),
    };
    let mut d = window.dialog().file().set_parent(&window).set_title(title);
    // «Зберегти як…» спершу пропонує розширення самого файлу, інакше до .xlsx допишеться .json
    let own = default_path.as_ref().and_then(|p| PathBuf::from(p).extension().map(|e| e.to_string_lossy().to_lowercase()));
    if let Some(ext) = own.filter(|e| kind == "save-file" && e != "json") {
        d = d.add_filter(ext.to_uppercase(), &[&ext]);
    }
    for (name, exts) in filters {
        d = d.add_filter(*name, exts);
    }
    if let Some(p) = default_path.filter(|p| !p.is_empty()).map(PathBuf::from) {
        if let Some(name) = p.file_name() {
            d = d.set_file_name(name.to_string_lossy());
        }
        if let Some(dir) = p.parent().filter(|d| d.is_dir()) {
            d = d.set_directory(dir);
        }
    }
    let picked: Option<FilePath> = blocking(move || {
        if save {
            d.blocking_save_file()
        } else if kind == "open-folder" {
            d.blocking_pick_folder()
        } else {
            d.blocking_pick_file()
        }
    })
    .await?;
    picked.map(|p| p.into_path().map(|p| p.to_string_lossy().into_owned()).map_err(|e| e.to_string())).transpose()
}

#[tauri::command]
fn set_title(window: WebviewWindow, title: String) -> Res<()> {
    window.set_title(&title).map_err(|e| e.to_string())
}

#[tauri::command]
fn set_background(window: WebviewWindow, color: String) -> Res<()> {
    let color: tauri::window::Color = color.parse().map_err(|_| format!("не колір: {color}"))?;
    window.set_background_color(Some(color)).map_err(|e| e.to_string())
}

/// Чи лежить під вікном системне скло (macOS 26+).
#[tauri::command]
fn native_glass(shared: State<Shared>) -> bool {
    shared.native_glass.load(Ordering::Relaxed)
}

#[cfg(target_os = "macos")]
fn install_glass(app: &tauri::App) {
    use window_vibrancy::{apply_liquid_glass, LiquidGlassOptions};
    let Some(window) = app.get_webview_window("main") else { return };
    // На старіших macOS повертає помилку — тоді фон малює сам інтерфейс.
    let on = apply_liquid_glass(&window, LiquidGlassOptions::default()).is_ok();
    app.state::<Shared>().native_glass.store(on, Ordering::Relaxed);
}

#[tauri::command]
fn ui_ready(shared: State<Shared>, window: WebviewWindow) {
    shared.ui_ready.store(true, Ordering::Relaxed);
    // Наскрізні тести (test/e2e.js) — лише в налагоджувальній збірці.
    #[cfg(debug_assertions)]
    if let Some(script) = std::env::var_os("LB_TEST_SCRIPT").and_then(|p| std::fs::read_to_string(p).ok()) {
        let _ = window.eval(script);
    }
    #[cfg(not(debug_assertions))]
    let _ = window;
}

#[tauri::command]
fn menu_spec() -> serde_json::Value {
    menu::spec()
}

#[tauri::command]
fn menu_click(app: AppHandle, id: String) {
    menu::on_event(&app, &id);
}

#[tauri::command]
fn refresh_recent(app: AppHandle) -> Res<()> {
    menu::install(&app).map_err(|e| e.to_string())
}

#[tauri::command]
fn quit(app: AppHandle) {
    app.exit(0);
}

#[tauri::command]
fn reveal(app: AppHandle, path: String) -> Res<()> {
    app.opener().reveal_item_in_dir(path).map_err(|e| e.to_string())
}

#[tauri::command]
fn open_external(app: AppHandle, url: String) -> Res<()> {
    if !url.starts_with("https://") && !url.starts_with("http://") {
        return Err("дозволено лише http(s)".into());
    }
    app.opener().open_url(url, None::<&str>).map_err(|e| e.to_string())
}

#[tauri::command]
async fn check_update() -> Res<Value> {
    Ok(blocking(update::check).await?.unwrap_or_else(|e| json!({ "ok": false, "error": e })))
}

#[tauri::command]
async fn install_update(app: AppHandle, url: String) -> Res<Value> {
    Ok(match blocking(move || update::install(&url)).await? {
        Ok(()) => {
            app.exit(0);
            json!({ "ok": true })
        }
        Err(e) => json!({ "ok": false, "error": e }),
    })
}

/// `lb://localhost/fs` — синхронний міст для дрібних файлових операцій.
fn bridge(body: &[u8]) -> Response<Vec<u8>> {
    let result = serde_json::from_slice(body).map_err(|e| e.to_string()).and_then(|req: Value| match req["op"].as_str() {
        Some("env") => Ok(paths::env()),
        _ => files::dispatch(&req),
    });
    let (status, value) = match result {
        Ok(v) => (200, v),
        Err(e) => (400, json!(e)),
    };
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
        .header(header::ACCESS_CONTROL_ALLOW_ORIGIN, if cfg!(windows) { "http://tauri.localhost" } else { "tauri://localhost" })
        .body(value.to_string().into_bytes())
        .unwrap()
}

/// Заголовок і меню малює інтерфейс (на Windows системні білі й чужі темі).
pub const CUSTOM_FRAME: bool = cfg!(windows);

fn main() {
    paths::prepare();
    update::cleanup();
    let app = tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        .manage(Shared::default())
        .register_asynchronous_uri_scheme_protocol("lb", |_, req, res| {
            std::thread::spawn(move || res.respond(bridge(req.body())));
        })
        .on_menu_event(|app, event| menu::on_event(app, event.id().as_ref()))
        .on_window_event(|window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                if window.state::<Shared>().ui_ready.load(Ordering::Relaxed) {
                    api.prevent_close();
                    let _ = window.emit("app:before-quit", ());
                }
            }
        })
        .invoke_handler(tauri::generate_handler![
            exists_batch, read_raw, restore_file, set_title, read_text, write_text, read_bytes, write_bytes, merge_json, load_dir, calc_stats, scan_freq, analyze_translation, nav_hints,
            diff_lines, migrate_file, migrate_dir, set_glossary, load_dictionary, highlight, dialog, set_background,
            native_glass, ui_ready, menu_spec, menu_click, refresh_recent, quit, reveal, open_external, check_update, install_update
        ])
        .setup(|app| {
            #[cfg(target_os = "macos")]
            install_glass(app);
            Ok(menu::install(app.handle())?)
        })
        .build(tauri::generate_context!())
        .expect("не вдалося запустити LB Editor");

    app.run(|app, event| {
        // Cmd+Q з Dock тощо: код відсутній, коли вихід ініціювали не ми.
        if let RunEvent::ExitRequested { api, code: None, .. } = event {
            if app.state::<Shared>().ui_ready.load(Ordering::Relaxed) && !app.webview_windows().is_empty() {
                api.prevent_exit();
                let _ = app.emit("app:before-quit", ());
            }
        }
    });
}
