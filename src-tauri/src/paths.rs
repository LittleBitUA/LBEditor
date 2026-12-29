//! Де лежать дані користувача, глосарій і словник.

use serde_json::{json, Value};
use std::fs;
use std::path::PathBuf;
use std::sync::OnceLock;

const GLOSSARY: &str = include_str!("../../editor_glossary.json");
const AFF: &str = include_str!("../../dicts/uk_UA.aff");
const DIC: &str = include_str!("../../dicts/uk_UA.dic");

/// Портативна версія — це .exe без деінсталятора поруч.
pub fn portable_dir() -> Option<PathBuf> {
    if !cfg!(windows) || cfg!(debug_assertions) {
        return None;
    }
    let dir = std::env::current_exe().ok()?.parent()?.to_path_buf();
    (!dir.join("uninstall.exe").exists()).then_some(dir)
}

pub fn data_dir() -> &'static PathBuf {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        if let Some(d) = std::env::var_os("LB_DATA_DIR") {
            return d.into();
        }
        portable_dir().or_else(|| dirs::config_dir().map(|d| d.join("LB Editor"))).unwrap_or_else(|| ".".into())
    })
}

/// Створює теку даних, переносить файли версії 1.x і кладе типовий глосарій.
pub fn prepare() {
    let dir = data_dir();
    let _ = fs::create_dir_all(dir);
    if std::env::var_os("LB_DATA_DIR").is_none() && portable_dir().is_none() {
        if let Some(old) = dirs::config_dir().map(|d| d.join("lb-tool")) {
            for name in ["settings", "sessions", "sessions.bak", "glossary", "tags", "bookmarks", "history", "recovery"] {
                let file = format!("editor_{name}.json");
                if !dir.join(&file).exists() {
                    let _ = fs::copy(old.join(&file), dir.join(&file));
                }
            }
        }
    }
    let glossary = dir.join("editor_glossary.json");
    if !glossary.exists() {
        let _ = fs::write(glossary, GLOSSARY);
    }
}

pub fn dictionary() -> Result<spellbook::Dictionary, String> {
    spellbook::Dictionary::new(AFF, DIC).map_err(|e| e.to_string())
}

pub fn env() -> Value {
    let args: Vec<String> = std::env::args().skip(1).collect();
    json!({
        "dataDir": data_dir(),
        "args": args,
        "cwd": std::env::current_dir().unwrap_or_default(),
        "windows": cfg!(windows),
        "customFrame": crate::CUSTOM_FRAME,
        "isPackaged": !cfg!(debug_assertions),
        "isPortable": portable_dir().is_some(),
        "version": env!("CARGO_PKG_VERSION"),
    })
}
