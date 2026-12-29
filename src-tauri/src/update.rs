//! Оновлення портативної версії з GitHub Releases.

use lb_core::version::is_newer;
use serde_json::{json, Value};
use std::fs;
use std::io;
use std::path::PathBuf;
use std::time::Duration;

const REPO: &str = "LittleBitUA/LBEditor";
// Не "LB.Editor.exe": портативні версії 1.x, знайшовши таку назву, замінюють свою
// тимчасову копію замість програми й більше не запускаються. Без неї вони ведуть на сторінку релізу.
const ASSET: &str = "LB.Editor-Portable.exe";

fn agent() -> ureq::Agent {
    ureq::AgentBuilder::new().user_agent("LB-Editor-Updater").timeout_connect(Duration::from_secs(15)).build()
}

pub fn check() -> Result<Value, String> {
    let url = format!("https://api.github.com/repos/{REPO}/releases/latest");
    let data: Value =
        agent().get(&url).timeout(Duration::from_secs(30)).call().map_err(|e| e.to_string())?.into_json().map_err(|e| e.to_string())?;
    let tag = data["tag_name"].as_str().unwrap_or_default();
    let current = env!("CARGO_PKG_VERSION");
    let asset = data["assets"].as_array().into_iter().flatten().find(|a| a["name"] == ASSET);
    Ok(json!({
        "ok": true,
        "current": current,
        "latest": tag.trim_start_matches(['v', 'V']),
        "hasUpdate": is_newer(tag, current),
        "assetUrl": asset.map(|a| &a["browser_download_url"]),
        "assetSize": asset.map_or(json!(0), |a| a["size"].clone()),
        "releaseUrl": data["html_url"],
        "releaseNotes": data["body"].as_str().unwrap_or_default(),
        "publishedAt": data["published_at"],
    }))
}

fn sibling(ext: &str) -> Result<PathBuf, String> {
    Ok(std::env::current_exe().map_err(|e| e.to_string())?.with_extension(ext))
}

/// Windows дозволяє перейменувати запущений .exe, тож новий файл стає на його
/// місце без допоміжних скриптів, а за помилки старий повертається назад.
pub fn install(url: &str) -> Result<(), String> {
    if crate::paths::portable_dir().is_none() {
        return Err("Автооновлення доступне лише для портативної версії. Завантажте інсталятор вручну.".into());
    }
    if !url.starts_with(&format!("https://github.com/{REPO}/releases/download/")) {
        return Err("Неочікувана адреса оновлення.".into());
    }
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let (new, old) = (sibling("new")?, sibling("old")?);
    let res = agent().get(url).call().map_err(|e| e.to_string())?;
    let expected: Option<u64> = res.header("Content-Length").and_then(|v| v.parse().ok());
    let result = (|| {
        let mut file = fs::File::create(&new)?;
        let size = io::copy(&mut res.into_reader(), &mut file)?;
        file.sync_all()?;
        if size == 0 || expected.is_some_and(|e| e != size) {
            return Err(io::Error::other("файл завантажено не повністю"));
        }
        let _ = fs::remove_file(&old);
        fs::rename(&exe, &old)?;
        fs::rename(&new, &exe).inspect_err(|_| {
            let _ = fs::rename(&old, &exe);
        })
    })();
    if let Err(e) = result {
        let _ = fs::remove_file(&new);
        return Err(e.to_string());
    }
    std::process::Command::new(&exe).spawn().map(|_| ()).map_err(|e| e.to_string())
}

pub fn cleanup() {
    if crate::paths::portable_dir().is_some() {
        if let Ok(old) = sibling("old") {
            let _ = fs::remove_file(old);
        }
    }
}
