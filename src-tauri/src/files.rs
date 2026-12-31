//! Файлові операції, спільні для синхронного мосту й команд.

use serde_json::{json, Map, Value};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::{fs, io};

/// Записи серіалізовано: «прочитати-змінити-записати» не може перетнутися
/// з іншим записом того самого файлу.
static WRITE_LOCK: Mutex<()> = Mutex::new(());
static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Атомарний запис: після збою лишається або старий вміст, або новий.
fn write_atomic_unlocked(path: &Path, data: &[u8]) -> io::Result<()> {
    // Перейменування замінило б саме посилання, а не файл, на який воно веде.
    let target = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mut name = target.file_name().ok_or(io::ErrorKind::InvalidInput)?.to_os_string();
    name.push(format!(".{}-{}.tmp", std::process::id(), TMP_COUNTER.fetch_add(1, Ordering::Relaxed)));
    let tmp = target.with_file_name(name);
    let result = (|| {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
        drop(f);
        if let Ok(meta) = fs::metadata(&target) {
            let _ = fs::set_permissions(&tmp, meta.permissions());
        }
        fs::rename(&tmp, &target)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

pub fn write_atomic(path: &Path, data: &[u8]) -> io::Result<()> {
    let _guard = WRITE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    write_atomic_unlocked(path, data)
}

/// Повертає файл із копії. Теперішній вміст спершу лягає в `keep`; не вдалося — файл не чіпаємо.
pub fn restore(from: &Path, to: &Path, keep: &Path) -> io::Result<()> {
    let data = fs::read(from)?;
    match fs::read(to) {
        Ok(current) => {
            if let Some(dir) = keep.parent() {
                fs::create_dir_all(dir)?;
            }
            write_atomic(keep, &current)?;
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    write_atomic(to, &data)
}

/// Оновлює один ключ у JSON-об'єкті на диску. Пошкоджений файл не затирається,
/// а відкладається поруч із суфіксом `.corrupt`.
pub fn merge_json(path: &Path, key: &str, value: Value) -> Result<(), String> {
    let _guard = WRITE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut all = match fs::read(path) {
        Ok(raw) => match serde_json::from_slice::<Map<String, Value>>(&raw) {
            Ok(map) => map,
            Err(_) => {
                if !raw.is_empty() {
                    let mut name = path.as_os_str().to_os_string();
                    name.push(".corrupt");
                    fs::copy(path, PathBuf::from(name)).map_err(|e| e.to_string())?;
                }
                Map::new()
            }
        },
        Err(e) if e.kind() == io::ErrorKind::NotFound => Map::new(),
        Err(e) => return Err(e.to_string()),
    };
    all.insert(key.to_string(), value);
    let data = serde_json::to_vec_pretty(&all).map_err(|e| e.to_string())?;
    write_atomic_unlocked(path, &data).map_err(|e| e.to_string())
}

/// Дрібні синхронні операції інтерфейсу (`fs.existsSync` тощо).
pub fn dispatch(req: &Value) -> Result<Value, String> {
    let str_of = |k: &str| req[k].as_str().ok_or_else(|| format!("немає поля {k}"));
    let path = PathBuf::from(str_of("path")?);
    let err = |e: io::Error| format!("{e}: {}", path.display());
    match str_of("op")? {
        "exists" => Ok(json!(path.exists())),
        "stat" => {
            let m = fs::metadata(&path).map_err(err)?;
            let mtime = m
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or(0.0, |d| d.as_secs_f64() * 1000.0);
            Ok(json!({ "isDir": m.is_dir(), "size": m.len(), "mtimeMs": mtime }))
        }
        "read" => Ok(json!(String::from_utf8_lossy(&fs::read(&path).map_err(err)?))),
        "write" => write_atomic(&path, str_of("data")?.as_bytes()).map(|_| Value::Null).map_err(err),
        "append" => {
            let mut f = fs::OpenOptions::new().create(true).append(true).open(&path).map_err(err)?;
            f.write_all(str_of("data")?.as_bytes()).map(|_| Value::Null).map_err(err)
        }
        "mkdir" => fs::create_dir_all(&path).map(|_| Value::Null).map_err(err),
        "readdir" => {
            let mut names = vec![];
            for item in fs::read_dir(&path).map_err(err)? {
                names.push(item.map_err(err)?.file_name().to_string_lossy().into_owned());
            }
            names.sort();
            Ok(json!(names))
        }
        "unlink" => fs::remove_file(&path).map(|_| Value::Null).map_err(err),
        "copy" => fs::copy(&path, str_of("to")?).map(|_| Value::Null).map_err(err),
        op => Err(format!("невідома операція {op}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("lb-files-{}-{name}", std::process::id()));
        fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn atomic_write_replaces_and_leaves_no_temp() {
        let d = dir("atomic");
        let f = d.join("a.json");
        write_atomic(&f, b"1").unwrap();
        write_atomic(&f, b"2").unwrap();
        assert_eq!(fs::read(&f).unwrap(), b"2");
        assert_eq!(fs::read_dir(&d).unwrap().count(), 1);
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn restore_keeps_the_replaced_file() {
        let d = dir("restore");
        let (f, copy, keep) = (d.join("a.txt"), d.join("old.txt"), d.join("backup/new.txt"));
        fs::write(&f, "new").unwrap();
        assert!(restore(&copy, &f, &keep).is_err() && fs::read(&f).unwrap() == b"new", "без копії файл цілий");
        fs::write(&copy, "old").unwrap();
        restore(&copy, &f, &keep).unwrap();
        assert_eq!((fs::read(&f).unwrap(), fs::read(&keep).unwrap()), (b"old".to_vec(), b"new".to_vec()));
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn merge_keeps_other_keys_and_saves_corrupt_copy() {
        let d = dir("merge");
        let f = d.join("t.json");
        merge_json(&f, "a", json!(1)).unwrap();
        merge_json(&f, "b", json!({"x": 2})).unwrap();
        let v: Value = serde_json::from_slice(&fs::read(&f).unwrap()).unwrap();
        assert_eq!(v, json!({"a": 1, "b": {"x": 2}}));
        fs::write(&f, b"{oops").unwrap();
        merge_json(&f, "c", json!(3)).unwrap();
        assert_eq!(fs::read(d.join("t.json.corrupt")).unwrap(), b"{oops");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn merges_from_many_threads_lose_nothing() {
        let d = dir("threads");
        let f = d.join("t.json");
        std::thread::scope(|s| {
            for i in 0..16 {
                let f = &f;
                s.spawn(move || merge_json(f, &i.to_string(), json!(i)).unwrap());
            }
        });
        let v: Map<String, Value> = serde_json::from_slice(&fs::read(&f).unwrap()).unwrap();
        assert_eq!(v.len(), 16);
        fs::remove_dir_all(d).unwrap();
    }
}
