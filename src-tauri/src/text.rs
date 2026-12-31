//! Читання й запис тексту: кодування, CSV і завантаження теки.

use crate::files::write_atomic;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

pub fn decode(buf: &[u8]) -> (String, &'static str) {
    let utf16 = |b: &[u8], f: fn([u8; 2]) -> u16| {
        String::from_utf16_lossy(&b.chunks_exact(2).map(|c| f([c[0], c[1]])).collect::<Vec<_>>())
    };
    if let Some(rest) = buf.strip_prefix(b"\xEF\xBB\xBF") {
        return (String::from_utf8_lossy(rest).into_owned(), "utf-8-bom");
    }
    if let Some(rest) = buf.strip_prefix(b"\xFF\xFE") {
        return (utf16(rest, u16::from_le_bytes), "utf-16le");
    }
    if let Some(rest) = buf.strip_prefix(b"\xFE\xFF") {
        return (utf16(rest, u16::from_be_bytes), "utf-16be");
    }
    match std::str::from_utf8(buf) {
        Ok(s) => (s.to_string(), "utf-8"),
        Err(_) => (buf.iter().map(|&b| b as char).collect(), "latin1"),
    }
}

/// Повертає байти й фактичне кодування. Latin-1 не вміщує кирилиці, тому такий
/// текст записується як UTF-8, а не псується.
pub fn encode(text: &str, enc: &str) -> (Vec<u8>, &'static str) {
    let utf16 = |bom: [u8; 2], f: fn(u16) -> [u8; 2]| {
        bom.into_iter().chain(text.encode_utf16().flat_map(f)).collect::<Vec<u8>>()
    };
    match enc {
        "utf-8-bom" => ([b"\xEF\xBB\xBF", text.as_bytes()].concat(), "utf-8-bom"),
        "utf-16le" => (utf16([0xFF, 0xFE], u16::to_le_bytes), "utf-16le"),
        "utf-16be" => (utf16([0xFE, 0xFF], u16::to_be_bytes), "utf-16be"),
        "latin1" if text.chars().all(|c| (c as u32) < 256) => (text.chars().map(|c| c as u8).collect(), "latin1"),
        _ => (text.as_bytes().to_vec(), "utf-8"),
    }
}

pub fn normalize_eol(s: String) -> String {
    if s.contains('\r') { s.replace("\r\n", "\n").replace('\r', "\n") } else { s }
}

pub fn split_lines(text: &str) -> Vec<String> {
    let mut lines: Vec<String> = text.split('\n').map(str::to_string).collect();
    if lines.last().is_some_and(|l| l.is_empty()) {
        lines.pop();
    }
    lines
}

pub fn parse_csv(text: &str, delim: char) -> Vec<Vec<String>> {
    let (mut rows, mut fields, mut field) = (vec![], vec![], String::new());
    let (mut enclosed, mut start) = (false, true);
    let mut it = text.chars().peekable();
    while let Some(ch) = it.next() {
        if ch == '"' {
            if it.peek() == Some(&'"') {
                if enclosed {
                    field.push('"');
                    it.next();
                } else {
                    enclosed = true;
                    start = false;
                }
            } else if enclosed {
                enclosed = false;
            } else if start {
                enclosed = true;
                start = false;
            } else {
                field.push(ch);
            }
        } else if ch == delim && !enclosed {
            fields.push(std::mem::take(&mut field));
            start = true;
        } else if (ch == '\n' || ch == '\r') && !enclosed {
            if ch == '\r' && it.peek() == Some(&'\n') {
                it.next();
            }
            fields.push(std::mem::take(&mut field));
            rows.push(std::mem::take(&mut fields));
            start = true;
        } else {
            field.push(ch);
            start = false;
        }
    }
    if !field.is_empty() || !fields.is_empty() {
        fields.push(field);
        rows.push(fields);
    }
    rows
}

pub fn detect_delimiter(text: &str) -> char {
    let probe: Vec<&str> = text.split('\n').filter(|l| !crate::jsstr::trim(l).is_empty()).take(10).collect();
    let probe = probe.join("\n");
    let (mut best, mut best_score) = (',', -1.0);
    for (delim, penalty) in [(',', 1.0), (';', 1.0), ('\t', 1.0), ('|', 0.7), (':', 0.7)] {
        let rows = parse_csv(&probe, delim);
        let max = rows.iter().map(Vec::len).max().unwrap_or(0);
        if max < 2 {
            continue;
        }
        let full = rows.iter().filter(|r| r.len() == max).count();
        let score = (full as f64 / rows.len() as f64 * 1000.0 + max as f64) * penalty;
        if score > best_score {
            (best, best_score) = (delim, score);
        }
    }
    best
}

fn quote_field(s: &str, delim: char) -> String {
    if s.contains([delim, '"', '\n', '\r']) { format!("\"{}\"", s.replace('"', "\"\"")) } else { s.to_string() }
}

#[derive(Serialize, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TextFile {
    pub lines: Vec<String>,
    pub encoding: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delimiter: Option<String>,
}

fn is_csv(path: &Path) -> bool {
    matches!(ext_of(path).as_str(), ".csv" | ".tsv")
}

fn ext_of(path: &Path) -> String {
    path.extension().map_or(String::new(), |e| format!(".{}", e.to_string_lossy().to_lowercase()))
}

pub fn read_text(path: &Path, delimiter: Option<&str>) -> Result<TextFile, String> {
    let buf = fs::read(path).map_err(|e| format!("{e}: {}", path.display()))?;
    let (raw, encoding) = decode(&buf);
    let text = normalize_eol(raw);
    if !is_csv(path) {
        return Ok(TextFile { lines: split_lines(&text), encoding, delimiter: None });
    }
    let delim = delimiter
        .filter(|d| d.chars().count() == 1)
        .and_then(|d| d.chars().next())
        .unwrap_or_else(|| if ext_of(path) == ".tsv" { '\t' } else { detect_delimiter(&text) });
    let sep = delim.to_string();
    let lines = parse_csv(&text, delim)
        .iter()
        .map(|r| r.iter().map(|f| quote_field(f, delim)).collect::<Vec<_>>().join(&sep))
        .collect();
    Ok(TextFile { lines, encoding, delimiter: Some(sep) })
}

pub fn write_text(path: &Path, text: &str, encoding: &str) -> Result<&'static str, String> {
    let (bytes, actual) = encode(text, encoding);
    write_atomic(path, &bytes).map_err(|e| format!("{e}: {}", path.display()))?;
    Ok(actual)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LoadDir {
    pub path: PathBuf,
    pub exts: Vec<String>,
    /// Роздільники з налаштувань за розширенням.
    #[serde(default)]
    pub delimiters: HashMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DirFile {
    pub path: String,
    pub rel: String,
    pub spreadsheet: bool,
    #[serde(flatten)]
    pub text: Option<TextFile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Копія, яку зробила сама програма: `назва-РРРР-ММ-ДД-гг-хх-сс.txt`.
fn is_backup_name(path: &Path) -> bool {
    let stem = path.file_stem().unwrap_or_default().to_string_lossy();
    let parts: Vec<&str> = stem.rsplitn(7, '-').collect();
    parts.len() == 7 && parts[..6].iter().zip([2, 2, 2, 2, 2, 4]).all(|(p, n)| p.len() == n && p.bytes().all(|b| b.is_ascii_digit()))
}

fn collect(dir: &Path, exts: &[String], out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for item in fs::read_dir(dir)? {
        let item = item?;
        let path = item.path();
        if item.file_type()?.is_dir() {
            let from = out.len();
            collect(&path, exts, out)?;
            // Власні копії не показуємо як тексти гри, інші файли з теки backup лишаємо
            if item.file_name() == "backup" {
                let found = out.split_off(from);
                out.extend(found.into_iter().filter(|p| p.parent() != Some(path.as_path()) || !is_backup_name(p)));
            }
        } else {
            let name = item.file_name().to_string_lossy().to_lowercase();
            if exts.iter().any(|e| name.ends_with(e.as_str())) {
                out.push(path);
            }
        }
    }
    Ok(())
}

/// Читає теку паралельно. Таблиці Excel лише перелічує: їх розбирає інтерфейс.
pub fn load_dir(req: &LoadDir) -> Result<Vec<DirFile>, String> {
    let mut files = vec![];
    collect(&req.path, &req.exts, &mut files).map_err(|e| e.to_string())?;
    files.sort_by(|a, b| a.as_os_str().cmp(b.as_os_str()));
    Ok(files
        .par_iter()
        .map(|p| {
            let ext = ext_of(p);
            let spreadsheet = matches!(ext.as_str(), ".xlsx" | ".xls" | ".ods");
            let read = (!spreadsheet).then(|| read_text(p, req.delimiters.get(&ext).map(String::as_str)));
            let (text, error) = match read {
                Some(Ok(t)) => (Some(t), None),
                Some(Err(e)) => (None, Some(e)),
                None => (None, None),
            };
            DirFile {
                path: p.to_string_lossy().into_owned(),
                rel: p.strip_prefix(&req.path).unwrap_or(p).to_string_lossy().into_owned(),
                spreadsheet,
                text,
                error,
            }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodings_round_trip() {
        for enc in ["utf-8", "utf-8-bom", "utf-16le", "utf-16be"] {
            let (bytes, actual) = encode("Їжак 🦔\n", enc);
            assert_eq!((actual, decode(&bytes)), (enc, ("Їжак 🦔\n".to_string(), enc)));
        }
        assert_eq!(decode(b"caf\xe9"), ("café".to_string(), "latin1"));
        assert_eq!(encode("café", "latin1").0, b"caf\xe9");
    }

    #[test]
    fn own_backups_are_not_game_texts() {
        let d = std::env::temp_dir().join(format!("lb-backup-{}", std::process::id()));
        fs::create_dir_all(d.join("backup")).unwrap();
        for f in ["a.txt", "backup/a-2026-12-31-10-20-30.txt", "backup/game-1-2.txt"] {
            fs::write(d.join(f), "x").unwrap();
        }
        let names = |path: PathBuf| {
            let req = LoadDir { path, exts: vec![".txt".into()], delimiters: HashMap::new() };
            load_dir(&req).unwrap().into_iter().map(|f| f.rel.replace('\\', "/")).collect::<Vec<_>>()
        };
        assert_eq!(names(d.clone()), ["a.txt", "backup/game-1-2.txt"]);
        assert_eq!(names(d.join("backup")).len(), 2, "саму теку копій можна відкрити");
        fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn cyrillic_in_latin1_file_is_not_destroyed() {
        let (bytes, actual) = encode("Привіт", "latin1");
        assert_eq!((bytes.as_slice(), actual), ("Привіт".as_bytes(), "utf-8"));
    }

    #[test]
    fn invalid_utf8_far_into_the_file_is_detected() {
        let mut buf = vec![b'a'; 300 * 1024];
        buf.push(0xe9);
        assert_eq!(decode(&buf).1, "latin1");
    }

    #[test]
    fn csv_handles_multiline_and_quotes() {
        assert_eq!(parse_csv("a,\"b\n\"\"c\"\"\"\nd,e", ','), vec![vec!["a", "b\n\"c\""], vec!["d", "e"]]);
        assert_eq!(detect_delimiter("a;b;c\nd;e;f"), ';');
    }
}
