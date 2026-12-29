//! Перенесення перекладу зі старої версії тексту на нову за збігом рядків.

use crate::text::{normalize_eol, split_lines};
use rayon::prelude::*;
use serde::Serialize;
use std::collections::{HashMap, VecDeque};
use std::path::Path;

#[derive(Serialize)]
pub struct Line {
    pub text: String,
    pub matched: bool,
}

#[derive(Serialize)]
pub struct Migrated {
    pub result: Vec<Line>,
    pub matched: usize,
    pub unmatched: usize,
    pub total: usize,
}

pub fn migrate(old: &[String], new: &[String], ua: &[String]) -> Migrated {
    let mut at: HashMap<&str, VecDeque<usize>> = HashMap::new();
    for (i, l) in old.iter().enumerate() {
        at.entry(l).or_default().push_back(i);
    }
    let result: Vec<Line> = new
        .iter()
        .map(|l| match at.get_mut(l.as_str()).and_then(VecDeque::pop_front) {
            Some(i) => Line { text: ua.get(i).unwrap_or(l).clone(), matched: true },
            None => Line { text: l.clone(), matched: false },
        })
        .collect();
    let matched = result.iter().filter(|l| l.matched).count();
    Migrated { matched, unmatched: new.len() - matched, total: new.len(), result }
}

fn read(path: &Path) -> Result<Vec<String>, String> {
    let raw = std::fs::read(path).map_err(|e| format!("{e}: {}", path.display()))?;
    Ok(split_lines(&normalize_eol(String::from_utf8_lossy(&raw).into_owned())))
}

pub fn migrate_files(old: &Path, new: &Path, ua: &Path) -> Result<Migrated, String> {
    Ok(migrate(&read(old)?, &read(new)?, &read(ua)?))
}

#[derive(Serialize)]
pub struct FileResult {
    pub filename: String,
    pub status: &'static str,
    #[serde(flatten)]
    pub data: Migrated,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DirResult {
    pub results: Vec<FileResult>,
    pub total_matched: usize,
    pub total_unmatched: usize,
    pub total_lines: usize,
}

pub fn migrate_dir(old: &Path, new: &Path, ua: &Path, names: &[String]) -> Result<DirResult, String> {
    let results = names
        .par_iter()
        .map(|name| {
            let lines = read(&new.join(name))?;
            let (o, u) = (old.join(name), ua.join(name));
            let (status, data) = if o.exists() && u.exists() {
                ("migrated", migrate(&read(&o)?, &lines, &read(&u)?))
            } else {
                ("new", migrate(&[], &lines, &[]))
            };
            Ok(FileResult { filename: name.clone(), status, data })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let sum = |f: fn(&Migrated) -> usize| results.iter().map(|r| f(&r.data)).sum();
    Ok(DirResult {
        total_matched: sum(|m| m.matched),
        total_unmatched: sum(|m| m.unmatched),
        total_lines: sum(|m| m.total),
        results,
    })
}
