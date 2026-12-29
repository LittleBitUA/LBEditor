//! Звірка зі старими JS-воркерами: JSON-запит на stdin → JSON-відповідь.
//! Запускається з test/parity.test.js.
use lb_core::*;
use serde_json::{from_value, json, Value};
use std::io::Read;
use std::path::Path;

fn main() {
    let mut raw = String::new();
    std::io::stdin().read_to_string(&mut raw).unwrap();
    let reqs: Vec<Value> = serde_json::from_str(&raw).unwrap();
    let lines = |v: &Value| from_value::<Vec<String>>(v.clone()).unwrap();
    let out: Vec<Value> = reqs
        .iter()
        .map(|r| match r["type"].as_str().unwrap() {
            "stats" => json!(analysis::stats(&from_value::<Vec<Vec<String>>>(r["entries"].clone()).unwrap())),
            "freq" => json!(analysis::frequent(
                &lines(&r["texts"]),
                &lines(&r["keys"]).into_iter().collect(),
                2,
                r["case"].as_bool().unwrap(),
                r["whole"].as_bool().unwrap()
            )),
            "diff" => json!(compare::side_by_side(&lines(&r["a"]), &lines(&r["b"]))),
            "csv" => json!(text::read_text(Path::new(r["path"].as_str().unwrap()), None).unwrap()),
            "migrate" => json!(migrate::migrate(&lines(&r["old"]), &lines(&r["new"]), &lines(&r["ua"]))),
            "nav" => json!(glossary::nav_hints(&from_value::<Vec<glossary::NavEntry>>(r["entries"].clone()).unwrap(), lines(&r["keys"]))),
            "highlight" => {
                let mut h = glossary::Highlighter::default();
                h.set_glossary(lines(&r["keys"]), lines(&r["values"]));
                if let Some(d) = r["dicts"].as_str() {
                    let f = |n: &str| std::fs::read_to_string(format!("{d}/{n}")).unwrap();
                    let t = std::time::Instant::now();
                    h.dict = Some(spellbook::Dictionary::new(&f("uk_UA.aff"), &f("uk_UA.dic")).unwrap());
                    eprintln!("словник: {:?}", t.elapsed());
                }
                json!(lines(&r["texts"]).iter().map(|t| h.run(t, r["dicts"].is_string(), true)).collect::<Vec<_>>())
            }
            t => panic!("{t}"),
        })
        .collect();
    println!("{}", serde_json::to_string(&out).unwrap());
}
