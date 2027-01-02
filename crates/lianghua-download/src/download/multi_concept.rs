use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::time::Duration;

use lianghua_data::data::{load_stock_list, load_ths_concepts_list, multi_concepts_path};
use lianghua_provider::crawler::{
    cls_concept::{fetch_cls_all_concept_stocks_parallel, fetch_cls_concept_plates},
    eastmoney_concept::{fetch_em_all_concept_stocks_parallel, fetch_em_concept_plates},
};
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConceptSource {
    Ths,
    Cls,
    EastMoney,
}

impl ConceptSource {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "ths" => Ok(Self::Ths),
            "cls" => Ok(Self::Cls),
            "eastmoney" | "em" => Ok(Self::EastMoney),
            other => Err(format!("不支持的概念来源: {other}（可选 ths / cls / eastmoney）")),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Ths => "ths",
            Self::Cls => "cls",
            Self::EastMoney => "eastmoney",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct MultiConceptRow {
    pub source: String,
    pub ts_code: String,
    pub name: String,
    pub concept: String,
    pub core_concept: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SingleSourceConceptSyncSummary {
    pub source: String,
    pub output_path: String,
    pub plates_total: usize,
    pub plates_failed: usize,
    pub stock_list_total: usize,
    pub non_empty_rows: usize,
    pub skipped_empty_count: usize,
    pub total_csv_rows: usize,
}

fn escape_csv_field(field: &str) -> String {
    if field.contains(',') || field.contains('"') || field.contains('\n') || field.contains('\r') {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_string()
    }
}

fn parse_csv_line(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut chars = line.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '"' if in_quotes => {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    current.push('"');
                } else {
                    in_quotes = false;
                }
            }
            '"' if !in_quotes && current.is_empty() => {
                in_quotes = true;
            }
            ',' if !in_quotes => {
                fields.push(std::mem::take(&mut current));
            }
            _ => current.push(ch),
        }
    }
    fields.push(current);
    fields
}

fn load_existing_multi_concepts(
    source_dir: &str,
) -> BTreeMap<(String, String), MultiConceptRow> {
    let mut out = BTreeMap::new();
    let path = multi_concepts_path(source_dir);
    let Ok(file) = File::open(&path) else {
        return out;
    };
    let reader = BufReader::new(file);
    for (idx, line_res) in reader.lines().enumerate() {
        let Ok(line) = line_res else {
            continue;
        };
        if idx == 0 || line.trim().is_empty() {
            continue;
        }
        let cols = parse_csv_line(&line);
        let Some(source) = cols.first().map(|s| s.trim()).filter(|s| !s.is_empty()) else {
            continue;
        };
        let Some(ts_code) = cols.get(1).map(|s| s.trim()).filter(|s| !s.is_empty()) else {
            continue;
        };
        let name = cols.get(2).map(|s| s.trim()).unwrap_or("").to_string();
        let concept = cols.get(3).map(|s| s.trim()).unwrap_or("").to_string();
        let core_concept = cols.get(4).map(|s| s.trim()).unwrap_or("").to_string();
        if concept.is_empty() {
            continue;
        }
        out.insert(
            (source.to_string(), ts_code.to_string()),
            MultiConceptRow {
                source: source.to_string(),
                ts_code: ts_code.to_string(),
                name,
                concept,
                core_concept,
            },
        );
    }
    out
}

fn write_multi_concepts_csv(
    source_dir: &str,
    rows: &BTreeMap<(String, String), MultiConceptRow>,
) -> Result<String, String> {
    let target = multi_concepts_path(source_dir);
    let tmp = target.with_extension("csv.tmp");
    let file = File::create(&tmp).map_err(|e| format!("创建临时概念文件失败: {e}"))?;
    let mut writer = BufWriter::new(file);

    writeln!(writer, "source,ts_code,name,concept,core_concept")
        .map_err(|e| format!("写入表头失败: {e}"))?;
    for row in rows.values() {
        if row.concept.trim().is_empty() {
            continue;
        }
        writeln!(
            writer,
            "{},{},{},{},{}",
            escape_csv_field(&row.source),
            escape_csv_field(&row.ts_code),
            escape_csv_field(&row.name),
            escape_csv_field(&row.concept),
            escape_csv_field(&row.core_concept),
        )
        .map_err(|e| format!("写入概念行失败: {e}"))?;
    }
    writer.flush().map_err(|e| format!("刷新概念文件失败: {e}"))?;
    drop(writer);

    // 若旧文件存在且内容有变动，按策略备份同款模式打上时间戳快照备份到 concept_backups/
    if target.is_file() {
        let old_bytes = fs::read(&target).ok();
        let new_bytes = fs::read(&tmp).ok();
        if let (Some(old_b), Some(new_b)) = (old_bytes, new_bytes) {
            if old_b == new_b {
                let _ = fs::remove_file(&tmp);
                return Ok(target.to_string_lossy().into_owned());
            }
            let backup_dir = std::path::Path::new(source_dir).join("concept_backups");
            if fs::create_dir_all(&backup_dir).is_ok() {
                let ts = chrono::Local::now().format("%Y%m%d_%H%M%S");
                let backup_path = backup_dir.join(format!("stock_concepts_multi_{ts}.csv"));
                let _ = fs::write(&backup_path, &old_b);
            }
        }
    }

    fs::rename(&tmp, &target).map_err(|e| format!("原子替换概念文件失败: {e}"))?;
    Ok(target.to_string_lossy().into_owned())
}

fn load_canonical_stock_names(source_dir: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    if let Ok(rows) = load_stock_list(source_dir) {
        for cols in rows {
            let Some(ts_code) = cols.first().map(|s| s.trim()).filter(|s| !s.is_empty()) else {
                continue;
            };
            let name = cols.get(2).map(|s| s.trim()).unwrap_or("").to_string();
            map.insert(ts_code.to_string(), name);
        }
    }
    map
}

pub fn sync_single_source_concepts(
    source_dir: &str,
    source: ConceptSource,
) -> Result<SingleSourceConceptSyncSummary, String> {
    let stock_names = load_canonical_stock_names(source_dir);
    let stock_list_total = stock_names.len();
    let mut existing = load_existing_multi_concepts(source_dir);

    let http = reqwest::blocking::Client::builder()
        .http1_only()
        .timeout(Duration::from_secs(12))
        .pool_max_idle_per_host(8)
        .build()
        .map_err(|e| format!("创建 HTTP 客户端失败: {e}"))?;

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(6)
        .build()
        .map_err(|e| format!("创建概念抓取线程池失败: {e}"))?;

    let source_key = source.as_str().to_string();
    let mut plates_total = 0usize;
    let mut plates_failed = 0usize;
    let mut fetched: BTreeMap<String, (String, String, String)> = BTreeMap::new(); // ts_code -> (name, concept, core)

    match source {
        ConceptSource::Ths => {
            let raw_ths = load_ths_concepts_list(source_dir)?;
            for cols in raw_ths {
                let Some(ts_code) = cols.first().map(|s| s.trim()).filter(|s| !s.is_empty()) else {
                    continue;
                };
                if !stock_names.is_empty() && !stock_names.contains_key(ts_code) {
                    continue;
                }
                let concept = cols.get(2).map(|s| s.trim()).unwrap_or("").to_string();
                if concept.is_empty() {
                    continue;
                }
                let name = stock_names
                    .get(ts_code)
                    .cloned()
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| cols.get(1).map(|s| s.trim()).unwrap_or("").to_string());
                let core = cols.get(3).map(|s| s.trim()).unwrap_or("").to_string();
                fetched.insert(ts_code.to_string(), (name, concept, core));
            }
        }
        ConceptSource::Cls => {
            let cls_plates = fetch_cls_concept_plates(&http, 30)?;
            plates_total = cls_plates.len();
            let first_pass = pool.install(|| fetch_cls_all_concept_stocks_parallel(&http, &cls_plates));
            let mut retry_plates = Vec::new();
            let mut cls_map: BTreeMap<String, (String, BTreeSet<String>, BTreeSet<String>)> =
                BTreeMap::new();

            for (plate, res) in first_pass {
                match res {
                    Ok(stocks) => {
                        for s in stocks {
                            if !stock_names.is_empty() && !stock_names.contains_key(&s.ts_code) {
                                continue;
                            }
                            let entry = cls_map.entry(s.ts_code.clone()).or_insert_with(|| {
                                let nm = stock_names
                                    .get(&s.ts_code)
                                    .cloned()
                                    .filter(|v| !v.is_empty())
                                    .unwrap_or_else(|| s.name.clone());
                                (nm, BTreeSet::new(), BTreeSet::new())
                            });
                            entry.1.insert(s.plate_name.clone());
                            if s.is_core {
                                entry.2.insert(s.plate_name);
                            }
                        }
                    }
                    Err(_) => retry_plates.push(plate),
                }
            }

            // Second pass: patch missing failed plates
            if !retry_plates.is_empty() {
                let second_pass =
                    pool.install(|| fetch_cls_all_concept_stocks_parallel(&http, &retry_plates));
                for (_plate, res) in second_pass {
                    match res {
                        Ok(stocks) => {
                            for s in stocks {
                                if !stock_names.is_empty() && !stock_names.contains_key(&s.ts_code)
                                {
                                    continue;
                                }
                                let entry = cls_map.entry(s.ts_code.clone()).or_insert_with(|| {
                                    let nm = stock_names
                                        .get(&s.ts_code)
                                        .cloned()
                                        .filter(|v| !v.is_empty())
                                        .unwrap_or_else(|| s.name.clone());
                                    (nm, BTreeSet::new(), BTreeSet::new())
                                });
                                entry.1.insert(s.plate_name.clone());
                                if s.is_core {
                                    entry.2.insert(s.plate_name);
                                }
                            }
                        }
                        Err(_) => plates_failed += 1,
                    }
                }
            }

            for (ts_code, (name, concepts, cores)) in cls_map {
                if concepts.is_empty() {
                    continue;
                }
                fetched.insert(
                    ts_code,
                    (
                        name,
                        concepts.into_iter().collect::<Vec<_>>().join(","),
                        cores.into_iter().collect::<Vec<_>>().join(","),
                    ),
                );
            }
        }
        ConceptSource::EastMoney => {
            let em_plates = fetch_em_concept_plates(&http)?;
            plates_total = em_plates.len();
            let first_pass = pool.install(|| fetch_em_all_concept_stocks_parallel(&http, &em_plates));
            let mut retry_plates = Vec::new();
            let mut em_map: BTreeMap<String, (String, BTreeSet<String>)> = BTreeMap::new();

            for (plate, res) in first_pass {
                match res {
                    Ok(stocks) => {
                        for s in stocks {
                            if !stock_names.is_empty() && !stock_names.contains_key(&s.ts_code) {
                                continue;
                            }
                            let entry = em_map.entry(s.ts_code.clone()).or_insert_with(|| {
                                let nm = stock_names
                                    .get(&s.ts_code)
                                    .cloned()
                                    .filter(|v| !v.is_empty())
                                    .unwrap_or_else(|| s.name.clone());
                                (nm, BTreeSet::new())
                            });
                            entry.1.insert(s.plate_name);
                        }
                    }
                    Err(_) => retry_plates.push(plate),
                }
            }

            if !retry_plates.is_empty() {
                let second_pass =
                    pool.install(|| fetch_em_all_concept_stocks_parallel(&http, &retry_plates));
                for (_plate, res) in second_pass {
                    match res {
                        Ok(stocks) => {
                            for s in stocks {
                                if !stock_names.is_empty() && !stock_names.contains_key(&s.ts_code)
                                {
                                    continue;
                                }
                                let entry = em_map.entry(s.ts_code.clone()).or_insert_with(|| {
                                    let nm = stock_names
                                        .get(&s.ts_code)
                                        .cloned()
                                        .filter(|v| !v.is_empty())
                                        .unwrap_or_else(|| s.name.clone());
                                    (nm, BTreeSet::new())
                                });
                                entry.1.insert(s.plate_name);
                            }
                        }
                        Err(_) => plates_failed += 1,
                    }
                }
            }

            for (ts_code, (name, concepts)) in em_map {
                if concepts.is_empty() {
                    continue;
                }
                fetched.insert(
                    ts_code,
                    (
                        name,
                        concepts.into_iter().collect::<Vec<_>>().join(","),
                        String::new(),
                    ),
                );
            }
        }
    }

    // If all plates succeeded, replace this source cleanly; if some plates failed, merge to preserve missing entries.
    if plates_failed == 0 {
        existing.retain(|(src, _), _| src != &source_key);
    }
    for (ts_code, (name, concept, core_concept)) in &fetched {
        if concept.trim().is_empty() {
            continue;
        }
        existing.insert(
            (source_key.clone(), ts_code.clone()),
            MultiConceptRow {
                source: source_key.clone(),
                ts_code: ts_code.clone(),
                name: name.clone(),
                concept: concept.clone(),
                core_concept: core_concept.clone(),
            },
        );
    }

    let non_empty_rows = existing
        .keys()
        .filter(|(src, _)| src == &source_key)
        .count();
    let skipped_empty_count = stock_list_total.saturating_sub(non_empty_rows);
    let output_path = write_multi_concepts_csv(source_dir, &existing)?;

    Ok(SingleSourceConceptSyncSummary {
        source: source_key,
        output_path,
        plates_total,
        plates_failed,
        stock_list_total,
        non_empty_rows,
        skipped_empty_count,
        total_csv_rows: existing.len(),
    })
}
