use crate::data::load_stock_list;
use crate::utils::utils::board_category;

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

pub(in crate::statistics) fn split_board_tags(board_raw: &str) -> Vec<String> {
    board_raw
        .split(|ch| matches!(ch, ',' | ';' | '，' | '；' | '|' | '、' | '/' | '\n' | '\r'))
        .map(|part| part.trim())
        .filter(|part| !part.is_empty())
        .map(|part| part.to_string())
        .collect()
}

static BOARD_MAPS_CACHE: Mutex<Option<(String, Vec<String>, HashMap<String, Vec<String>>)>> =
    Mutex::new(None);

pub(in crate::statistics) fn get_or_build_board_maps(
    source_path: &str,
) -> Result<(Vec<String>, HashMap<String, Vec<String>>), String> {
    {
        let cache = BOARD_MAPS_CACHE
            .lock()
            .map_err(|e| format!("读取板块映射缓存失败: {e}"))?;
        if let Some((cached_path, board_options, ts_board_map)) = cache.as_ref() {
            if cached_path == source_path {
                return Ok((board_options.clone(), ts_board_map.clone()));
            }
        }
    }
    let (board_options, ts_board_map) = build_board_maps(source_path)?;
    let mut cache = BOARD_MAPS_CACHE
        .lock()
        .map_err(|e| format!("写入板块映射缓存失败: {e}"))?;
    *cache = Some((
        source_path.to_string(),
        board_options.clone(),
        ts_board_map.clone(),
    ));
    Ok((board_options, ts_board_map))
}

fn build_board_maps(
    source_path: &str,
) -> Result<(Vec<String>, HashMap<String, Vec<String>>), String> {
    let stock_rows = load_stock_list(source_path)?;
    let mut ts_board_map: HashMap<String, Vec<String>> = HashMap::with_capacity(stock_rows.len());
    let mut board_set: HashSet<String> = HashSet::new();

    for cols in stock_rows {
        let Some(ts_code_raw) = cols.first().map(|value| value.trim()) else {
            continue;
        };
        let ts_code = ts_code_raw.to_ascii_uppercase();
        let stock_name = cols
            .get(2)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty());

        let mut board_list = Vec::new();
        let category_board = board_category(&ts_code, stock_name).to_string();
        board_set.insert(category_board.clone());
        board_list.push(category_board);

        if let Some(board_raw) = cols.get(14).map(|value| value.trim()) {
            if !board_raw.is_empty() {
                let detail_boards = split_board_tags(board_raw);
                for board in detail_boards {
                    if board_list.iter().any(|item| item == &board) {
                        continue;
                    }
                    board_set.insert(board.clone());
                    board_list.push(board);
                }
            }
        }

        ts_board_map.insert(ts_code, board_list);
    }

    let mut board_options = board_set.into_iter().collect::<Vec<_>>();
    board_options.sort();

    Ok((board_options, ts_board_map))
}

pub(in crate::statistics) fn resolve_board_filter(
    requested: Option<Vec<String>>,
    board_options: &[String],
) -> Vec<String> {
    let mut resolved = Vec::new();
    for value in requested.unwrap_or_default() {
        let board = value.trim();
        if board.is_empty() || board == "全部" {
            continue;
        }
        if board_options.iter().any(|item| item == board)
            && !resolved.iter().any(|item| item == board)
        {
            resolved.push(board.to_string());
        }
    }
    resolved
}

pub(in crate::statistics) fn match_board_filter_with_st(
    board_list: &[String],
    selected_boards: &[String],
    exclude_st_board: bool,
) -> bool {
    if exclude_st_board && board_list.iter().any(|board| board == "ST") {
        return false;
    }
    if selected_boards.is_empty() {
        return true;
    }
    board_list
        .iter()
        .any(|board| selected_boards.iter().any(|selected| selected == board))
}
