use super::*;
use crate::trigger_similarity::channel::build_channel_fingerprint;
use crate::trigger_similarity::ranking::store::{
    stable_content_signature, stable_score_rule_signature,
};
use duckdb::{Connection, OptionalExt, params};
use rayon::prelude::*;
use std::path::Path;

const BINARY_CACHE_MAGIC: &[u8; 4] = b"SFC1";

struct CachedSample {
    trigger: TriggerFingerprint,
    rule_names: Vec<(usize, String)>,
    chip: ChannelFingerprint,
    price_volume: ChannelFingerprint,
    indicators: ChannelFingerprint,
    trigger_count: usize,
    outcome: Outcome,
}

fn put_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}
fn put_i32(buf: &mut Vec<u8>, v: i32) {
    buf.extend_from_slice(&v.to_le_bytes());
}
fn put_f64(buf: &mut Vec<u8>, v: f64) {
    buf.extend_from_slice(&v.to_le_bytes());
}
fn put_opt_f64(buf: &mut Vec<u8>, v: Option<f64>) {
    match v {
        Some(x) => {
            buf.push(1);
            put_f64(buf, x);
        }
        None => buf.push(0),
    }
}
fn put_str(buf: &mut Vec<u8>, s: &str) {
    put_u32(buf, s.len() as u32);
    buf.extend_from_slice(s.as_bytes());
}
fn put_channel(buf: &mut Vec<u8>, ch: &ChannelFingerprint) {
    put_u32(buf, ch.channel_offsets.len() as u32);
    for &o in &ch.channel_offsets {
        put_u32(buf, o as u32);
    }
    put_u32(buf, ch.channel_groups.len() as u32);
    buf.extend_from_slice(&ch.channel_groups);
    put_u32(buf, ch.normalized_values.len() as u32);
    for &v in &ch.normalized_values {
        put_f64(buf, v);
    }
    put_u32(buf, ch.state_values.len() as u32);
    for sv in &ch.state_values {
        match sv {
            Some([a, b]) => {
                buf.push(1);
                put_f64(buf, *a);
                put_f64(buf, *b);
            }
            None => buf.push(0),
        }
    }
    put_u32(buf, ch.channel_states.len() as u32);
    buf.extend_from_slice(&ch.channel_states);
    put_u32(buf, ch.dimension as u32);
    buf.push(u8::from(ch.has_vectors));
    buf.push(u8::from(ch.all_channels_nonzero));
}

fn encode_cached_sample(sample: &RankingSample, outcome: &Outcome, rules: &RuleCatalog) -> Vec<u8> {
    let mut buf = Vec::with_capacity(4096);
    buf.extend_from_slice(BINARY_CACHE_MAGIC);
    let tr = &sample.fingerprint.trigger;
    put_u32(&mut buf, tr.by_rule.len() as u32);
    for (&rule_id, hits) in &tr.by_rule {
        put_u32(&mut buf, rule_id as u32);
        put_str(&mut buf, &rules.names[rule_id]);
        put_u32(&mut buf, hits.len() as u32);
        for hit in hits {
            put_u32(&mut buf, hit.day_index as u32);
            put_i32(&mut buf, hit.streak);
        }
    }
    put_u32(&mut buf, tr.total_count.len() as u32);
    for &v in &tr.total_count {
        put_f64(&mut buf, v);
    }
    put_u32(&mut buf, tr.first_count.len() as u32);
    for &v in &tr.first_count {
        put_f64(&mut buf, v);
    }
    put_f64(&mut buf, tr.total_count_norm);
    put_f64(&mut buf, tr.first_count_norm);
    put_channel(&mut buf, &sample.fingerprint.chip);
    put_channel(&mut buf, &sample.fingerprint.price_volume);
    put_channel(&mut buf, &sample.fingerprint.indicators);
    put_u32(&mut buf, sample.trigger_count as u32);
    put_str(&mut buf, &outcome.start_trade_date);
    put_str(&mut buf, &outcome.end_trade_date);
    put_f64(&mut buf, outcome.return_pct);
    put_opt_f64(&mut buf, outcome.excess_return_pct);
    put_opt_f64(&mut buf, outcome.board_mv_excess_return_pct);
    put_f64(&mut buf, outcome.mfe_pct);
    put_f64(&mut buf, outcome.peak_close_return_pct);
    put_f64(&mut buf, outcome.mae_pct);
    buf
}

struct BinReader<'a> {
    data: &'a [u8],
    pos: usize,
}
impl<'a> BinReader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        if end > self.data.len() {
            return None;
        }
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Some(slice)
    }
    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }
    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }
    fn i32(&mut self) -> Option<i32> {
        Some(i32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }
    fn f64(&mut self) -> Option<f64> {
        Some(f64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }
    fn opt_f64(&mut self) -> Option<Option<f64>> {
        match self.u8()? {
            0 => Some(None),
            1 => Some(Some(self.f64()?)),
            _ => None,
        }
    }
    fn string(&mut self) -> Option<String> {
        let len = self.u32()? as usize;
        let bytes = self.take(len)?;
        std::str::from_utf8(bytes).ok().map(str::to_string)
    }
    fn channel(&mut self) -> Option<ChannelFingerprint> {
        let off_len = self.u32()? as usize;
        let mut channel_offsets = Vec::with_capacity(off_len);
        for _ in 0..off_len {
            channel_offsets.push(self.u32()? as usize);
        }
        let grp_len = self.u32()? as usize;
        let channel_groups = self.take(grp_len)?.to_vec();
        let val_len = self.u32()? as usize;
        let mut normalized_values = Vec::with_capacity(val_len);
        for _ in 0..val_len {
            normalized_values.push(self.f64()?);
        }
        let sv_len = self.u32()? as usize;
        let mut state_values = Vec::with_capacity(sv_len);
        for _ in 0..sv_len {
            match self.u8()? {
                0 => state_values.push(None),
                1 => state_values.push(Some([self.f64()?, self.f64()?])),
                _ => return None,
            }
        }
        let st_len = self.u32()? as usize;
        let channel_states = self.take(st_len)?.to_vec();
        let dimension = self.u32()? as usize;
        let has_vectors = self.u8()? != 0;
        let all_channels_nonzero = self.u8()? != 0;
        Some(ChannelFingerprint {
            channel_offsets,
            channel_groups,
            normalized_values,
            state_values,
            channel_states,
            dimension,
            has_vectors,
            all_channels_nonzero,
        })
    }
}

fn decode_cached_sample(bytes: &[u8]) -> Option<CachedSample> {
    let mut r = BinReader {
        data: bytes,
        pos: 0,
    };
    if r.take(4)? != BINARY_CACHE_MAGIC {
        return None;
    }
    let rule_count = r.u32()? as usize;
    let mut by_rule = std::collections::BTreeMap::new();
    let mut rule_names = Vec::with_capacity(rule_count);
    for _ in 0..rule_count {
        let old_id = r.u32()? as usize;
        let name = r.string()?;
        let hit_count = r.u32()? as usize;
        let mut hits = Vec::with_capacity(hit_count);
        for _ in 0..hit_count {
            hits.push(RuleTriggerHit {
                day_index: r.u32()? as usize,
                streak: r.i32()?,
            });
        }
        rule_names.push((old_id, name));
        by_rule.insert(old_id, hits);
    }
    let tc_len = r.u32()? as usize;
    let mut total_count = Vec::with_capacity(tc_len);
    for _ in 0..tc_len {
        total_count.push(r.f64()?);
    }
    let fc_len = r.u32()? as usize;
    let mut first_count = Vec::with_capacity(fc_len);
    for _ in 0..fc_len {
        first_count.push(r.f64()?);
    }
    let total_count_norm = r.f64()?;
    let first_count_norm = r.f64()?;
    let chip = r.channel()?;
    let price_volume = r.channel()?;
    let indicators = r.channel()?;
    let trigger_count = r.u32()? as usize;
    let outcome = Outcome {
        start_trade_date: r.string()?,
        end_trade_date: r.string()?,
        return_pct: r.f64()?,
        excess_return_pct: r.opt_f64()?,
        board_mv_excess_return_pct: r.opt_f64()?,
        mfe_pct: r.f64()?,
        peak_close_return_pct: r.f64()?,
        mae_pct: r.f64()?,
    };
    if r.pos != r.data.len() {
        return None;
    }
    Some(CachedSample {
        trigger: TriggerFingerprint {
            by_rule,
            total_count,
            first_count,
            total_count_norm,
            first_count_norm,
        },
        rule_names,
        chip,
        price_volume,
        indicators,
        trigger_count,
        outcome,
    })
}

// 缓存独立于云端单日快照；不保存参考日相关的市场匹配和 IDF。
pub(super) struct FingerprintCache {
    db_path: std::path::PathBuf,
    conn: Option<(Connection, crate::data::bulk_write::BulkWriteSettings)>,
}

fn chip_snapshot_table_attached(conn: &Connection) -> bool {
    conn.query_row(
        "SELECT COUNT(*) FROM duckdb_tables() WHERE database_name = 'trigger_chip_db' AND table_name = 'cyq_chen_snapshot'",
        [],
        |row| row.get::<_, i64>(0),
    )
    .map(|count| count > 0)
    .unwrap_or(false)
}

fn input_signatures_dual(
    conn: &Connection,
    source: &str,
    prev_through: Option<&str>,
    target_date: &str,
) -> Result<(Option<String>, String), String> {
    let chip_attached = chip_snapshot_table_attached(conn);
    let mut config_parts = Vec::with_capacity(4);
    config_parts.push(if chip_attached { "chip=1" } else { "chip=0" }.to_string());
    config_parts.push(stable_score_rule_signature(
        &Path::new(source).join("score_rule.toml"),
    )?);
    for file in ["ind.toml", "chip_change_rule.toml"] {
        config_parts.push(stable_content_signature(&Path::new(source).join(file))?);
    }
    let config_tail = config_parts.join("|");

    let (prev_market, curr_market): (Option<String>, String) = if let Some(prev) = prev_through {
        let (pc, px, cc, cx): (i64, String, i64, String) = conn
            .query_row(
                "SELECT
                    COUNT(*) FILTER (WHERE trade_date <= ?),
                    COALESCE(CAST(bit_xor(hash(s)) FILTER (WHERE trade_date <= ?) AS VARCHAR), '0'),
                    COUNT(*),
                    COALESCE(CAST(bit_xor(hash(s)) AS VARCHAR), '0')
                 FROM trigger_market_db.stock_data s
                 WHERE trade_date <= ? AND adj_type='ind'",
                params![prev, prev, target_date],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .map_err(|e| format!("校验历史指纹基准失败: {e}"))?;
        (Some(format!("{pc}:{px}")), format!("{cc}:{cx}"))
    } else {
        let curr: String = conn
            .query_row(
                "SELECT concat(count(*), ':', coalesce(CAST(bit_xor(hash(s)) AS VARCHAR), '0'))
                 FROM trigger_market_db.stock_data s
                 WHERE trade_date <= ? AND adj_type='ind'",
                [target_date],
                |row| row.get(0),
            )
            .map_err(|e| format!("校验历史指纹基准失败: {e}"))?;
        (None, curr)
    };

    let mut stmt = conn
        .prepare("SELECT DISTINCT trade_date FROM trigger_market_db.stock_data WHERE adj_type = 'qfq' AND trade_date <= ? ORDER BY trade_date")
        .map_err(|e| format!("校验指纹日历失败: {e}"))?;
    let dates = stmt
        .query_map([target_date], |row| row.get::<_, String>(0))
        .map_err(|e| format!("校验指纹日历失败: {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("校验指纹日历失败: {e}"))?;
    let curr_cal = dates.join(",");
    let curr_sig = format!("cache-input-v6|{curr_market}|{curr_cal}|{config_tail}");
    let prev_sig = prev_through.map(|prev| {
        let prev_cal = dates
            .iter()
            .filter(|d| d.as_str() <= prev)
            .cloned()
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "cache-input-v6|{}|{prev_cal}|{config_tail}",
            prev_market.as_deref().unwrap_or("")
        )
    });
    Ok((prev_sig, curr_sig))
}

fn stock_input_signatures_dual(
    conn: &Connection,
    prev_through: Option<&str>,
    target_date: &str,
) -> Result<(Option<HashMap<String, String>>, HashMap<String, String>), String> {
    let mut prev_stamps = prev_through.map(|_| HashMap::<String, String>::new());
    let mut curr_stamps = HashMap::<String, String>::new();
    let mut tables = vec![
        ("trigger_market_db.stock_data", "AND adj_type='qfq'"),
        ("strategy_triggers", ""),
    ];
    if chip_snapshot_table_attached(conn) {
        tables.push(("trigger_chip_db.cyq_chen_snapshot", "AND adj_type='qfq'"));
    }
    for (table, filter) in tables {
        if let Some(prev) = prev_through {
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT ts_code,
                        COUNT(*) FILTER (WHERE trade_date <= ?),
                        COALESCE(CAST(bit_xor(hash(s)) FILTER (WHERE trade_date <= ?) AS VARCHAR), '0'),
                        COUNT(*),
                        COALESCE(CAST(bit_xor(hash(s)) AS VARCHAR), '0')
                     FROM {table} s
                     WHERE trade_date <= ? {filter}
                     GROUP BY ts_code"
                ))
                .map_err(|e| format!("预编译逐股指纹水位失败: {e}"))?;
            let rows = stmt
                .query_map(params![prev, prev, target_date], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, String>(4)?,
                    ))
                })
                .map_err(|e| format!("查询逐股指纹水位失败: {e}"))?;
            let prev_map = prev_stamps.as_mut().unwrap();
            for row in rows {
                let (code, pc, px, cc, cx) = row.map_err(|e| e.to_string())?;
                if pc > 0 {
                    prev_map
                        .entry(code.clone())
                        .or_default()
                        .push_str(&format!("|{table}={pc}:{px}"));
                }
                curr_stamps
                    .entry(code)
                    .or_default()
                    .push_str(&format!("|{table}={cc}:{cx}"));
            }
        } else {
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT ts_code, concat(count(*), ':', coalesce(CAST(bit_xor(hash(s)) AS VARCHAR), '0'))
                     FROM {table} s
                     WHERE trade_date <= ? {filter}
                     GROUP BY ts_code"
                ))
                .map_err(|e| format!("预编译逐股指纹水位失败: {e}"))?;
            let rows = stmt
                .query_map([target_date], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|e| format!("查询逐股指纹水位失败: {e}"))?;
            for row in rows {
                let (code, stamp) = row.map_err(|e| e.to_string())?;
                curr_stamps
                    .entry(code)
                    .or_default()
                    .push_str(&format!("|{table}={stamp}"));
            }
        }
    }
    Ok((prev_stamps, curr_stamps))
}

impl FingerprintCache {
    pub fn open(
        input: &Connection,
        source: &str,
        key: &str,
        target_date: &str,
        anchors: &[Anchor],
    ) -> Result<Self, String> {
        let db_path = Path::new(source).join("strategy_similarity_cache.db");
        let mut conn =
            Connection::open(&db_path).map_err(|e| format!("打开历史指纹缓存失败: {e}"))?;
        let bulk = crate::data::bulk_write::BulkWriteSettings::apply(&conn)?;
        // 兼容旧版 VARCHAR JSON 缓存表：检测到非 BLOB 列时自动重建。
        let payload_type: Option<String> = conn
            .query_row(
                "SELECT data_type FROM information_schema.columns WHERE table_name = 'fingerprints' AND column_name = 'payload'",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|e| format!("检查历史指纹缓存表结构失败: {e}"))?;
        if let Some(ref dtype) = payload_type
            && !dtype.eq_ignore_ascii_case("BLOB")
        {
            conn.execute_batch("DROP TABLE IF EXISTS fingerprints; DROP TABLE IF EXISTS cache_meta; DROP TABLE IF EXISTS cache_stock_stamps;")
                .map_err(|e| format!("升级历史指纹缓存表结构失败: {e}"))?;
        }
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS cache_meta(config_key VARCHAR, through_date VARCHAR, signature VARCHAR, ready BOOLEAN);
            CREATE TABLE IF NOT EXISTS fingerprints(ts_code VARCHAR, start_date VARCHAR, end_date VARCHAR, payload BLOB, PRIMARY KEY(ts_code, start_date, end_date));
            CREATE TABLE IF NOT EXISTS cache_stock_stamps(ts_code VARCHAR PRIMARY KEY, signature VARCHAR);
            CREATE TEMP TABLE wanted(id BIGINT, ts_code VARCHAR, start_date VARCHAR, end_date VARCHAR);",
        )
        .map_err(|e| format!("初始化历史指纹缓存失败: {e}"))?;
        let previous = conn
            .query_row(
                "SELECT config_key, through_date, signature, ready FROM cache_meta LIMIT 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, bool>(3)?,
                    ))
                },
            )
            .optional()
            .map_err(|e| e.to_string())?;

        let prev_check = previous
            .as_ref()
            .and_then(|(old_key, through, stamp, ready)| {
                (*ready && old_key == key && through.as_str() <= target_date)
                    .then_some((through.as_str(), stamp.as_str()))
            });
        let same_date = prev_check.is_some_and(|(through, _)| through == target_date);
        let prev_through_for_dual = prev_check
            .filter(|(through, _)| *through < target_date)
            .map(|(through, _)| through);

        let (prev_global_sig, current) =
            input_signatures_dual(input, source, prev_through_for_dual, target_date)?;
        let valid = match prev_check {
            Some((_, old_stamp)) if same_date => current == old_stamp,
            Some((_, old_stamp)) => prev_global_sig.as_deref() == Some(old_stamp),
            None => false,
        };

        let (previous_stocks, current_stocks) = if valid {
            if same_date {
                let (_, curr) = stock_input_signatures_dual(input, None, target_date)?;
                (Some(curr.clone()), curr)
            } else {
                stock_input_signatures_dual(input, prev_through_for_dual, target_date)?
            }
        } else {
            (
                None,
                stock_input_signatures_dual(input, None, target_date)?.1,
            )
        };

        let mut invalidated = Vec::new();
        if let Some(actual) = previous_stocks {
            let mut stmt = conn
                .prepare("SELECT ts_code, signature FROM cache_stock_stamps")
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|e| e.to_string())?;
            for row in rows {
                let (code, stamp) = row.map_err(|e| e.to_string())?;
                if actual.get(&code) != Some(&stamp) {
                    invalidated.push(code);
                }
            }
        }
        let tx = conn.transaction().map_err(|e| e.to_string())?;
        if !valid {
            tx.execute("DELETE FROM fingerprints", [])
                .map_err(|e| e.to_string())?;
        } else if !invalidated.is_empty() {
            tx.execute_batch("CREATE OR REPLACE TEMP TABLE invalidated_codes(ts_code VARCHAR)")
                .map_err(|e| e.to_string())?;
            {
                let mut appender = tx
                    .appender("invalidated_codes")
                    .map_err(|e| e.to_string())?;
                for code in &invalidated {
                    appender
                        .append_row(params![code])
                        .map_err(|e| e.to_string())?;
                }
                appender.flush().map_err(|e| e.to_string())?;
            }
            tx.execute(
                "DELETE FROM fingerprints f USING invalidated_codes i WHERE f.ts_code = i.ts_code",
                [],
            )
            .map_err(|e| e.to_string())?;
            tx.execute_batch("DROP TABLE invalidated_codes")
                .map_err(|e| e.to_string())?;
        }
        log::info!(
            "相似榜指纹缓存: global_valid={}, revised_stocks={}",
            valid,
            invalidated.len()
        );
        tx.execute("DELETE FROM cache_stock_stamps", [])
            .map_err(|e| e.to_string())?;
        {
            let mut appender = tx
                .appender("cache_stock_stamps")
                .map_err(|e| e.to_string())?;
            for (code, stamp) in current_stocks {
                appender
                    .append_row(params![code, stamp])
                    .map_err(|e| e.to_string())?;
            }
            appender.flush().map_err(|e| e.to_string())?;
        }
        tx.execute("DELETE FROM cache_meta", [])
            .map_err(|e| e.to_string())?;
        tx.execute(
            "INSERT INTO cache_meta VALUES (?, ?, ?, false)",
            params![key, target_date, current],
        )
        .map_err(|e| e.to_string())?;
        {
            let mut appender = tx.appender("wanted").map_err(|e| e.to_string())?;
            for anchor in anchors {
                appender
                    .append_row(params![
                        anchor.id as i64,
                        anchor.ts_code,
                        anchor.start_trade_date,
                        anchor.end_trade_date
                    ])
                    .map_err(|e| e.to_string())?;
            }
            appender.flush().map_err(|e| e.to_string())?;
        }
        tx.execute("DELETE FROM fingerprints f WHERE NOT EXISTS (SELECT 1 FROM wanted w WHERE w.ts_code=f.ts_code AND w.start_date=f.start_date AND w.end_date=f.end_date)", [])
            .map_err(|e| e.to_string())?;
        tx.commit().map_err(|e| e.to_string())?;
        // 每批提交以限制内存；中断时 ready=false，下一轮放弃未认证缓存。
        Ok(Self {
            db_path,
            conn: Some((conn, bulk)),
        })
    }

    pub fn load(
        &self,
        anchors: &mut Vec<Anchor>,
        environment: &HashMap<String, Arc<ChannelFingerprint>>,
        rules: &mut RuleCatalog,
        target_date: &str,
    ) -> Result<Vec<RankingSample>, String> {
        let Some(first) = anchors.first() else {
            return Ok(Vec::new());
        };
        let Some((conn, _)) = self.conn.as_ref() else {
            return Err("历史指纹缓存连接已关闭".to_string());
        };
        let last = anchors.last().unwrap();
        let mut stmt = conn
            .prepare("SELECT w.id, f.payload FROM wanted w JOIN fingerprints f ON w.ts_code=f.ts_code AND w.start_date=f.start_date AND w.end_date=f.end_date WHERE w.id BETWEEN ? AND ? ORDER BY w.id")
            .map_err(|e| e.to_string())?;
        let raw_rows = stmt
            .query_map(params![first.id as i64, last.id as i64], |row| {
                Ok((row.get::<_, i64>(0)? as usize, row.get::<_, Vec<u8>>(1)?))
            })
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;

        let decoded: Vec<(usize, Option<CachedSample>)> = raw_rows
            .par_iter()
            .map(|(id, bytes)| (*id, decode_cached_sample(bytes)))
            .collect();

        let anchors_by_id = anchors
            .iter()
            .map(|anchor| (anchor.id, anchor))
            .collect::<HashMap<_, _>>();
        let mut samples = Vec::with_capacity(decoded.len());
        let mut reused = std::collections::HashSet::with_capacity(decoded.len());
        for (id, maybe_cached) in decoded {
            let Some(mut cached) = maybe_cached else {
                continue;
            };
            if cached.outcome.end_trade_date.as_str() > target_date {
                continue;
            }
            let Some(&anchor) = anchors_by_id.get(&id) else {
                continue;
            };
            let mut remapped = std::collections::BTreeMap::new();
            let mut complete = true;
            for (old_id, name) in cached.rule_names {
                if let Some(hits) = cached.trigger.by_rule.remove(&old_id) {
                    remapped.insert(rules.intern(name), hits);
                } else {
                    complete = false;
                    break;
                }
            }
            if !complete || !cached.trigger.by_rule.is_empty() {
                continue;
            }
            cached.trigger.by_rule = remapped;
            let excess = cached.outcome.excess_return_pct.unwrap_or(0.0);
            samples.push(RankingSample {
                anchor: anchor.clone(),
                fingerprint: RankingFingerprint {
                    trigger: cached.trigger,
                    chip: cached.chip,
                    price_volume: cached.price_volume,
                    indicators: cached.indicators,
                    market: environment
                        .get(&anchor.end_trade_date)
                        .cloned()
                        .unwrap_or_else(|| Arc::new(build_channel_fingerprint(Vec::new()))),
                },
                trigger_count: cached.trigger_count,
                outcome: Some(cached.outcome),
                total_score: None,
                original_rank: None,
                template_class: if excess > EPS {
                    1
                } else if excess < -EPS {
                    -1
                } else {
                    0
                },
            });
            reused.insert(id);
        }
        anchors.retain(|anchor| !reused.contains(&anchor.id));
        Ok(samples)
    }

    pub fn store(&mut self, samples: &[RankingSample], rules: &RuleCatalog) -> Result<(), String> {
        let encoded: Vec<(&Anchor, Vec<u8>)> = samples
            .par_iter()
            .filter_map(|sample| {
                let outcome = sample.outcome.as_ref()?;
                Some((&sample.anchor, encode_cached_sample(sample, outcome, rules)))
            })
            .collect();
        if encoded.is_empty() {
            return Ok(());
        }
        if self.conn.is_none() {
            let conn = Connection::open(&self.db_path)
                .map_err(|e| format!("重开历史指纹缓存失败: {e}"))?;
            let bulk = crate::data::bulk_write::BulkWriteSettings::apply(&conn)?;
            self.conn = Some((conn, bulk));
        }
        let (conn, _) = self.conn.as_mut().unwrap();
        let tx = conn.transaction().map_err(|e| e.to_string())?;
        tx.execute_batch("CREATE OR REPLACE TEMP TABLE cache_batch_keys(ts_code VARCHAR, start_date VARCHAR, end_date VARCHAR)")
            .map_err(|e| e.to_string())?;
        {
            let mut keys = tx.appender("cache_batch_keys").map_err(|e| e.to_string())?;
            for (anchor, _) in &encoded {
                keys.append_row(params![
                    anchor.ts_code,
                    anchor.start_trade_date,
                    anchor.end_trade_date
                ])
                .map_err(|e| e.to_string())?;
            }
            keys.flush().map_err(|e| e.to_string())?;
        }
        tx.execute("DELETE FROM fingerprints f USING cache_batch_keys k WHERE f.ts_code=k.ts_code AND f.start_date=k.start_date AND f.end_date=k.end_date", [])
            .map_err(|e| e.to_string())?;
        {
            let mut appender = tx.appender("fingerprints").map_err(|e| e.to_string())?;
            for (anchor, payload) in &encoded {
                appender
                    .append_row(params![
                        anchor.ts_code,
                        anchor.start_trade_date,
                        anchor.end_trade_date,
                        payload.as_slice()
                    ])
                    .map_err(|e| e.to_string())?;
            }
            appender.flush().map_err(|e| e.to_string())?;
        }
        tx.execute_batch("DROP TABLE cache_batch_keys")
            .map_err(|e| e.to_string())?;
        tx.commit().map_err(|e| e.to_string())
    }

    pub fn release_connection(&mut self) -> Result<(), String> {
        if let Some((conn, bulk)) = self.conn.take() {
            bulk.checkpoint_and_finish(&conn, Ok(()))?;
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<(), String> {
        if let Some((conn, bulk)) = self.conn.take() {
            let result = conn
                .execute("UPDATE cache_meta SET ready=true", [])
                .map(|_| ())
                .map_err(|e| e.to_string());
            bulk.checkpoint_and_finish(&conn, result)
        } else {
            let conn = Connection::open(&self.db_path)
                .map_err(|e| format!("提交历史指纹缓存失败: {e}"))?;
            conn.execute("UPDATE cache_meta SET ready=true", [])
                .map_err(|e| e.to_string())?;
            conn.execute_batch("CHECKPOINT")
                .map_err(|e| format!("落盘历史指纹缓存失败: {e}"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_reuses_appends_but_invalidates_revisions_and_interruption() {
        let source = std::env::temp_dir().join(format!(
            "similarity-cache-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&source).unwrap();
        let source_path = source.to_str().unwrap();
        let input = Connection::open_in_memory().unwrap();
        input.execute_batch("ATTACH ':memory:' AS trigger_market_db;
            CREATE TABLE trigger_market_db.stock_data(ts_code VARCHAR, trade_date VARCHAR, adj_type VARCHAR, close DOUBLE);
            INSERT INTO trigger_market_db.stock_data VALUES ('A','20240101','qfq',10),('A','20240102','qfq',11),('A','20240103','qfq',12);
            CREATE TABLE strategy_triggers(ts_code VARCHAR, trade_date VARCHAR, rule_id VARCHAR, rule_name VARCHAR, streak INTEGER, fields_json VARCHAR);
            INSERT INTO strategy_triggers VALUES ('A','20240101','背景','背景',1,'{}'),('A','20240102','规则','规则',1,'{}'),('A','20240103','背景','背景',1,'{}');").unwrap();
        let anchor = Anchor {
            id: 0,
            ts_code: "A".into(),
            start_trade_date: "20240101".into(),
            end_trade_date: "20240102".into(),
        };
        let mut rules = RuleCatalog::default();
        let rule_id = rules.intern("规则".into());
        let trigger = crate::trigger_similarity::fingerprint::build_trigger_fingerprint(
            &[RuleEvent {
                rule_id,
                trade_date: "20240102".into(),
                streak: 3,
            }],
            &["20240101".into(), "20240102".into()],
            2,
        );
        let channel = build_channel_fingerprint(vec![Some(vec![1.0000000000000002, 3.1])]);
        let sample = RankingSample {
            anchor: anchor.clone(),
            fingerprint: RankingFingerprint {
                trigger,
                chip: channel.clone(),
                price_volume: channel.clone(),
                indicators: channel.clone(),
                market: Arc::new(channel),
            },
            trigger_count: 1,
            outcome: Some(Outcome {
                start_trade_date: "20240103".into(),
                end_trade_date: "20240103".into(),
                return_pct: 2.1,
                excess_return_pct: Some(1.1),
                board_mv_excess_return_pct: Some(1.2),
                mfe_pct: 3.1,
                peak_close_return_pct: 2.0,
                mae_pct: -1.1,
            }),
            total_score: None,
            original_rank: None,
            template_class: 1,
        };
        input.execute_batch("INSERT INTO trigger_market_db.stock_data VALUES ('B','20240101','qfq',10),('B','20240102','qfq',11),('B','20240103','qfq',12)").unwrap();
        let mut other = sample.clone();
        other.anchor.id = 1;
        other.anchor.ts_code = "B".into();
        let anchors = vec![anchor, other.anchor.clone()];
        let mut cache =
            FingerprintCache::open(&input, source_path, "test", "20240103", &anchors).unwrap();
        cache.store(&[sample.clone(), other], &rules).unwrap();
        cache.finish().unwrap();
        input
            .execute_batch(
                "INSERT INTO trigger_market_db.stock_data VALUES ('A','20240104','qfq',13);
            INSERT INTO strategy_triggers VALUES ('A','20240104','新增','新增',2,'{}');",
            )
            .unwrap();
        let cache =
            FingerprintCache::open(&input, source_path, "test", "20240104", &anchors).unwrap();
        let mut remapped_rules = RuleCatalog::default();
        remapped_rules.intern("新增".into());
        let mut missing = anchors.clone();
        let cached = cache
            .load(
                &mut missing,
                &HashMap::new(),
                &mut remapped_rules,
                "20240104",
            )
            .unwrap();
        assert!(missing.is_empty());
        assert_eq!(cached.len(), 2);
        assert_eq!(
            cached[0].fingerprint.trigger.by_rule[&remapped_rules.ids["规则"]][0].streak,
            3
        );
        assert_eq!(
            cached[0].fingerprint.price_volume.normalized_values,
            sample.fingerprint.price_volume.normalized_values
        );
        cache.finish().unwrap();
        input
            .execute_batch(
                "UPDATE trigger_market_db.stock_data SET close=9 WHERE ts_code='A' AND trade_date='20240101'",
            )
            .unwrap();
        let mut cache =
            FingerprintCache::open(&input, source_path, "test", "20240104", &anchors).unwrap();
        let mut missing = anchors.clone();
        let retained = cache
            .load(&mut missing, &HashMap::new(), &mut rules, "20240104")
            .unwrap();
        assert_eq!(retained.len(), 1);
        assert_eq!(retained[0].anchor.ts_code, "B");
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].ts_code, "A");
        cache.store(std::slice::from_ref(&sample), &rules).unwrap();
        drop(cache);
        let cache =
            FingerprintCache::open(&input, source_path, "test", "20240104", &anchors).unwrap();
        let mut missing = anchors;
        assert!(
            cache
                .load(&mut missing, &HashMap::new(), &mut rules, "20240104")
                .unwrap()
                .is_empty()
        );
        cache.finish().unwrap();
        std::fs::remove_dir_all(source).unwrap();
    }
}
