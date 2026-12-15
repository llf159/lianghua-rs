//! A second evaluation axis: ordinary functions still operate along time;
//! CS_* functions operate across stocks on each date.
use std::{
    collections::HashMap,
    ops::{Index, IndexMut},
    sync::Arc,
};

#[derive(Clone, Debug)]
pub struct StockMatrix {
    pub dates: usize,
    pub data: Vec<f64>,
}

impl StockMatrix {
    pub fn filled(stocks: usize, dates: usize, value: f64) -> Self {
        Self {
            dates,
            data: vec![
                value;
                stocks
                    .checked_mul(dates)
                    .expect("stock matrix size overflow")
            ],
        }
    }

    pub fn from_rows(rows: &[&[f64]]) -> Self {
        let dates = rows.first().map_or(0, |row| row.len());
        let mut data = Vec::with_capacity(rows.len() * dates);
        for row in rows {
            assert_eq!(row.len(), dates, "stock matrix rows must have equal length");
            data.extend_from_slice(row);
        }
        Self { dates, data }
    }
}

impl Index<(usize, usize)> for StockMatrix {
    type Output = f64;

    #[inline]
    fn index(&self, (stock, day): (usize, usize)) -> &Self::Output {
        &self.data[stock * self.dates + day]
    }
}

impl IndexMut<(usize, usize)> for StockMatrix {
    #[inline]
    fn index_mut(&mut self, (stock, day): (usize, usize)) -> &mut Self::Output {
        &mut self.data[stock * self.dates + day]
    }
}

use super::{
    eval::{Runtime, Value},
    parser::{Expr, Stmt, Stmts},
    validation::expression_input_identifiers,
};

#[derive(Clone, Debug)]
pub enum PanelValue {
    Scalar(f64),
    Market(Arc<Vec<f64>>),
    Stocks(Arc<StockMatrix>),
}

impl PanelValue {
    pub fn at(&self, stock: usize, day: usize) -> Option<f64> {
        let value = match self {
            Self::Scalar(value) => *value,
            Self::Market(values) => values[day],
            Self::Stocks(values) => values[(stock, day)],
        };
        value.is_finite().then_some(value)
    }

    pub fn runtime_value(&self, stock: usize, days: &[usize]) -> Value {
        match self {
            Self::Scalar(value) => {
                if value.is_finite() {
                    Value::Num(*value)
                } else {
                    Value::Bool(super::eval::Truth::Unknown)
                }
            }
            _ => Value::NumSeries(days.iter().map(|&day| self.at(stock, day)).collect()),
        }
    }
}

pub trait PanelSource {
    fn eval_stock(
        &mut self,
        expr: &Expr,
        vars: &HashMap<String, PanelValue>,
    ) -> Result<PanelValue, String>;
    fn stock_count(&self) -> usize;
    fn date_count(&self) -> usize;
    fn present(&self, stock: usize, day: usize) -> bool;
}

pub fn is_cross_section_function(name: &str) -> bool {
    matches!(
        name.to_ascii_uppercase().as_str(),
        "CS_MEAN"
            | "CS_SUM"
            | "CS_COUNT"
            | "CS_MIN"
            | "CS_MAX"
            | "CS_MEDIAN"
            | "CS_STD"
            | "CS_VAR"
            | "CS_QUANTILE"
            | "CS_RANK"
            | "CS_GROUP_RANK"
            | "CS_ZSCORE"
            | "CS_CORR"
            | "CS_SPEARMAN"
            | "CS_WMEAN"
            | "CS_TOPSHARE"
    )
}

pub struct PanelRuntime<S> {
    pub source: S,
    pub vars: HashMap<String, PanelValue>,
    next_temp: usize,
}

impl<S: PanelSource> PanelRuntime<S> {
    pub fn new(source: S) -> Self {
        Self {
            source,
            vars: HashMap::new(),
            next_temp: 0,
        }
    }

    pub fn eval_program(&mut self, program: &Stmts) -> Result<PanelValue, String> {
        let mut output = PanelValue::Scalar(f64::NAN);
        for stmt in &program.item {
            output = match stmt {
                Stmt::Assign { name, value } => {
                    let result = self.eval_expr(value)?;
                    self.vars.insert(name.clone(), result.clone());
                    result
                }
                Stmt::Expr(expr) => self.eval_expr(expr)?,
            };
        }
        Ok(output)
    }

    fn eval_expr(&mut self, expr: &Expr) -> Result<PanelValue, String> {
        let mut temps = Vec::new();
        let expr = self.prepare(expr, &mut temps)?;
        let program = Stmts {
            item: vec![Stmt::Expr(expr.clone())],
        };
        let identifiers = expression_input_identifiers(&program);
        let stock = identifiers.iter().any(|name| {
            !matches!(
                self.vars.get(name),
                Some(PanelValue::Scalar(_) | PanelValue::Market(_))
            )
        });
        // In particular, prepare(CS_RANK(...)) is already a complete matrix.
        // Passing that identifier through the stock runtime copies every row.
        let result = if let Expr::Ident(name) = &expr
            && let Some(value) = self.vars.get(name)
        {
            Ok(value.clone())
        } else if stock {
            self.source.eval_stock(&expr, &self.vars)
        } else {
            let constant = identifiers
                .iter()
                .all(|key| matches!(self.vars.get(key), Some(PanelValue::Scalar(_))));
            let days = (0..self.source.date_count()).collect::<Vec<_>>();
            let mut rt = Runtime::default();
            for name in identifiers {
                rt.vars
                    .insert(name.clone(), self.vars[&name].runtime_value(0, &days));
            }
            rt.eval_program(&program)
                .map_err(|e| e.msg)
                .and_then(|value| {
                    if let Value::Num(value) = value {
                        return Ok(PanelValue::Scalar(value));
                    }
                    if constant && Value::len_of(&value) == 1 {
                        return Value::as_num_series(&value, 1)
                            .map(|values| PanelValue::Scalar(values[0].unwrap_or(f64::NAN)))
                            .map_err(|e| e.msg);
                    }
                    value
                        .into_num_series(days.len())
                        .map(|values| {
                            PanelValue::Market(Arc::new(
                                values.into_iter().map(|v| v.unwrap_or(f64::NAN)).collect(),
                            ))
                        })
                        .map_err(|e| e.msg)
                })
        };
        for name in temps {
            self.vars.remove(&name);
        }
        result
    }

    fn prepare(&mut self, expr: &Expr, temps: &mut Vec<String>) -> Result<Expr, String> {
        Ok(match expr {
            Expr::Call { name, args } if is_cross_section_function(name) => {
                let result = self.aggregate(&name.to_ascii_uppercase(), args)?;
                let key = loop {
                    let key = format!("__CS_INTERNAL_{}", self.next_temp);
                    self.next_temp += 1;
                    if !self.vars.contains_key(&key) {
                        break key;
                    }
                };
                self.vars.insert(key.clone(), result);
                temps.push(key.clone());
                Expr::Ident(key)
            }
            Expr::Call { name, args } => Expr::Call {
                name: name.clone(),
                args: args
                    .iter()
                    .map(|arg| self.prepare(arg, temps))
                    .collect::<Result<_, _>>()?,
            },
            Expr::Unary { op, rhs } => Expr::Unary {
                op: op.clone(),
                rhs: Box::new(self.prepare(rhs, temps)?),
            },
            Expr::Binary { op, lhs, rhs } => Expr::Binary {
                op: op.clone(),
                lhs: Box::new(self.prepare(lhs, temps)?),
                rhs: Box::new(self.prepare(rhs, temps)?),
            },
            other => other.clone(),
        })
    }

    fn aggregate(&mut self, name: &str, args: &[Expr]) -> Result<PanelValue, String> {
        if name == "CS_GROUP_RANK" && args.len() != 3 {
            return Err("CS_GROUP_RANK需要三个参数：组统计值、纳入条件、分组键".into());
        }
        let paired = matches!(name, "CS_CORR" | "CS_SPEARMAN" | "CS_WMEAN");
        let parameter = matches!(name, "CS_QUANTILE" | "CS_TOPSHARE");
        let required = if paired || parameter { 2 } else { 1 };
        if !(required..=required + 2).contains(&args.len()) {
            return Err(format!(
                "{name}需要{required}至{}个参数：数据、可选筛选、可选分组",
                required + 2
            ));
        }
        let mut values = Vec::new();
        for arg in args {
            values.push(self.eval_expr(arg)?);
        }
        let q = if parameter {
            match values[1] {
                PanelValue::Scalar(q) if q.is_finite() && (0.0..=1.0).contains(&q) => q,
                _ => return Err(format!("{name}第二个参数必须是[0,1]内常数")),
            }
        } else {
            0.
        };
        let grouped = args.len() == required + 2;
        let individual = grouped || matches!(name, "CS_RANK" | "CS_ZSCORE");
        let (n, d) = (self.source.stock_count(), self.source.date_count());
        let mut market = vec![f64::NAN; d];
        let mut stocks = if individual {
            StockMatrix::filled(n, d, f64::NAN)
        } else {
            StockMatrix::filled(0, d, f64::NAN)
        };
        for day in 0..d {
            if name == "CS_COUNT" && !grouped && (0..n).any(|stock| self.source.present(stock, day))
            {
                market[day] = 0.;
            }
            let mut groups: HashMap<u64, Vec<(usize, f64, f64)>> = HashMap::new();
            for stock in 0..n {
                if !self.source.present(stock, day) {
                    continue;
                }
                if values
                    .get(required)
                    .is_some_and(|filter| filter.at(stock, day).is_none_or(|v| v == 0.))
                {
                    continue;
                }
                let Some(x) = values[0].at(stock, day) else {
                    continue;
                };
                let y = if paired {
                    let Some(y) = values[1].at(stock, day) else {
                        continue;
                    };
                    y
                } else {
                    0.
                };
                let key = if grouped {
                    let Some(key) = values[required + 1].at(stock, day) else {
                        continue;
                    };
                    if key == 0. { 0 } else { key.to_bits() }
                } else {
                    0
                };
                groups.entry(key).or_default().push((stock, x, y));
            }
            if name == "CS_GROUP_RANK" {
                let members_by_group = groups.values().collect::<Vec<_>>();
                let mut group_values = Vec::with_capacity(members_by_group.len());
                for members in &members_by_group {
                    let min = members
                        .iter()
                        .map(|member| member.1)
                        .reduce(f64::min)
                        .unwrap();
                    let max = members
                        .iter()
                        .map(|member| member.1)
                        .reduce(f64::max)
                        .unwrap();
                    if max - min >= 1e-12 {
                        return Err(
                            "CS_GROUP_RANK同组统计值存在差异，请先使用CS_MEAN或CS_MEDIAN等组统计"
                                .into(),
                        );
                    }
                    group_values.push(min);
                }
                let ranks = cross_section_ranks(&group_values);
                for (members, rank) in members_by_group.iter().zip(ranks) {
                    for member in members.iter() {
                        stocks[(member.0, day)] = rank / members_by_group.len() as f64;
                    }
                }
                continue;
            }
            for members in groups.values() {
                let mean = if matches!(name, "CS_MEAN" | "CS_VAR" | "CS_STD" | "CS_ZSCORE") {
                    members.iter().map(|v| v.1).sum::<f64>() / members.len() as f64
                } else {
                    0.
                };
                let variance = (members.len() > 1
                    && matches!(name, "CS_VAR" | "CS_STD" | "CS_ZSCORE"))
                .then(|| {
                    members.iter().map(|v| (v.1 - mean).powi(2)).sum::<f64>()
                        / (members.len() - 1) as f64
                });
                let value = match name {
                    "CS_COUNT" => Some(members.len() as f64),
                    "CS_SUM" => Some(members.iter().map(|v| v.1).sum()),
                    "CS_MEAN" => Some(mean),
                    "CS_MIN" => members.iter().map(|v| v.1).reduce(f64::min),
                    "CS_MAX" => members.iter().map(|v| v.1).reduce(f64::max),
                    "CS_VAR" => variance,
                    "CS_STD" => variance.map(f64::sqrt),
                    "CS_MEDIAN" | "CS_QUANTILE" => {
                        let mut sorted = members.iter().map(|v| v.1).collect::<Vec<_>>();
                        sorted.sort_by(f64::total_cmp);
                        let position =
                            if name == "CS_MEDIAN" { 0.5 } else { q } * (sorted.len() - 1) as f64;
                        let a = position.floor() as usize;
                        let b = position.ceil() as usize;
                        Some(sorted[a] + (sorted[b] - sorted[a]) * (position - a as f64))
                    }
                    "CS_WMEAN" => {
                        let total = members.iter().map(|v| v.2).sum::<f64>();
                        (total > 0. && members.iter().all(|v| v.2 >= 0.))
                            .then(|| members.iter().map(|v| v.1 * v.2).sum::<f64>() / total)
                    }
                    "CS_TOPSHARE" => {
                        let total = members.iter().map(|v| v.1).sum::<f64>();
                        let mut sorted = members.iter().map(|v| v.1).collect::<Vec<_>>();
                        sorted.sort_by(|a, b| b.total_cmp(a));
                        (total > 0. && sorted.iter().all(|v| *v >= 0.)).then(|| {
                            sorted
                                .iter()
                                .take((q * members.len() as f64).ceil() as usize)
                                .sum::<f64>()
                                / total
                        })
                    }
                    "CS_CORR" | "CS_SPEARMAN" => {
                        let x = members.iter().map(|v| v.1).collect::<Vec<_>>();
                        let y = members.iter().map(|v| v.2).collect::<Vec<_>>();
                        let (x, y) = if name == "CS_SPEARMAN" {
                            (cross_section_ranks(&x), cross_section_ranks(&y))
                        } else {
                            (x, y)
                        };
                        let a = x.iter().sum::<f64>() / x.len() as f64;
                        let b = y.iter().sum::<f64>() / y.len() as f64;
                        let norm = (x.iter().map(|v| (v - a).powi(2)).sum::<f64>()
                            * y.iter().map(|v| (v - b).powi(2)).sum::<f64>())
                        .sqrt();
                        (norm > 0.).then(|| {
                            x.iter().zip(y).map(|(x, y)| (x - a) * (y - b)).sum::<f64>() / norm
                        })
                    }
                    "CS_RANK" => {
                        let x = members.iter().map(|v| v.1).collect::<Vec<_>>();
                        let ranks = cross_section_ranks(&x);
                        for (member, rank) in members.iter().zip(ranks) {
                            stocks[(member.0, day)] = rank / members.len() as f64;
                        }
                        None
                    }
                    "CS_ZSCORE" => {
                        if let Some(sd) = variance.map(f64::sqrt).filter(|v| *v > 0.) {
                            for member in members {
                                stocks[(member.0, day)] = (member.1 - mean) / sd;
                            }
                        }
                        None
                    }
                    _ => unreachable!(),
                }
                .filter(|v| v.is_finite());
                if let Some(value) = value {
                    if individual {
                        for member in members {
                            stocks[(member.0, day)] = value;
                        }
                    } else {
                        market[day] = value;
                    }
                }
            }
        }
        Ok(if individual {
            PanelValue::Stocks(Arc::new(stocks))
        } else {
            PanelValue::Market(Arc::new(market))
        })
    }
}

pub fn cross_section_ranks(values: &[f64]) -> Vec<f64> {
    let mut order = (0..values.len()).collect::<Vec<_>>();
    order.sort_by(|&a, &b| values[a].total_cmp(&values[b]));
    let mut ranks = vec![0.; values.len()];
    let mut start = 0;
    while start < order.len() {
        let mut end = start + 1;
        while end < order.len() && values[order[end]] - values[order[start]] < 1e-12 {
            end += 1;
        }
        for &index in &order[start..end] {
            ranks[index] = (start + 1 + end) as f64 / 2.;
        }
        start = end;
    }
    ranks
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::validation::parse_expression_program;

    struct Source {
        stocks: usize,
        dates: usize,
        absent_day: Option<usize>,
    }

    impl PanelSource for Source {
        fn eval_stock(
            &mut self,
            _: &Expr,
            _: &HashMap<String, PanelValue>,
        ) -> Result<PanelValue, String> {
            panic!("a prepared panel identifier must not run through stock evaluation")
        }
        fn stock_count(&self) -> usize {
            self.stocks
        }
        fn date_count(&self) -> usize {
            self.dates
        }
        fn present(&self, _: usize, day: usize) -> bool {
            self.absent_day != Some(day)
        }
    }

    #[test]
    fn panel_aggregates_compute_cross_sections_without_polluting_vars() {
        let mut rt = PanelRuntime::new(Source {
            stocks: 2,
            dates: 2,
            absent_day: None,
        });
        rt.vars.insert(
            "X".into(),
            PanelValue::Stocks(Arc::new(StockMatrix::from_rows(&[
                &[1., f64::NAN],
                &[3., 2.],
            ]))),
        );

        let rank = rt
            .eval_program(&parse_expression_program("CS_RANK(X)").unwrap())
            .unwrap();
        assert_eq!(rank.at(0, 0), Some(0.5));
        assert_eq!(rank.at(1, 0), Some(1.));
        assert_eq!(rank.at(0, 1), None);

        let mean = rt
            .eval_program(&parse_expression_program("CS_MEAN(X)").unwrap())
            .unwrap();
        assert_eq!(mean.at(0, 0), Some(2.));
        assert_eq!(mean.at(0, 1), Some(2.));

        let doubled = rt
            .eval_program(&parse_expression_program("CS_MEAN(X)+CS_MEAN(X)").unwrap())
            .unwrap();
        assert_eq!(doubled.at(0, 0), Some(4.));
        assert_eq!(doubled.at(0, 1), Some(4.));

        assert_eq!(rt.vars.len(), 1);
        assert!(rt.vars.contains_key("X"));
    }

    #[test]
    fn new_market_operators_rank_groups_once() {
        let mut rt = PanelRuntime::new(Source {
            stocks: 6,
            dates: 2,
            absent_day: None,
        });
        rt.vars.insert(
            "X".into(),
            PanelValue::Stocks(Arc::new(StockMatrix::from_rows(&[
                &[1., 2.],
                &[1., 2.],
                &[1., 2.],
                &[2., 2.],
                &[3., 2.],
                &[99., 99.],
            ]))),
        );
        rt.vars.insert(
            "G".into(),
            PanelValue::Stocks(Arc::new(StockMatrix::from_rows(&[
                &[1.; 2],
                &[1.; 2],
                &[1.; 2],
                &[2.; 2],
                &[3.; 2],
                &[f64::NAN; 2],
            ]))),
        );
        let result = rt
            .eval_program(&parse_expression_program("CS_GROUP_RANK(X,1,G)").unwrap())
            .unwrap();
        for stock in 0..3 {
            assert_eq!(result.at(stock, 0), Some(1. / 3.));
        }
        assert_eq!(result.at(3, 0), Some(2. / 3.));
        assert_eq!(result.at(4, 0), Some(1.));
        assert_eq!(result.at(5, 0), None);
        assert_eq!(result.at(0, 1), Some(2. / 3.));
        assert!(
            rt.eval_program(&parse_expression_program("CS_GROUP_RANK(X,1)").unwrap())
                .is_err()
        );
        let PanelValue::Stocks(values) = rt.vars.get_mut("X").unwrap() else {
            unreachable!()
        };
        Arc::make_mut(values)[(0, 0)] = 2.;
        assert!(
            rt.eval_program(&parse_expression_program("CS_GROUP_RANK(X,1,G)").unwrap())
                .is_err()
        );
    }

    #[test]
    fn cross_section_summary_and_quantile_invariants() {
        // Day 0: [10, 20, 30, 40], Day 1: constant [5, 5, 5, 5], Day 2: absent
        let mut rt = PanelRuntime::new(Source {
            stocks: 4,
            dates: 3,
            absent_day: Some(2),
        });
        rt.vars.insert(
            "X".into(),
            PanelValue::Stocks(Arc::new(StockMatrix::from_rows(&[
                &[10., 5., 10.],
                &[20., 5., 20.],
                &[30., 5., 30.],
                &[40., 5., 40.],
            ]))),
        );

        let sum = rt
            .eval_program(&parse_expression_program("CS_SUM(X)").unwrap())
            .unwrap();
        assert_eq!(sum.at(0, 0), Some(100.));
        assert_eq!(sum.at(0, 2), None);

        let count_all = rt
            .eval_program(&parse_expression_program("CS_COUNT(X)").unwrap())
            .unwrap();
        assert_eq!(count_all.at(0, 0), Some(4.));
        assert_eq!(count_all.at(0, 2), None);

        let count_filtered = rt
            .eval_program(&parse_expression_program("CS_COUNT(X, 0)").unwrap())
            .unwrap();
        assert_eq!(count_filtered.at(0, 0), Some(0.));
        assert_eq!(count_filtered.at(0, 2), None);

        let min = rt
            .eval_program(&parse_expression_program("CS_MIN(X)").unwrap())
            .unwrap();
        let max = rt
            .eval_program(&parse_expression_program("CS_MAX(X)").unwrap())
            .unwrap();
        let median = rt
            .eval_program(&parse_expression_program("CS_MEDIAN(X)").unwrap())
            .unwrap();
        assert_eq!(min.at(0, 0), Some(10.));
        assert_eq!(max.at(0, 0), Some(40.));
        assert_eq!(median.at(0, 0), Some(25.));

        let qs: Vec<f64> = [0.0, 0.25, 0.5, 0.75, 1.0]
            .into_iter()
            .map(|q| {
                rt.eval_program(&parse_expression_program(&format!("CS_QUANTILE(X, {q})")).unwrap())
                    .unwrap()
                    .at(0, 0)
                    .unwrap()
            })
            .collect();
        assert_eq!(qs[0], min.at(0, 0).unwrap());
        assert_eq!(qs[2], median.at(0, 0).unwrap());
        assert_eq!(qs[4], max.at(0, 0).unwrap());
        assert!(qs.windows(2).all(|w| w[0] <= w[1]));

        let var = rt
            .eval_program(&parse_expression_program("CS_VAR(X)").unwrap())
            .unwrap();
        let std = rt
            .eval_program(&parse_expression_program("CS_STD(X)").unwrap())
            .unwrap();
        assert!((std.at(0, 0).unwrap().powi(2) - var.at(0, 0).unwrap()).abs() < 1e-10);
        assert_eq!(var.at(0, 1), Some(0.));
        assert_eq!(std.at(0, 1), Some(0.));

        let z = rt
            .eval_program(&parse_expression_program("CS_ZSCORE(X)").unwrap())
            .unwrap();
        let z0: Vec<f64> = (0..4).map(|s| z.at(s, 0).unwrap()).collect();
        let z_mean = z0.iter().sum::<f64>() / 4.0;
        let z_var = z0.iter().map(|v| (v - z_mean).powi(2)).sum::<f64>() / 3.0;
        assert!(z_mean.abs() < 1e-12);
        assert!((z_var - 1.0).abs() < 1e-12);
        assert_eq!(z.at(0, 1), None);
    }

    #[test]
    fn cross_section_corr_spearman_wmean_and_topshare_invariants() {
        let mut rt = PanelRuntime::new(Source {
            stocks: 4,
            dates: 1,
            absent_day: None,
        });
        rt.vars.insert(
            "X".into(),
            PanelValue::Stocks(Arc::new(StockMatrix::from_rows(&[
                &[1.],
                &[2.],
                &[3.],
                &[4.],
            ]))),
        );
        rt.vars.insert(
            "NEG_X".into(),
            PanelValue::Stocks(Arc::new(StockMatrix::from_rows(&[
                &[-1.],
                &[-2.],
                &[-3.],
                &[-4.],
            ]))),
        );
        rt.vars.insert(
            "MONO".into(),
            PanelValue::Stocks(Arc::new(StockMatrix::from_rows(&[
                &[1.],
                &[4.],
                &[9.],
                &[100.],
            ]))),
        );
        rt.vars.insert(
            "W_EQ".into(),
            PanelValue::Stocks(Arc::new(StockMatrix::from_rows(&[
                &[2.],
                &[2.],
                &[2.],
                &[2.],
            ]))),
        );
        rt.vars.insert(
            "W_LAST".into(),
            PanelValue::Stocks(Arc::new(StockMatrix::from_rows(&[
                &[0.],
                &[0.],
                &[0.],
                &[5.],
            ]))),
        );

        let corr_id = rt
            .eval_program(&parse_expression_program("CS_CORR(X, X)").unwrap())
            .unwrap()
            .at(0, 0)
            .unwrap();
        let corr_neg = rt
            .eval_program(&parse_expression_program("CS_CORR(X, NEG_X)").unwrap())
            .unwrap()
            .at(0, 0)
            .unwrap();
        let corr_mono = rt
            .eval_program(&parse_expression_program("CS_CORR(X, MONO)").unwrap())
            .unwrap()
            .at(0, 0)
            .unwrap();
        let spearman_mono = rt
            .eval_program(&parse_expression_program("CS_SPEARMAN(X, MONO)").unwrap())
            .unwrap()
            .at(0, 0)
            .unwrap();
        let spearman_neg = rt
            .eval_program(&parse_expression_program("CS_SPEARMAN(X, NEG_X)").unwrap())
            .unwrap()
            .at(0, 0)
            .unwrap();
        assert!((corr_id - 1.0).abs() < 1e-12);
        assert!((corr_neg + 1.0).abs() < 1e-12);
        assert!(corr_mono < 1.0);
        assert!((spearman_mono - 1.0).abs() < 1e-12);
        assert!((spearman_neg + 1.0).abs() < 1e-12);

        let mean = rt
            .eval_program(&parse_expression_program("CS_MEAN(X)").unwrap())
            .unwrap()
            .at(0, 0)
            .unwrap();
        let wmean_eq = rt
            .eval_program(&parse_expression_program("CS_WMEAN(X, W_EQ)").unwrap())
            .unwrap()
            .at(0, 0)
            .unwrap();
        let wmean_last = rt
            .eval_program(&parse_expression_program("CS_WMEAN(X, W_LAST)").unwrap())
            .unwrap()
            .at(0, 0)
            .unwrap();
        assert!((wmean_eq - mean).abs() < 1e-12);
        assert!((wmean_last - 4.0).abs() < 1e-12);
        assert_eq!(
            rt.eval_program(&parse_expression_program("CS_WMEAN(X, NEG_X)").unwrap())
                .unwrap()
                .at(0, 0),
            None
        );

        let ts_quarter = rt
            .eval_program(&parse_expression_program("CS_TOPSHARE(X, 0.25)").unwrap())
            .unwrap()
            .at(0, 0)
            .unwrap();
        let ts_half = rt
            .eval_program(&parse_expression_program("CS_TOPSHARE(X, 0.5)").unwrap())
            .unwrap()
            .at(0, 0)
            .unwrap();
        let ts_all = rt
            .eval_program(&parse_expression_program("CS_TOPSHARE(X, 1.0)").unwrap())
            .unwrap()
            .at(0, 0)
            .unwrap();
        assert!((0.0..=1.0).contains(&ts_quarter));
        assert!(ts_quarter <= ts_half && ts_half <= ts_all);
        assert!((ts_quarter - 0.4).abs() < 1e-12);
        assert!((ts_all - 1.0).abs() < 1e-12);
    }
}
