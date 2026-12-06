//! Read-only SQL over a tenant's tables (the SQL page, the AI SRE, the pages' own queries).
//!
//! `check` accepts exactly one `SELECT` that reads only the tables of `SqlTable::ALL` (and its own
//! `WITH` names): no other statements, no table functions, no other tables. `run` exposes each table
//! as its files limited to the query's time range `[start, end)` and runs the query with `DataFusion`
//! (`DuckDB`'s SQL dialect, plus the `DuckDB` functions Leasyd's SQL uses: `duckdb_compat`), with
//! DDL, DML and other statements off. At most `SQL_MAX_ROWS` rows come back.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use datafusion::execution::context::{SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::sqlparser::ast::{Query, Statement, TableFactor, Visit, Visitor};
use datafusion::sql::sqlparser::dialect::DuckDbDialect;
use datafusion::sql::sqlparser::parser::Parser;
use leasyd_query::{FileRef, QueryError};
use leasyd_schema::SqlTable;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Stores, table, udf};

/// Longest SQL accepted.
pub const SQL_MAX_LENGTH: usize = 20_000;
/// Files read at once (each file costs S3 round trips, however small).
pub const SQL_READ_PARALLEL: usize = 64;
/// Most rows an answer holds (more and it is marked truncated).
pub const SQL_MAX_ROWS: usize = 10_000;

fn bad(msg: impl Into<String>) -> QueryError {
    QueryError::Bad(msg.into())
}

fn tables_list() -> String {
    SqlTable::ALL
        .iter()
        .map(|t| t.name)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Walks a query: the tables it reads, its own `WITH` names, and anything not allowed.
#[derive(Default)]
struct Reads {
    ctes: BTreeSet<String>,
    tables: BTreeSet<SqlTable>,
    names: Vec<String>,
    refused: Option<String>,
}

impl Visitor for Reads {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                self.ctes.insert(cte.alias.name.value.to_lowercase());
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<()> {
        let function = match factor {
            TableFactor::Table { args, .. } => args.is_some(),
            TableFactor::TableFunction { .. }
            | TableFactor::Function { .. }
            | TableFactor::JsonTable { .. }
            | TableFactor::OpenJsonTable { .. }
            | TableFactor::XmlTable { .. } => true,
            _ => false,
        };
        if function {
            self.refused = Some(format!(
                "table functions (read_csv, read_parquet, ...) are not allowed; query {}",
                tables_list()
            ));
            return ControlFlow::Break(());
        }
        if let TableFactor::Table { name, .. } = factor {
            self.names.push(name.to_string());
        }
        ControlFlow::Continue(())
    }
}

/// The tables one read-only `SELECT` reads; refuses anything else.
///
/// # Errors
/// Not exactly one `SELECT`, a table function, or a table that isn't one of `SqlTable::ALL`.
pub fn check(sql: &str) -> Result<Vec<SqlTable>, QueryError> {
    if sql.trim().is_empty() {
        return Err(bad("sql must be a query"));
    }
    if sql.len() > SQL_MAX_LENGTH {
        return Err(bad(format!(
            "the query is too long ({SQL_MAX_LENGTH} characters at most)"
        )));
    }
    let statements = Parser::parse_sql(&DuckDbDialect {}, sql).map_err(|e| bad(format!("bad SQL: {e}")))?;
    let [statement] = statements.as_slice() else {
        return Err(bad("give exactly one SELECT query"));
    };
    if !matches!(statement, Statement::Query(_)) {
        return Err(bad("only one SELECT query is allowed"));
    }
    let mut reads = Reads::default();
    let _ = statement.visit(&mut reads);
    if let Some(why) = reads.refused {
        return Err(bad(why));
    }
    for name in &reads.names {
        let plain = !name.contains('.') && !name.contains('"');
        match SqlTable::named(name) {
            Some(t) if plain => {
                reads.tables.insert(t);
            }
            _ if plain && reads.ctes.contains(&name.to_lowercase()) => {}
            _ => {
                return Err(bad(format!(
                    "unknown table {name:?}; the tables are {}",
                    tables_list()
                )));
            }
        }
    }
    Ok(reads.tables.into_iter().collect())
}

/// A SQL query for one worker: the query, its time range, and per table the files to read.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SqlRequest {
    /// The tenant (files are read as this tenant).
    pub tenant: String,
    /// The query.
    pub sql: String,
    /// Start of the time range (RFC 3339), inclusive.
    pub start: String,
    /// End of the time range (RFC 3339), exclusive.
    pub end: String,
    /// Per table (`SqlTable::name`), its files.
    pub tables: BTreeMap<String, Vec<FileRef>>,
}

/// A SQL answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SqlAnswer {
    /// Column names.
    pub columns: Vec<String>,
    /// Rows (times as text, maps as objects).
    pub rows: Vec<Vec<Value>>,
    /// More rows than `SQL_MAX_ROWS`.
    #[serde(default)]
    pub truncated: bool,
}

fn engine(e: impl std::fmt::Display) -> QueryError {
    QueryError::Engine(e.to_string())
}

/// A time as `DuckDB` compares it with `ts` (UTC, no zone).
fn naive(ts: &str) -> Result<String, QueryError> {
    let t = chrono::DateTime::parse_from_rfc3339(ts).map_err(|e| bad(format!("bad time {ts:?}: {e}")))?;
    Ok(format!(
        "TIMESTAMP '{}'",
        t.with_timezone(&chrono::Utc).format("%Y-%m-%d %H:%M:%S%.6f")
    ))
}

/// Runs a checked query over the request's files.
///
/// # Errors
/// A refused query (`check`), or one that fails to plan or run (`QueryError::Bad` with the reason).
pub async fn run(req: &SqlRequest, stores: &Stores) -> Result<SqlAnswer, QueryError> {
    check(&req.sql)?;
    let mut config = SessionConfig::new().with_target_partitions(8);
    config.options_mut().sql_parser.dialect = datafusion::common::config::Dialect::DuckDB;
    let ctx = SessionContext::new_with_config(config);
    for (base, store) in stores {
        ctx.register_object_store(&url::Url::parse(base).map_err(engine)?, Arc::clone(store));
    }
    for f in udf::all().into_iter().chain(crate::duckdb_compat::scalars()) {
        ctx.register_udf(f);
    }
    for f in crate::duckdb_compat::aggregates() {
        ctx.register_udaf(f);
    }
    let (start, end) = (naive(&req.start)?, naive(&req.end)?);
    for t in SqlTable::ALL {
        let parts: Vec<table::Part> = req
            .tables
            .get(t.name)
            .map(|fs| fs.iter().map(crate::part_of).collect())
            .unwrap_or_default();
        // Many small files: read up to SQL_READ_PARALLEL at once (one worker reads them all).
        let streams = parts.len().clamp(1, SQL_READ_PARALLEL);
        let hidden = format!("_files_{}", t.name);
        ctx.register_table(
            hidden.as_str(),
            Arc::new(table::PartsTable::new(t.schema(), parts, streams)),
        )
        .map_err(engine)?;
        // The table as the query sees it: its rows in [start, end).
        let view = ctx
            .sql(&format!(
                "SELECT * FROM {hidden} WHERE \"ts\" >= {start} AND \"ts\" < {end}"
            ))
            .await
            .map_err(engine)?
            .into_view();
        ctx.register_table(t.name, view).map_err(engine)?;
    }
    let options = SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_statements(false);
    let df = ctx
        .sql_with_options(&req.sql, options)
        .await
        .map_err(|e| bad(first_line(&e.to_string())))?;
    let schema = df.schema().as_arrow().clone();
    let batches = df
        .limit(0, Some(SQL_MAX_ROWS + 1))
        .map_err(engine)?
        .collect()
        .await
        .map_err(|e| bad(first_line(&e.to_string())))?;
    let mut rows = crate::json::rows(&batches);
    let truncated = rows.len() > SQL_MAX_ROWS;
    rows.truncate(SQL_MAX_ROWS);
    Ok(SqlAnswer {
        columns: schema.fields().iter().map(|f| f.name().clone()).collect(),
        rows,
        truncated,
    })
}

fn first_line(text: &str) -> String {
    text.lines()
        .next()
        .unwrap_or_default()
        .chars()
        .take(500)
        .collect()
}
