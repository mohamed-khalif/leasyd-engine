//! `DuckDB` functions Leasyd's SQL uses that `DataFusion` lacks or names differently, so the pages',
//! the AI SRE's and users' queries keep working (the SQL golden test runs them all). Each is
//! rewritten into `DataFusion`'s own functions before the query runs:
//!
//! - `time_bucket(interval, ts [, origin])` -> `date_bin(interval, ts, origin)`, origin by default
//!   2000-01-03 00:00 (a Monday, as `DuckDB`'s).
//! - `strftime(ts, format)` -> `to_char(ts, format)` (both take `%` formats).
//! - `list(x)` -> `array_agg(x)`.
//! - `arg_max(x, by)` / `arg_min(x, by)` -> `last_value(x ORDER BY by)` / `first_value(x ORDER BY by)`,
//!   ignoring rows where `x` or `by` is NULL, as `DuckDB` does.

use arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{Result, ScalarValue, exec_err, plan_err};
use datafusion::functions::datetime::expr_fn::{date_bin, to_char};
use datafusion::functions_aggregate::first_last::{first_value_udaf, last_value_udaf};
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::function::{AccumulatorArgs, AggregateFunctionSimplification, StateFieldsArgs};
use datafusion::logical_expr::simplify::{ExprSimplifyResult, SimplifyContext};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, Expr, ExprFunctionExt, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility, lit,
};

/// Scalar functions to register for SQL.
#[must_use]
pub fn scalars() -> Vec<ScalarUDF> {
    vec![
        ScalarUDF::from(Rewrite::new("time_bucket", 2, 3)),
        ScalarUDF::from(Rewrite::new("strftime", 2, 2)),
    ]
}

/// Aggregate functions to register for SQL.
#[must_use]
pub fn aggregates() -> Vec<AggregateUDF> {
    vec![
        AggregateUDF::from(ArgBy::new("arg_max", true)),
        AggregateUDF::from(ArgBy::new("arg_min", false)),
        (*datafusion::functions_aggregate::array_agg::array_agg_udaf())
            .clone()
            .with_aliases(["list"]),
    ]
}

/// A scalar function that only exists to be rewritten (`simplify`).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Rewrite {
    name: &'static str,
    min_args: usize,
    max_args: usize,
    signature: Signature,
}

impl Rewrite {
    fn new(name: &'static str, min_args: usize, max_args: usize) -> Self {
        Self {
            name,
            min_args,
            max_args,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

fn take(args: &mut Vec<Expr>) -> Expr {
    args.pop().unwrap_or_else(|| lit(ScalarValue::Null))
}

impl ScalarUDFImpl for Rewrite {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        if args.len() < self.min_args || args.len() > self.max_args {
            return plan_err!(
                "{} takes {} to {} arguments",
                self.name,
                self.min_args,
                self.max_args
            );
        }
        Ok(match self.name {
            "strftime" => DataType::Utf8,
            _ => args[1].clone(),
        })
    }

    fn simplify(&self, mut args: Vec<Expr>, _info: &SimplifyContext) -> Result<ExprSimplifyResult> {
        Ok(ExprSimplifyResult::Simplified(if self.name == "time_bucket" {
            let origin = if args.len() == 3 {
                take(&mut args)
            } else {
                lit(ScalarValue::TimestampNanosecond(
                    Some(946_857_600_000_000_000),
                    None,
                )) // 2000-01-03
            };
            let source = take(&mut args);
            let stride = take(&mut args);
            date_bin(stride, source, origin)
        } else {
            let format = take(&mut args);
            let time = take(&mut args);
            to_char(time, format)
        }))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("{} is rewritten before it runs", self.name)
    }
}

/// `arg_max` / `arg_min`: rewritten to `last_value` / `first_value` ordered by the second argument.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ArgBy {
    name: &'static str,
    max: bool,
    signature: Signature,
}

impl ArgBy {
    fn new(name: &'static str, max: bool) -> Self {
        Self {
            name,
            max,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for ArgBy {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(args[0].clone())
    }

    fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        exec_err!("{} is rewritten before it runs", self.name)
    }

    fn state_fields(&self, _args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        exec_err!("{} is rewritten before it runs", self.name)
    }

    fn simplify(&self) -> Option<AggregateFunctionSimplification> {
        let max = self.max;
        Some(Box::new(move |f: AggregateFunction, _info| {
            let mut args = f.params.args;
            let (Some(by), Some(x)) = (args.pop(), args.pop()) else {
                return plan_err!("arg_max / arg_min take two arguments");
            };
            let both = x.clone().is_not_null().and(by.clone().is_not_null());
            let filter = match f.params.filter {
                Some(old) => old.and(both),
                None => both,
            };
            let udaf = if max {
                last_value_udaf()
            } else {
                first_value_udaf()
            };
            udaf.call(vec![x])
                .order_by(vec![by.sort(true, false)])
                .filter(filter)
                .build()
        }))
    }
}
