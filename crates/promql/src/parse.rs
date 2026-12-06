//! `PromQL` text -> syntax tree, with the current engine's tokens, precedence and messages.

use crate::PromQLError;

/// Most characters in one query.
pub const MAX_LENGTH: usize = 10_000;
/// Most series selectors in one query.
pub const MAX_SELECTORS: usize = 20;

/// Aggregation operators.
pub const AGG_OPS: [&str; 11] = [
    "sum", "avg", "min", "max", "count", "group", "topk", "bottomk", "quantile", "stddev", "stdvar",
];
/// Functions over a range vector.
pub const RANGE_FNS: [&str; 9] = [
    "rate",
    "increase",
    "irate",
    "avg_over_time",
    "min_over_time",
    "max_over_time",
    "sum_over_time",
    "count_over_time",
    "last_over_time",
];
/// Functions of one number.
pub const MATH_FNS: [&str; 9] = [
    "abs", "ceil", "floor", "sqrt", "exp", "ln", "log2", "log10", "sgn",
];
/// Other functions.
pub const OTHER_FNS: [&str; 8] = [
    "histogram_quantile",
    "clamp",
    "clamp_min",
    "clamp_max",
    "round",
    "scalar",
    "vector",
    "time",
];
/// Comparison operators.
pub const COMPARISONS: [&str; 6] = ["==", "!=", "<", ">", "<=", ">="];

fn precedence(op: &str) -> Option<u8> {
    Some(match op {
        "or" => 1,
        "and" | "unless" => 2,
        "==" | "!=" | "<" | ">" | "<=" | ">=" => 3,
        "+" | "-" => 4,
        "*" | "/" | "%" => 5,
        "^" => 6,
        _ => return None,
    })
}

/// A label matcher: label, operator (`=`, `!=`, `=~`, `!~`), value.
pub type Matcher = (String, String, String);

/// A series selector.
#[derive(Debug, Clone, PartialEq)]
pub struct Selector {
    /// Its matchers (the metric name as `__name__`).
    pub matchers: Vec<Matcher>,
    /// A range in seconds (`x[5m]`).
    pub range: Option<f64>,
    /// An offset in seconds.
    pub offset: f64,
}

/// `on(...)` / `ignoring(...)` and `bool` of a binary operator.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Modifiers {
    /// `bool` after a comparison.
    pub bool_: bool,
    /// `on` or `ignoring`, and its labels.
    pub matching: Option<(String, Vec<String>)>,
}

/// A syntax tree node.
#[derive(Debug, Clone, PartialEq)]
pub enum Node {
    /// A number.
    Num(f64),
    /// A string.
    Str(String),
    /// `-x`.
    Neg(Box<Node>),
    /// A series selector.
    Selector(Selector),
    /// A function call.
    Call(String, Vec<Node>),
    /// An aggregation: operator, its expression, its parameter, `by`/`without` and labels.
    Agg {
        /// The operator.
        op: String,
        /// What it aggregates.
        expr: Box<Node>,
        /// `topk`/`bottomk`/`quantile`'s parameter.
        param: Option<Box<Node>>,
        /// `by` or `without`, and the labels.
        grouping: Option<(String, Vec<String>)>,
    },
    /// A binary operation.
    Binary {
        /// The operator.
        op: String,
        /// Left side.
        lhs: Box<Node>,
        /// Right side.
        rhs: Box<Node>,
        /// Its modifiers.
        modifiers: Modifiers,
    },
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Duration(f64),
    Number(f64),
    Str(String),
    Ident(String),
    Op(String),
    Eof,
}

impl Tok {
    fn text(&self) -> String {
        match self {
            Tok::Duration(d) | Tok::Number(d) => crate::fmt_number(*d),
            Tok::Str(s) | Tok::Ident(s) | Tok::Op(s) => format!("{s:?}").replace('"', "'"),
            Tok::Eof => "the end".into(),
        }
    }
}

fn err(msg: impl Into<String>) -> PromQLError {
    PromQLError(msg.into())
}

fn unit(text: &[char], i: usize) -> Option<(f64, usize)> {
    if text.get(i) == Some(&'m') && text.get(i + 1) == Some(&'s') {
        return Some((0.001, 2));
    }
    let secs = match text.get(i)? {
        's' => 1.0,
        'm' => 60.0,
        'h' => 3600.0,
        'd' => 86_400.0,
        'w' => 604_800.0,
        'y' => 31_536_000.0,
        _ => return None,
    };
    Some((secs, 1))
}

fn word_char(c: Option<&char>) -> bool {
    c.is_some_and(|c| c.is_ascii_alphanumeric() || *c == '_')
}

/// A duration (`5m`, `1h30m`) at `i`: its seconds and length.
fn duration(text: &[char], i: usize) -> Option<(f64, usize)> {
    let mut parts: Vec<(f64, usize)> = Vec::new(); // (total so far, end) after each part
    let (mut total, mut j) = (0.0, i);
    loop {
        let start = j;
        while text.get(j).is_some_and(char::is_ascii_digit) {
            j += 1;
        }
        if j == start {
            break;
        }
        let n: f64 = text[start..j].iter().collect::<String>().parse().ok()?;
        let Some((secs, len)) = unit(text, j) else { break };
        j += len;
        total += n * secs;
        parts.push((total, j));
    }
    // The longest run of parts not followed by a letter, digit or _.
    parts
        .into_iter()
        .rev()
        .find(|(_, end)| !word_char(text.get(*end)))
        .map(|(t, end)| (t, end - i))
}

fn number(text: &[char], i: usize) -> Option<(f64, usize)> {
    let s: String = text[i..].iter().collect();
    if (s.starts_with("0x") || s.starts_with("0X")) && s[2..].starts_with(|c: char| c.is_ascii_hexdigit()) {
        let hex: String = s[2..].chars().take_while(char::is_ascii_hexdigit).collect();
        #[allow(
            clippy::cast_precision_loss,
            reason = "as the current engine, float(int(v, 16))"
        )]
        return Some((u128::from_str_radix(&hex, 16).ok()? as f64, 2 + hex.len()));
    }
    let b = s.as_bytes();
    let mut j = 0;
    while j < b.len() && b[j].is_ascii_digit() {
        j += 1;
    }
    let int_digits = j;
    if j < b.len() && b[j] == b'.' {
        j += 1;
        while j < b.len() && b[j].is_ascii_digit() {
            j += 1;
        }
    }
    if int_digits == 0 && j <= 1 {
        return None; // neither digits nor .digits
    }
    if j < b.len() && (b[j] == b'e' || b[j] == b'E') {
        let mut k = j + 1;
        if k < b.len() && (b[k] == b'+' || b[k] == b'-') {
            k += 1;
        }
        let digits = k;
        while k < b.len() && b[k].is_ascii_digit() {
            k += 1;
        }
        if k > digits {
            j = k;
        }
    }
    Some((s[..j].parse().ok()?, j))
}

fn unquote(raw: &str) -> Result<String, PromQLError> {
    if let Some(inner) = raw.strip_prefix('`') {
        return Ok(inner.trim_end_matches('`').to_owned());
    }
    let inner = &raw[1..raw.len() - 1];
    let fixed = inner
        .replace("\\\"", "\"")
        .replace("\\'", "'")
        .replace('"', "\\\"");
    serde_json::from_str(&format!("\"{fixed}\"")).map_err(|_| err(format!("bad string {raw}")))
}

fn string(text: &[char], i: usize) -> Option<usize> {
    let q = text[i];
    if q == '`' {
        return text[i + 1..].iter().position(|&c| c == '`').map(|p| p + 2);
    }
    let mut j = i + 1;
    while j < text.len() {
        match text[j] {
            '\\' => j += 2,
            c if c == q => return Some(j + 1 - i),
            _ => j += 1,
        }
    }
    None
}

fn tokenize(src: &str) -> Result<Vec<(Tok, usize)>, PromQLError> {
    let text: Vec<char> = src.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < text.len() {
        let c = text[i];
        if c.is_whitespace() {
            i += 1;
            continue;
        }
        if c == '#' {
            while i < text.len() && text[i] != '\n' {
                i += 1;
            }
            continue;
        }
        if let Some((secs, len)) = duration(&text, i) {
            out.push((Tok::Duration(secs), i));
            i += len;
            continue;
        }
        if (c.is_ascii_digit() || (c == '.' && text.get(i + 1).is_some_and(char::is_ascii_digit)))
            && let Some((n, len)) = number(&text, i)
        {
            {
                out.push((Tok::Number(n), i));
                i += len;
                continue;
            }
        }
        if matches!(c, '"' | '\'' | '`') {
            let len = string(&text, i)
                .ok_or_else(|| err(format!("unexpected character {c:?} at position {}", i + 1)))?;
            let raw: String = text[i..i + len].iter().collect();
            out.push((Tok::Str(unquote(&raw)?), i));
            i += len;
            continue;
        }
        if c.is_ascii_alphabetic() || c == '_' || c == ':' {
            let mut j = i + 1;
            while j < text.len() && (text[j].is_ascii_alphanumeric() || matches!(text[j], '_' | ':' | '.')) {
                j += 1;
            }
            let word: String = text[i..j].iter().collect();
            let lower = word.to_lowercase();
            out.push((
                if lower == "inf" {
                    Tok::Number(f64::INFINITY)
                } else if lower == "nan" {
                    Tok::Number(f64::NAN)
                } else {
                    Tok::Ident(word)
                },
                i,
            ));
            i = j;
            continue;
        }
        let two: String = text[i..(i + 2).min(text.len())].iter().collect();
        if ["=~", "!~", "==", "!=", "<=", ">="].contains(&two.as_str()) {
            out.push((Tok::Op(two), i));
            i += 2;
            continue;
        }
        if "-+*/%^<>=(){}[],".contains(c) {
            out.push((Tok::Op(c.to_string()), i));
            i += 1;
            continue;
        }
        return Err(err(format!("unexpected character {c:?} at position {}", i + 1)));
    }
    out.push((Tok::Eof, text.len()));
    Ok(out)
}

struct Parser {
    toks: Vec<(Tok, usize)>,
    i: usize,
    selectors: usize,
}

impl Parser {
    fn peek_at(&self, k: usize) -> &(Tok, usize) {
        &self.toks[(self.i + k).min(self.toks.len() - 1)]
    }

    fn peek(&self) -> &(Tok, usize) {
        self.peek_at(0)
    }

    fn pos(&self) -> usize {
        self.peek().1 + 1
    }

    fn is_op(&self, v: &str) -> bool {
        matches!(&self.peek().0, Tok::Op(o) if o == v)
    }

    fn is_ident(&self, v: &str) -> bool {
        matches!(&self.peek().0, Tok::Ident(o) if o == v)
    }

    fn next(&mut self) -> Tok {
        let t = self.peek().0.clone();
        self.i += 1;
        t
    }

    fn expect_op(&mut self, v: &str) -> Result<(), PromQLError> {
        if self.is_op(v) {
            self.i += 1;
            return Ok(());
        }
        Err(err(format!(
            "expected {v} but found {} at position {}",
            self.peek().0.text(),
            self.pos()
        )))
    }

    fn binop(&self) -> Option<String> {
        match &self.peek().0 {
            Tok::Op(o) if precedence(o).is_some() => Some(o.clone()),
            Tok::Ident(o) if matches!(o.as_str(), "and" | "or" | "unless") => Some(o.clone()),
            _ => None,
        }
    }

    fn expr(&mut self, min_prec: u8) -> Result<Node, PromQLError> {
        let mut lhs = self.unary()?;
        loop {
            let Some(op) = self.binop() else { return Ok(lhs) };
            let prec = precedence(&op).unwrap_or(0);
            if prec < min_prec {
                return Ok(lhs);
            }
            self.i += 1;
            let mut modifiers = Modifiers::default();
            if self.is_ident("bool") {
                if !COMPARISONS.contains(&op.as_str()) {
                    return Err(err("bool is only for comparisons"));
                }
                self.i += 1;
                modifiers.bool_ = true;
            }
            if self.is_ident("on") || self.is_ident("ignoring") {
                let Tok::Ident(how) = self.next() else {
                    unreachable!()
                };
                modifiers.matching = Some((how, self.label_list()?));
                if self.is_ident("group_left") || self.is_ident("group_right") {
                    return Err(err("group_left / group_right are not supported yet"));
                }
            }
            let rhs = self.expr(prec + u8::from(op != "^"))?;
            lhs = Node::Binary {
                op,
                lhs: Box::new(lhs),
                rhs: Box::new(rhs),
                modifiers,
            };
        }
    }

    fn unary(&mut self) -> Result<Node, PromQLError> {
        if self.is_op("-") || self.is_op("+") {
            let neg = self.is_op("-");
            self.i += 1;
            let e = self.unary()?;
            return Ok(if neg { Node::Neg(Box::new(e)) } else { e });
        }
        let p = self.primary()?;
        self.postfix(p)
    }

    fn postfix(&mut self, mut e: Node) -> Result<Node, PromQLError> {
        loop {
            if self.is_op("[") {
                self.i += 1;
                let Tok::Duration(d) = self.peek().0.clone() else {
                    return Err(err(format!(
                        "expected duration but found {} at position {}",
                        self.peek().0.text(),
                        self.pos()
                    )));
                };
                self.i += 1;
                if matches!(&self.peek().0, Tok::Ident(s) if s.starts_with(':')) {
                    return Err(err("subqueries are not supported yet"));
                }
                self.expect_op("]")?;
                match &mut e {
                    Node::Selector(s) if s.range.is_none() => s.range = Some(d),
                    _ => return Err(err("a range [..] goes right after a series selector")),
                }
            } else if self.is_ident("offset") {
                self.i += 1;
                let neg = if self.is_op("-") {
                    self.i += 1;
                    -1.0
                } else {
                    1.0
                };
                let Tok::Duration(d) = self.peek().0.clone() else {
                    return Err(err(format!(
                        "expected duration but found {} at position {}",
                        self.peek().0.text(),
                        self.pos()
                    )));
                };
                self.i += 1;
                match &mut e {
                    Node::Selector(s) => s.offset = d * neg,
                    _ => return Err(err("offset goes right after a series selector")),
                }
            } else {
                return Ok(e);
            }
        }
    }

    fn label_list(&mut self) -> Result<Vec<String>, PromQLError> {
        self.expect_op("(")?;
        let mut out = Vec::new();
        while !self.is_op(")") {
            let pos = self.pos();
            match self.next() {
                Tok::Ident(s) | Tok::Str(s) => out.push(s),
                _ => return Err(err(format!("expected a label name at position {pos}"))),
            }
            if !self.is_op(")") {
                self.expect_op(",")?;
            }
        }
        self.expect_op(")")?;
        Ok(out)
    }

    fn primary(&mut self) -> Result<Node, PromQLError> {
        let (tok, pos) = self.peek().clone();
        match tok {
            Tok::Number(n) => {
                self.i += 1;
                Ok(Node::Num(n))
            }
            Tok::Str(s) => {
                self.i += 1;
                Ok(Node::Str(s))
            }
            Tok::Duration(_) => Err(err(format!("unexpected duration at position {}", pos + 1))),
            Tok::Op(o) if o == "(" => {
                self.i += 1;
                let e = self.expr(0)?;
                self.expect_op(")")?;
                Ok(e)
            }
            Tok::Op(o) if o == "{" => self.selector(None),
            Tok::Ident(name) => {
                let next = &self.peek_at(1).0;
                let opens = matches!(next, Tok::Op(o) if o == "(");
                let grouping = matches!(next, Tok::Ident(o) if o == "by" || o == "without");
                if AGG_OPS.contains(&name.as_str()) && (opens || grouping) {
                    return self.aggregation();
                }
                if opens {
                    return self.call();
                }
                self.i += 1;
                self.selector(Some(name))
            }
            Tok::Eof => Err(err("it ends too early (a bracket or argument is missing)")),
            other @ Tok::Op(_) => Err(err(format!(
                "unexpected {} at position {}",
                other.text(),
                pos + 1
            ))),
        }
    }

    fn grouping(&mut self) -> Result<Option<(String, Vec<String>)>, PromQLError> {
        if self.is_ident("by") || self.is_ident("without") {
            let Tok::Ident(how) = self.next() else {
                unreachable!()
            };
            return Ok(Some((how, self.label_list()?)));
        }
        Ok(None)
    }

    fn aggregation(&mut self) -> Result<Node, PromQLError> {
        let Tok::Ident(op) = self.next() else {
            unreachable!()
        };
        let mut grouping = self.grouping()?;
        self.expect_op("(")?;
        let mut param = None;
        if matches!(op.as_str(), "topk" | "bottomk" | "quantile") {
            param = Some(Box::new(self.expr(0)?));
            self.expect_op(",")?;
        }
        let e = self.expr(0)?;
        self.expect_op(")")?;
        if let Some(g) = self.grouping()? {
            if grouping.is_some() {
                return Err(err("by/without given twice"));
            }
            grouping = Some(g);
        }
        Ok(Node::Agg {
            op,
            expr: Box::new(e),
            param,
            grouping,
        })
    }

    fn call(&mut self) -> Result<Node, PromQLError> {
        let pos = self.pos();
        let Tok::Ident(name) = self.next() else {
            unreachable!()
        };
        let known = RANGE_FNS.contains(&name.as_str())
            || MATH_FNS.contains(&name.as_str())
            || OTHER_FNS.contains(&name.as_str());
        if !known {
            return Err(err(format!("unknown function {name}() at position {pos}")));
        }
        self.expect_op("(")?;
        let mut args = Vec::new();
        while !self.is_op(")") {
            args.push(self.expr(0)?);
            if !self.is_op(")") && !self.is_op(",") {
                return Err(err(format!(
                    "expected , or ) but found {} at position {}",
                    self.peek().0.text(),
                    self.pos()
                )));
            }
            if self.is_op(",") {
                self.i += 1;
            }
        }
        self.expect_op(")")?;
        Ok(Node::Call(name, args))
    }

    fn selector(&mut self, name: Option<String>) -> Result<Node, PromQLError> {
        self.selectors += 1;
        if self.selectors > MAX_SELECTORS {
            return Err(err(format!(
                "at most {MAX_SELECTORS} series selectors in one query"
            )));
        }
        let mut matchers: Vec<Matcher> = Vec::new();
        if let Some(n) = name {
            matchers.push(("__name__".into(), "=".into(), n));
        }
        if self.is_op("{") {
            self.i += 1;
            while !self.is_op("}") {
                let pos = self.pos();
                let (label, quoted) = match self.next() {
                    Tok::Ident(s) => (s, false),
                    Tok::Str(s) => (s, true),
                    _ => return Err(err(format!("expected a label name at position {pos}"))),
                };
                if quoted && (self.is_op(",") || self.is_op("}")) {
                    matchers.push(("__name__".into(), "=".into(), label)); // {"http.server.requests"}
                } else {
                    let op = match self.next() {
                        Tok::Op(o) => o,
                        other => {
                            return Err(err(format!(
                                "expected op but found {} at position {}",
                                other.text(),
                                self.pos()
                            )));
                        }
                    };
                    if !["=", "!=", "=~", "!~"].contains(&op.as_str()) {
                        return Err(err(format!("unknown matcher '{op}'")));
                    }
                    let value = match self.next() {
                        Tok::Str(s) => s,
                        other => {
                            return Err(err(format!(
                                "expected string but found {} at position {}",
                                other.text(),
                                self.pos()
                            )));
                        }
                    };
                    matchers.push((label, op, value));
                }
                if !self.is_op("}") {
                    self.expect_op(",")?;
                }
            }
            self.expect_op("}")?;
        }
        if !matchers.iter().any(|m| m.0 == "__name__") {
            return Err(err(
                "a selector needs a metric name, e.g. leasyd.spans{...} or {__name__=\"...\"}",
            ));
        }
        Ok(Node::Selector(Selector {
            matchers,
            range: None,
            offset: 0.0,
        }))
    }
}

/// Parses a query.
///
/// # Errors
/// Bad syntax, or more than the query may hold.
pub fn parse(text: &str) -> Result<Node, PromQLError> {
    if text.len() > MAX_LENGTH {
        return Err(err("the query is too long (10,000 characters at most)"));
    }
    let mut p = Parser {
        toks: tokenize(text)?,
        i: 0,
        selectors: 0,
    };
    let e = p.expr(0)?;
    if p.peek().0 != Tok::Eof {
        return Err(err(format!(
            "unexpected {} at position {}",
            p.peek().0.text(),
            p.pos()
        )));
    }
    Ok(e)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_numbers_and_precedence() {
        let Node::Binary { op, rhs, .. } = parse("a + b * 2").unwrap() else {
            panic!()
        };
        assert_eq!(op, "+");
        assert!(matches!(*rhs, Node::Binary { ref op, .. } if op == "*"));
        let Node::Call(_, args) = parse("rate(x[1h30m] offset 5m)").unwrap() else {
            panic!()
        };
        let Node::Selector(s) = &args[0] else { panic!() };
        assert_eq!((s.range, s.offset), (Some(5400.0), 300.0));
        assert!(parse("2 ^ 3 ^ 2").is_ok());
        assert!(parse("sum(rate(x[5m]").is_err());
        assert!(parse("x[5m:1m]").is_err());
    }
}
