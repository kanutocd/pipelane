//! Parse a JSON Lines log once and `tee` it into `x` reports, one per field.
//!
//! ```text
//! cargo run --example log_fanout -- [--reports X] [access.jsonl]
//! ```
//!
//! The first record defines the structure: each string, boolean or number
//! field, in log order, can be a report. `x` defaults to all of them, and
//! `--reports X` keeps the first `X`. Text, booleans and code-like numbers
//! (`status`, `*code`) are counted per value. Other numbers get their minimum,
//! average and maximum.
//!
//! Records missing a field, or holding another type in it, are left out of that
//! report. Fields that first appear after the first record are ignored. A read
//! error stops the run, and a malformed record panics.

use pipelane::{stream_batched, Branch};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::iter;
use std::path::PathBuf;
use std::sync::Arc;

/// Most values listed for a counted field.
const TOP: usize = 10;

type Record = Map<String, Value>;
/// A record, or the read error that ends the run. `io::Error` cannot be cloned
/// for `tee`, so it sits behind an `Arc` like the record.
type Item = Result<Arc<Record>, Arc<io::Error>>;
/// What one branch says about one record: its report's index and the value.
type Fact = (usize, Option<Observed>);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Count,
    Measure,
}

enum Observed {
    Label(String),
    Number(f64),
}

#[derive(Clone, Debug, PartialEq)]
struct Field {
    name: String,
    kind: Kind,
}

impl Field {
    fn observe(&self, record: &Record) -> Option<Observed> {
        let value = record.get(&self.name)?;
        match (self.kind, value) {
            (Kind::Measure, _) => value.as_f64().map(Observed::Number),
            (Kind::Count, Value::String(text)) => Some(Observed::Label(text.clone())),
            (Kind::Count, Value::Bool(_) | Value::Number(_)) => {
                Some(Observed::Label(value.to_string()))
            }
            (Kind::Count, _) => None,
        }
    }
}

#[derive(Debug, PartialEq)]
enum Summary {
    Counts(BTreeMap<String, u64>),
    Measures {
        records: u64,
        total: f64,
        min: f64,
        max: f64,
    },
}

impl Summary {
    fn new(kind: Kind) -> Self {
        match kind {
            Kind::Count => Summary::Counts(BTreeMap::new()),
            Kind::Measure => Summary::Measures {
                records: 0,
                total: 0.0,
                min: f64::INFINITY,
                max: f64::NEG_INFINITY,
            },
        }
    }

    fn add(&mut self, observed: Observed) {
        match (self, observed) {
            (Summary::Counts(counts), Observed::Label(label)) => {
                *counts.entry(label).or_default() += 1;
            }
            (
                Summary::Measures {
                    records,
                    total,
                    min,
                    max,
                },
                Observed::Number(number),
            ) => {
                *records += 1;
                *total += number;
                *min = min.min(number);
                *max = max.max(number);
            }
            // `Field::observe` matches the value to the field's kind.
            _ => unreachable!("observation does not match its report"),
        }
    }

    fn print(&self) {
        match self {
            Summary::Counts(counts) => {
                let mut rows: Vec<_> = counts.iter().collect();
                rows.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
                for (label, count) in rows.iter().take(TOP) {
                    println!("  {label:<16} {count}");
                }
                if rows.len() > TOP {
                    println!("  ... {} more values", rows.len() - TOP);
                }
            }
            Summary::Measures { records: 0, .. } => println!("  no values"),
            Summary::Measures {
                records,
                total,
                min,
                max,
            } => {
                let average = total / *records as f64;
                println!("  min {min:.1}  avg {average:.1}  max {max:.1}");
            }
        }
    }
}

fn parse(line: &str) -> Record {
    serde_json::from_str(line).expect("each line is a JSON object")
}

/// The reportable fields of a record, in the order they appear in its line.
fn structure(line: &str) -> Vec<Field> {
    parse(line)
        .into_iter()
        .filter_map(|(name, value)| {
            let kind = match value {
                Value::Number(_) if name != "status" && !name.ends_with("code") => Kind::Measure,
                Value::Number(_) | Value::String(_) | Value::Bool(_) => Kind::Count,
                _ => return None,
            };
            Some(Field { name, kind })
        })
        .collect()
}

fn empty_reports(fields: &[Field]) -> Vec<Summary> {
    fields.iter().map(|f| Summary::new(f.kind)).collect()
}

fn add(mut reports: Vec<Summary>, (index, observed): Fact) -> Vec<Summary> {
    if let Some(observed) = observed {
        reports[index].add(observed);
    }
    reports
}

fn fan_out<I>(lines: I, fields: &[Field]) -> Result<Vec<Summary>, Arc<io::Error>>
where
    I: IntoIterator<Item = io::Result<String>> + Send + 'static,
    I::IntoIter: 'static,
{
    // One branch per field, so the number of branches is known only at run time.
    let branches: Vec<Branch<Item, Result<Fact, Arc<io::Error>>>> = fields
        .iter()
        .cloned()
        .enumerate()
        .map(
            |(index, field)| -> Branch<Item, Result<Fact, Arc<io::Error>>> {
                Box::new(move |records| {
                    records.pipe(move |item: Item| item.map(|r| (index, field.observe(&r))))
                })
            },
        )
        .collect();

    stream_batched(lines, 512)
        // Ordered, so each report sees records in file order.
        .pipe_ordered_n(4, |line: io::Result<String>| -> Item {
            line.map(|line| Arc::new(parse(&line))).map_err(Arc::new)
        })
        .tee(branches)
        .try_reduce(empty_reports(fields), add)
}

/// The same reports from one serial pass, to check the pipeline against.
fn serial(
    lines: impl Iterator<Item = io::Result<String>>,
    fields: &[Field],
) -> io::Result<Vec<Summary>> {
    let mut reports = empty_reports(fields);
    for line in lines {
        let record = parse(&line?);
        for (index, field) in fields.iter().enumerate() {
            reports = add(reports, (index, field.observe(&record)));
        }
    }
    Ok(reports)
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

fn main() -> io::Result<()> {
    let mut wanted = None;
    let mut path = None;
    let mut args = std::env::args_os().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--reports" {
            let count = args.next().and_then(|n| n.to_str()?.parse::<usize>().ok());
            wanted = Some(count.ok_or_else(|| invalid("--reports needs a number"))?);
        } else {
            path = Some(PathBuf::from(arg));
        }
    }
    let path = path.unwrap_or_else(|| {
        PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/sample-access.jsonl"
        ))
    });
    let open = || File::open(&path).map(|file| BufReader::new(file).lines());

    // Read one line ahead to learn the structure, then put it back.
    let mut lines = open()?;
    let Some(first) = lines.next().transpose()? else {
        println!("no records");
        return Ok(());
    };
    let mut fields = structure(&first);
    let available = fields.len();
    if available == 0 {
        return Err(invalid("the first record has no reportable fields"));
    }
    let x = wanted.unwrap_or(available);
    if x == 0 || x > available {
        return Err(invalid(format!("--reports must be from 1 to {available}")));
    }
    fields.truncate(x);

    let reports = fan_out(iter::once(Ok(first)).chain(lines), &fields)
        .map_err(|error| io::Error::new(error.kind(), error))?;
    assert_eq!(reports, serial(open()?, &fields)?);
    for (field, report) in fields.iter().zip(&reports) {
        println!("{}", field.name);
        report.print();
    }
    Ok(())
}
