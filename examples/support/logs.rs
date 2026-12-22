use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PathStats {
    pub requests: u64,
    pub errors: u64,
    pub total_ms: f64,
    pub bytes: u64,
}

pub type Stats = BTreeMap<String, PathStats>;

pub fn generated_lines(count: usize) -> Vec<String> {
    let paths = ["/", "/api/users", "/api/items", "/api/search", "/login"];
    (0..count)
        .map(|index| {
            let path = paths[index.wrapping_mul(17).wrapping_add(3) % paths.len()];
            let status = if index % 37 == 0 { 500 } else { 200 };
            let ms = (index % 300) as f64 / 10.0;
            let bytes = 200 + (index % 5_000) as u64;
            format!(r#"{{"path":"{path}","status":{status},"ms":{ms},"bytes":{bytes}}}"#)
        })
        .collect()
}

pub struct Record {
    pub path: String,
    pub status: u64,
    pub ms: f64,
    pub bytes: u64,
}

pub fn parse_event(line: &str) -> Record {
    let record: serde_json::Value =
        serde_json::from_str(line).expect("example JSONL record is valid");
    Record {
        path: record["path"]
            .as_str()
            .expect("record has a path")
            .to_owned(),
        status: record["status"].as_u64().expect("record has a status"),
        ms: record["ms"].as_f64().expect("record has latency"),
        bytes: record["bytes"].as_u64().expect("record has byte count"),
    }
}

pub fn parse_record(line: String) -> (String, PathStats) {
    let record = parse_event(&line);
    (
        record.path,
        PathStats {
            requests: 1,
            errors: u64::from(record.status >= 500),
            total_ms: record.ms,
            bytes: record.bytes,
        },
    )
}

pub fn add_record(stats: &mut Stats, (path, value): (String, PathStats)) {
    let total = stats.entry(path).or_default();
    total.requests += value.requests;
    total.errors += value.errors;
    total.total_ms += value.total_ms;
    total.bytes += value.bytes;
}

pub fn aggregate(lines: impl IntoIterator<Item = String>) -> Stats {
    let mut stats = Stats::new();
    for line in lines {
        add_record(&mut stats, parse_record(line));
    }
    stats
}

pub fn equivalent(left: &Stats, right: &Stats) -> bool {
    left.len() == right.len()
        && left.iter().all(|(path, a)| {
            right.get(path).is_some_and(|b| {
                a.requests == b.requests
                    && a.errors == b.errors
                    && a.bytes == b.bytes
                    && (a.total_ms - b.total_ms).abs() < 1e-7
            })
        })
}

pub fn report(stats: &Stats) {
    let requests: u64 = stats.values().map(|path| path.requests).sum();
    let errors: u64 = stats.values().map(|path| path.errors).sum();
    println!("requests: {requests}, server errors: {errors}");
    for (path, value) in stats {
        println!(
            "{path:<16} {:>6} req  {:>4} errors  {:>7.1} ms avg  {:>8} bytes",
            value.requests,
            value.errors,
            value.total_ms / value.requests as f64,
            value.bytes
        );
    }
}
