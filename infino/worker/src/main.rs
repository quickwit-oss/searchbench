//! Infino adapter for SearchBench, in Rust: one binary is the long-lived worker, the loader and the
//! query client.
//!
//! `./start` launches `serve`, a worker that holds one Infino connection; `./query` sends it SQL
//! over a Unix socket, so hot tries reuse the connection and a restart (`./stop`, `./start`) makes
//! the next try cold. The worker times `query_sql` plus formatting the result rows, and reports the
//! object-store requests and bytes the query caused (the connection's usage ledger: GETs, background
//! GETs and HEADs; hedged duplicate requests are not counted).
//!
//! The worker opens the table and runs `SELECT 1` when it starts, untimed: the metadata open and
//! the SQL engine's one-time set-up are what every engine does before it serves, and neither reads
//! table data. Only `query_sql` is timed.
//!
//! Commands: serve, start, stop, check, version, data-size, state-dir, load, query.

use std::{
    env,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Write},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{self, Command, Stdio},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use arrow_cast::display::{ArrayFormatter, FormatOptions};
use infino::{
    CompactionSettings, ConnectOptions, Connection, FtsField, IndexSpec, KeepBetweenQueries, OptimizeOptions,
    arrow_array::RecordBatch,
    arrow_schema::{DataType, Field, Schema},
    connect_with,
};
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const TABLE: &str = "otel_logs";
/// Body's analyzer: it splits at every ASCII character outside [A-Za-z0-9] and lowercases, so its
/// tokens are the bench's.
const BODY_ANALYZER: &str = "split_by_non_alpha";
/// Every column of the corpus, as it spells them: the table keeps the whole log record, as the other
/// engines do, though the queries read only some of them. Only the columns `IndexSpec` names are
/// indexed; the rest (SpanId, TraceFlags, the schema URLs, ScopeVersion, the attribute maps) are
/// stored only. The table stores the names lowercased: DataFusion folds unquoted identifiers to
/// lowercase, so queries keep the corpus spelling (Body, ServiceName).
const COLUMNS: [&str; 15] = [
    "Timestamp",
    "TraceId",
    "SpanId",
    "TraceFlags",
    "SeverityText",
    "SeverityNumber",
    "ServiceName",
    "Body",
    "ResourceSchemaUrl",
    "ResourceAttributes",
    "ScopeSchemaUrl",
    "ScopeName",
    "ScopeVersion",
    "ScopeAttributes",
    "LogAttributes",
];
/// Rows per message when streaming a result to the client.
const ROWS_PER_MESSAGE: usize = 1024;
/// Rows per batch read from the corpus.
const READ_BATCH_ROWS: usize = 65_536;

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;

fn err<T>(msg: impl Into<String>) -> Result<T> {
    Err(msg.into().into())
}

// --- configuration ------------------------------------------------------------------------

/// Everything that decides what the worker serves. A worker refuses a request carrying another
/// configuration: `./stop`, then `./start`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Config {
    uri: String,
    cache_dir: Option<String>,
    cache_budget_bytes: Option<u64>,
    append_rows: usize,
    target_superfile_mb: Option<u64>,
    /// Columns given an exact-value (`keyword`) full-text index, lowercased names.
    keyword_columns: Vec<String>,
    /// Columns given a range index, lowercased names.
    range_columns: Vec<String>,
}

fn env_list(name: &str, default: &str) -> Vec<String> {
    env::var(name)
        .unwrap_or_else(|_| default.to_string())
        .split(',')
        .map(|s| s.trim().to_lowercase())
        .filter(|s| !s.is_empty())
        .collect()
}

fn adapter_dir() -> PathBuf {
    env::var_os("INFINO_ADAPTER_DIR").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("."))
}

fn absolute(p: &str) -> String {
    let path = Path::new(p);
    let abs = if path.is_absolute() { path.to_path_buf() } else { env::current_dir().unwrap_or_default().join(path) };
    abs.to_string_lossy().into_owned()
}

fn env_num<T: std::str::FromStr>(name: &str) -> Result<Option<T>> {
    match env::var(name) {
        Ok(v) if !v.is_empty() => v.parse().map(Some).map_err(|_| format!("{name}={v:?} is not a number").into()),
        _ => Ok(None),
    }
}

fn configuration() -> Result<Config> {
    let uri = env::var("INFINO_URI")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| adapter_dir().join(".data").join("db").to_string_lossy().into_owned());
    let uri = if uri.contains("://") { uri } else { absolute(&uri) };
    Ok(Config {
        uri,
        cache_dir: env::var("INFINO_CACHE_DIR").ok().filter(|s| !s.is_empty()).map(|s| absolute(&s)),
        cache_budget_bytes: env_num("INFINO_CACHE_BUDGET_BYTES")?,
        append_rows: env_num("INFINO_APPEND_ROWS")?.unwrap_or(4_000_000),
        target_superfile_mb: env_num("INFINO_TARGET_SUPERFILE_MB")?,
        // As Datadog BYOC's index config: ServiceName, SeverityText and ScopeName as exact values
        // (filters and group keys), Timestamp and SeverityNumber range-queryable.
        keyword_columns: env_list("INFINO_KEYWORD_COLUMNS", "servicename,severitytext,scopename"),
        range_columns: env_list("INFINO_RANGE_COLUMNS", "timestamp,severitynumber"),
    })
}

fn connect(config: &Config) -> Result<Connection> {
    let mut opts = ConnectOptions::new();
    if let Some(dir) = &config.cache_dir {
        opts = opts.with_cache_dir(dir);
        if let Some(b) = config.cache_budget_bytes {
            opts = opts.with_cache_budget_bytes(b);
        }
    } else {
        // With no data cache, keep only metadata between queries (manifest, footers, page and
        // dictionary indexes), as the other adapters run with their data caches off: a query
        // asked again reads its data again.
        opts = opts.with_keep_between_queries(KeepBetweenQueries::Metadata);
    }
    Ok(connect_with(&config.uri, opts)?)
}

/// One state directory per checkout, with a short path (AF_UNIX paths are short).
fn state_dir() -> Result<PathBuf> {
    let path = match env::var("INFINO_STATE_DIR") {
        Ok(p) if !p.is_empty() => PathBuf::from(p),
        _ => {
            // FNV-1a of the adapter directory: stable across runs, no extra dependency.
            let mut h: u64 = 0xcbf2_9ce4_8422_2325;
            for b in absolute(&adapter_dir().to_string_lossy()).bytes() {
                h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
            }
            let uid = Command::new("id").arg("-u").output().ok().map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string()).unwrap_or_default();
            PathBuf::from(format!("/tmp/searchbench-infino-{uid}-{:012x}", h & 0xffff_ffff_ffff))
        }
    };
    fs::create_dir_all(&path)?;
    let meta = fs::symlink_metadata(&path)?;
    if meta.file_type().is_symlink() {
        return err(format!("unsafe worker state directory: {}", path.display()));
    }
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
    Ok(path)
}

// --- load ---------------------------------------------------------------------------------

fn source_files() -> Result<Vec<PathBuf>> {
    let root = env::var("SEARCHBENCH_DATA_DIR").map_err(|_| "set SEARCHBENCH_DATA_DIR")?;
    let mut files: Vec<PathBuf> = fs::read_dir(&root)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with("part_") && n.ends_with(".parquet")))
        .collect();
    files.sort();
    if files.is_empty() {
        return err(format!("no part_*.parquet under {root}"));
    }
    Ok(files)
}

/// The table schema: every corpus column, lowercased; full-text columns (Body and the keyword
/// columns) as LargeUtf8, as full-text columns must be.
fn table_schema(source: &Schema, config: &Config) -> Result<Arc<Schema>> {
    let mut fields = Vec::new();
    for name in COLUMNS {
        let f = source.field_with_name(name)?;
        let fts = name == "Body" || config.keyword_columns.contains(&name.to_lowercase());
        let dt = if fts { DataType::LargeUtf8 } else { f.data_type().clone() };
        fields.push(Field::new(name.to_lowercase(), dt, f.is_nullable()));
    }
    Ok(Arc::new(Schema::new(fields)))
}

/// Create the table (Body full-text indexed with positions, for phrases), append the corpus in
/// source order (time order), then optimize until settled.
fn load(conn: &Connection, config: &Config) -> Result<()> {
    let files = source_files()?;
    let first = ParquetRecordBatchReaderBuilder::try_new(File::open(&files[0])?)?;
    let schema = table_schema(first.schema(), config)?;
    drop(first);
    if conn.list_tables()?.iter().any(|t| t == TABLE) {
        conn.drop_table(TABLE, true)?;
    }
    let mut spec = IndexSpec::new().fts(FtsField::new("body").analyzer(BODY_ANALYZER).positions(true));
    for c in &config.keyword_columns {
        spec = spec.fts(FtsField::new(c.as_str()).analyzer("keyword"));
    }
    for c in &config.range_columns {
        spec = spec.range(c.as_str());
    }
    let table = conn.create_table(TABLE, Arc::clone(&schema), spec)?;
    let started = Instant::now();
    let (mut pending, mut rows, mut total) = (Vec::<RecordBatch>::new(), 0usize, 0usize);
    let flush = |pending: &mut Vec<RecordBatch>| -> Result<()> {
        if !pending.is_empty() {
            let batch = arrow_select::concat::concat_batches(&schema, pending.iter())?;
            table.append(&batch, None)?;
            pending.clear();
        }
        Ok(())
    };
    for path in &files {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        let mask = ProjectionMask::columns(builder.parquet_schema(), COLUMNS);
        for batch in builder.with_projection(mask).with_batch_size(READ_BATCH_ROWS).build()? {
            let batch = batch?;
            let mut cols = Vec::with_capacity(COLUMNS.len());
            for (name, field) in COLUMNS.iter().zip(schema.fields()) {
                let col = batch.column_by_name(name).ok_or_else(|| format!("{} has no column {name}", path.display()))?;
                cols.push(arrow_cast::cast(col, field.data_type())?);
            }
            let batch = RecordBatch::try_new(Arc::clone(&schema), cols)?;
            rows += batch.num_rows();
            total += batch.num_rows();
            pending.push(batch);
            if rows >= config.append_rows {
                flush(&mut pending)?;
                rows = 0;
                println!("appended {total} rows in {:.0} s", started.elapsed().as_secs_f64());
            }
        }
    }
    flush(&mut pending)?;
    println!("appended {total} rows in {:.0} s; optimizing", started.elapsed().as_secs_f64());
    let mut settings = CompactionSettings::default();
    if let Some(mb) = config.target_superfile_mb {
        settings.target_superfile_size_mb = mb;
    }
    table.optimize(&OptimizeOptions::compact(settings))?;
    println!("optimized in {:.0} s", started.elapsed().as_secs_f64());
    let batches = conn.query_sql(&format!("SELECT count(*) AS n FROM {TABLE}"))?;
    let count = ArrayFormatter::try_new(batches[0].column(0).as_ref(), &FormatOptions::default())?.value(0).to_string();
    if count != total.to_string() {
        return err(format!("table holds {count} rows, appended {total}"));
    }
    // Optimize's own sweep keeps unreferenced objects for a day, and the files a commit replaces
    // are reclaimed minutes after it, so the appended superfiles the compaction merged away would
    // still sit under the table root when data-size lists it. The load is the table's only writer
    // and nothing is reading it, so no commit is in flight whose files could look orphaned: sweep
    // with no safety gap, leaving only what the live manifest references.
    let report = table.gc(Duration::ZERO)?;
    println!(
        "gc deleted {} objects ({:.0} MiB) in {:.0} s",
        report.objects_deleted,
        report.bytes_freed as f64 / (1024.0 * 1024.0),
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

/// Bytes of every object under the table root (data + index).
fn data_size(config: &Config) -> Result<u64> {
    let size = if let Some(rest) = config.uri.strip_prefix("s3://") {
        let out = Command::new("aws").args(["s3", "ls", "--recursive", "--summarize", &format!("s3://{rest}/")]).output()?;
        if !out.status.success() {
            return err(String::from_utf8_lossy(&out.stderr).into_owned());
        }
        String::from_utf8_lossy(&out.stdout)
            .lines()
            .find_map(|l| l.trim().strip_prefix("Total Size:").map(|v| v.trim().parse::<u64>()))
            .transpose()?
            .unwrap_or(0)
    } else if config.uri.contains("://") {
        return err(format!("data-size: unsupported storage {}", config.uri));
    } else {
        fn walk(p: &Path) -> u64 {
            fs::read_dir(p).map(|d| d.filter_map(|e| e.ok()).map(|e| {
                let m = e.metadata();
                match m {
                    Ok(m) if m.is_dir() => walk(&e.path()),
                    Ok(m) => m.len(),
                    Err(_) => 0,
                }
            }).sum()).unwrap_or(0)
        }
        walk(Path::new(&config.uri))
    };
    if size == 0 {
        return err(format!("nothing under {}", config.uri));
    }
    Ok(size)
}

// --- worker -------------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct Request {
    command: String,
    config: Option<Config>,
    sql: Option<String>,
}

fn send(stream: &mut UnixStream, message: &Value) -> Result<()> {
    let mut line = serde_json::to_vec(message)?;
    line.push(b'\n');
    stream.write_all(&line)?;
    Ok(())
}

/// One result row = one line: tab-separated cells, NULL for a null, escapes for tab, newline,
/// carriage return and backslash.
fn format_rows(batches: &[RecordBatch]) -> Result<Vec<String>> {
    let opts = FormatOptions::default().with_null("NULL");
    let mut out = Vec::new();
    for b in batches {
        let fmts: Vec<ArrayFormatter> = b.columns().iter().map(|c| ArrayFormatter::try_new(c.as_ref(), &opts)).collect::<std::result::Result<_, _>>()?;
        for r in 0..b.num_rows() {
            let cells: Vec<String> = fmts
                .iter()
                .map(|f| f.value(r).to_string().replace('\\', "\\\\").replace('\t', "\\t").replace('\n', "\\n").replace('\r', "\\r"))
                .collect();
            out.push(cells.join("\t"));
        }
    }
    Ok(out)
}

struct Worker {
    config: Config,
    conn: Mutex<Connection>,
}

fn handle(worker: &Worker, mut stream: UnixStream) -> Result<()> {
    let mut line = String::new();
    BufReader::new(stream.try_clone()?).read_line(&mut line)?;
    let req: Request = serde_json::from_str(&line)?;
    match req.command.as_str() {
        "check" => return send(&mut stream, &json!({"config": worker.config})),
        "stop" => {
            send(&mut stream, &json!({"ok": true}))?;
            process::exit(0);
        }
        _ => {}
    }
    if req.config.as_ref() != Some(&worker.config) {
        return err("worker configuration changed; run ./stop, then ./start");
    }
    let conn = worker.conn.lock().unwrap_or_else(|p| p.into_inner());
    match req.command.as_str() {
        "load" => {
            load(&conn, &worker.config)?;
            send(&mut stream, &json!({"ok": true}))
        }
        "query" => {
            let sql = req.sql.unwrap_or_default();
            let meter = conn.usage_meter();
            let before = meter.snapshot();
            // The engine's own time (execution and formatting the rows), for the worker's record;
            // the time the bench reports is the client's, around the whole request.
            let start = Instant::now();
            let rows = format_rows(&conn.query_sql(&sql)?)?;
            let elapsed = start.elapsed().as_secs_f64();
            let io = meter.snapshot().since(&before);
            for chunk in rows.chunks(ROWS_PER_MESSAGE) {
                send(&mut stream, &json!({"rows": chunk}))?;
            }
            send(&mut stream, &json!({
                "elapsed": elapsed,
                "row_count": rows.len(),
                "gets": io.get_count + io.bg_get_count + io.head_count,
                "bytes": io.get_bytes + io.bg_get_bytes,
            }))
        }
        other => err(format!("unknown command: {other}")),
    }
}

fn serve() -> Result<()> {
    let state = state_dir()?;
    let lock = OpenOptions::new().create(true).truncate(false).write(true).open(state.join("worker.lock"))?;
    lock.try_lock().map_err(|_| "another worker holds the lock")?;
    fs::write(state.join("worker.pid"), process::id().to_string())?;
    let sock = state.join("worker.sock");
    let _ = fs::remove_file(&sock);
    let config = configuration()?;
    let conn = connect(&config)?;
    // Untimed, before serving: open the table's metadata (absent before the first load), set up
    // the SQL engine, and run one search of the table that matches every row, as the Datadog BYOC
    // adapter's readiness check does after every restart (a `match_all` search with `size: 0`)
    // before the driver times a cold query. None reads table data.
    let _ = conn.open_table(TABLE);
    let _ = conn.query_sql("SELECT 1");
    let _ = conn.query_sql(&format!("SELECT count(*) FROM {TABLE}"));
    let worker = Arc::new(Worker { conn: Mutex::new(conn), config });
    let listener = UnixListener::bind(&sock)?;
    for stream in listener.incoming() {
        let Ok(stream) = stream else { continue };
        let worker = Arc::clone(&worker);
        thread::spawn(move || {
            let mut reply = stream.try_clone().ok();
            if let Err(e) = handle(&worker, stream)
                && let Some(s) = reply.as_mut()
            {
                let _ = send(s, &json!({"error": e.to_string()}));
            }
        });
    }
    drop(lock);
    Ok(())
}

/// Send one request; call `on` for every reply line. Fails on an error reply.
fn rpc(command: &str, config: Option<&Config>, sql: Option<&str>, timeout: Option<Duration>, on: impl FnMut(Value) -> Result<()>) -> Result<()> {
    rpc_at(&state_dir()?.join("worker.sock"), command, config, sql, timeout, on)
}

/// `rpc` to a socket path resolved beforehand (resolving it runs `id -u`, kept out of a timed request).
fn rpc_at(sock: &Path, command: &str, config: Option<&Config>, sql: Option<&str>, timeout: Option<Duration>, mut on: impl FnMut(Value) -> Result<()>) -> Result<()> {
    let mut stream = UnixStream::connect(sock)?;
    stream.set_read_timeout(timeout)?;
    send(&mut stream, &json!({"command": command, "config": config, "sql": sql}))?;
    for line in BufReader::new(stream).lines() {
        let v: Value = serde_json::from_str(&line?)?;
        if let Some(e) = v.get("error") {
            return err(e.as_str().unwrap_or_default().to_string());
        }
        on(v)?;
    }
    Ok(())
}

fn ping() -> Option<Config> {
    let mut got = None;
    rpc("check", None, None, Some(Duration::from_secs(1)), |v| {
        got = serde_json::from_value(v["config"].clone()).ok();
        Ok(())
    })
    .ok()?;
    got
}

/// PID of the worker holding the lock, or None once it is released (process exited).
fn worker_pid() -> Result<Option<i64>> {
    let state = state_dir()?;
    let Ok(lock) = OpenOptions::new().write(true).open(state.join("worker.lock")) else { return Ok(None) };
    if lock.try_lock().is_ok() {
        return Ok(None);
    }
    Ok(Some(fs::read_to_string(state.join("worker.pid")).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(-1)))
}

/// Stop the worker and return once its process is gone. A query still running (one the driver's
/// cap abandoned) cannot be interrupted, so after INFINO_STOP_TIMEOUT (5 s) the worker is killed.
fn stop() -> Result<()> {
    let sock = state_dir()?.join("worker.sock");
    if worker_pid()?.is_none() {
        let _ = fs::remove_file(&sock);
        return Ok(());
    }
    let _ = rpc("stop", None, None, Some(Duration::from_secs(2)), |_| Ok(()));
    let wait: f64 = env_num("INFINO_STOP_TIMEOUT")?.unwrap_or(5.0);
    let deadline = Instant::now() + Duration::from_secs_f64(wait);
    while let Some(pid) = worker_pid()? {
        if Instant::now() >= deadline {
            if pid > 0 {
                let _ = Command::new("kill").args(["-9", &pid.to_string()]).status();
            }
            let kill_deadline = Instant::now() + Duration::from_secs(15);
            while worker_pid()?.is_some() {
                if Instant::now() >= kill_deadline {
                    return err(format!("worker {pid} did not exit after SIGKILL"));
                }
                thread::sleep(Duration::from_millis(50));
            }
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    let _ = fs::remove_file(&sock);
    Ok(())
}

fn start() -> Result<()> {
    let config = configuration()?;
    if let Some(existing) = ping() {
        if existing != config {
            return err("worker configuration changed; run ./stop, then ./start");
        }
        return Ok(());
    }
    // A disk cache, when configured, starts empty on every start: a cold try reads the store.
    if let Some(dir) = &config.cache_dir
        && env::var("INFINO_KEEP_CACHE").as_deref() != Ok("yes")
    {
        let _ = fs::remove_dir_all(dir);
        fs::create_dir_all(dir)?;
    }
    let state = state_dir()?;
    let log = OpenOptions::new().create(true).append(true).open(state.join("worker.log"))?;
    let mut child = Command::new(env::current_exe()?)
        .arg("serve")
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        .process_group(0)
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if ping().as_ref() == Some(&config) {
            return Ok(());
        }
        if child.try_wait()?.is_some() {
            return err(format!("worker failed to start; see {}", state.join("worker.log").display()));
        }
        thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    err(format!("worker startup timed out; see {}", state.join("worker.log").display()))
}

fn version(config: &Config) -> String {
    let storage = config.uri.split_once("://").map(|(s, _)| s).unwrap_or("local");
    let cache = config.cache_dir.as_ref().map(|d| format!("disk cache {d}")).unwrap_or_else(|| "no disk cache".into());
    let build = env::var("INFINO_BUILD").ok().filter(|s| !s.is_empty()).unwrap_or_else(|| "main".into());
    format!(
        "{build} ({storage}, {cache}, keyword={}, range={})",
        config.keyword_columns.join("+"),
        config.range_columns.join("+")
    )
}

fn run() -> Result<()> {
    let command = env::args().nth(1).ok_or("usage: infino-searchbench <command>")?;
    match command.as_str() {
        "serve" => serve(),
        "start" => start(),
        "stop" => stop(),
        "check" => match ping() {
            Some(c) if c == configuration()? => Ok(()),
            Some(_) => err("worker configuration changed; run ./stop, then ./start"),
            None => err("worker not running"),
        },
        "version" => {
            println!("{}", version(&configuration()?));
            Ok(())
        }
        "state-dir" => {
            println!("{}", state_dir()?.display());
            Ok(())
        }
        "data-size" => {
            println!("{}", data_size(&configuration()?)?);
            Ok(())
        }
        "load" | "query" => {
            let sql = if command == "query" {
                let mut s = String::new();
                std::io::stdin().read_to_string(&mut s)?;
                if s.trim_start().starts_with("UNSUPPORTED:") {
                    eprintln!("{}", s.trim());
                    return Ok(());
                }
                Some(s)
            } else {
                None
            };
            let config = configuration()?;
            let mut done: Option<(Value, f64)> = None;
            let mut rows: Vec<String> = Vec::new();
            // Client-side time, as the other adapters report it (curl's time_total,
            // clickhouse-client --time): from sending the query to receiving its last row, socket
            // round trip and result transfer included. Rows are written to stdout after the clock
            // stops, as curl's time excludes what its caller does with the response.
            let sock = state_dir()?.join("worker.sock");
            let start = Instant::now();
            rpc_at(&sock, &command, Some(&config), sql.as_deref(), None, |v| {
                if let Some(batch) = v.get("rows").and_then(Value::as_array) {
                    rows.extend(batch.iter().map(|r| r.as_str().unwrap_or_default().to_string()));
                } else {
                    done = Some((v.clone(), start.elapsed().as_secs_f64()));
                }
                Ok(())
            })?;
            let Some((v, elapsed)) = done else {
                return err("worker disconnected before completing the request");
            };
            let stdout = std::io::stdout();
            let mut out = stdout.lock();
            for r in &rows {
                writeln!(out, "{r}")?;
            }
            out.flush()?;
            if v.get("elapsed").is_some() {
                eprintln!("SEARCHBENCH_ROWS={}", v["row_count"]);
                eprintln!("SEARCHBENCH_S3={},{}", v["gets"], v["bytes"]);
                eprintln!("{elapsed:.9}");
            }
            Ok(())
        }
        other => err(format!("unknown command: {other}")),
    }
}

fn main() {
    if let Err(e) = run() {
        eprintln!("infino: {e}");
        process::exit(1);
    }
}
