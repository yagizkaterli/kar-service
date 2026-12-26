use std::env;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug)]
enum Resp { Simple(String), Error(String), Integer(i64), Bulk(Option<Vec<u8>>), Array(Option<Vec<Resp>>) }

fn read_line(r: &mut BufReader<TcpStream>) -> Result<String, String> {
    let mut line = String::new();
    if r.read_line(&mut line).map_err(|e| format!("redis read: {e}"))? == 0 { return Err("redis closed".into()); }
    while line.ends_with('\n') || line.ends_with('\r') { line.pop(); }
    Ok(line)
}
fn read_resp(r: &mut BufReader<TcpStream>) -> Result<Resp, String> {
    let line = read_line(r)?;
    let mut ch = line.chars();
    let kind = ch.next().ok_or("empty redis line")?;
    let rest = ch.as_str().to_string();
    match kind {
        '+' => Ok(Resp::Simple(rest)),
        '-' => Ok(Resp::Error(rest)),
        ':' => Ok(Resp::Integer(rest.parse().map_err(|e: std::num::ParseIntError| e.to_string())?)),
        '$' => {
            let len: i64 = rest.parse().map_err(|e: std::num::ParseIntError| e.to_string())?;
            if len < 0 { return Ok(Resp::Bulk(None)); }
            let mut buf = vec![0u8; len as usize + 2];
            r.read_exact(&mut buf).map_err(|e| format!("redis bulk: {e}"))?;
            buf.truncate(len as usize);
            Ok(Resp::Bulk(Some(buf)))
        }
        '*' => {
            let len: i64 = rest.parse().map_err(|e: std::num::ParseIntError| e.to_string())?;
            if len < 0 { return Ok(Resp::Array(None)); }
            let mut items = Vec::with_capacity(len as usize);
            for _ in 0..len { items.push(read_resp(r)?); }
            Ok(Resp::Array(Some(items)))
        }
        _ => Err(format!("unknown redis reply: {line}")),
    }
}
fn resp_encode(args: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    out
}
struct Redis { stream: TcpStream, reader: BufReader<TcpStream> }
impl Redis {
    fn connect(addr: &str) -> Result<Self, String> {
        let stream = TcpStream::connect(addr).map_err(|e| format!("redis connect {addr}: {e}"))?;
        stream.set_read_timeout(Some(Duration::from_secs(5))).ok();
        stream.set_write_timeout(Some(Duration::from_secs(5))).ok();
        let reader = BufReader::new(stream.try_clone().map_err(|e| e.to_string())?);
        Ok(Self { stream, reader })
    }
    fn cmd(&mut self, args: &[&str]) -> Result<Resp, String> {
        self.stream.write_all(&resp_encode(args)).map_err(|e| format!("redis write: {e}"))?;
        self.stream.flush().map_err(|e| format!("redis flush: {e}"))?;
        let reply = read_resp(&mut self.reader)?;
        if let Resp::Error(e) = &reply { return Err(format!("redis error: {e}")); }
        Ok(reply)
    }
    fn set_str(&mut self, key: &str, val: &str) -> Result<(), String> { self.cmd(&["SET", key, val]).map(|_| ()) }
    fn get_str(&mut self, key: &str) -> Result<Option<String>, String> {
        match self.cmd(&["GET", key])? {
            Resp::Bulk(Some(b)) => Ok(Some(String::from_utf8_lossy(&b).into_owned())),
            Resp::Bulk(None) => Ok(None),
            other => Err(format!("unexpected GET: {other:?}")),
        }
    }
    fn xadd(&mut self, key: &str, fields: &[(&str, &str)]) -> Result<(), String> {
        let mut args: Vec<&str> = vec!["XADD", key, "MAXLEN", "~", "500", "*"];
        for (k, v) in fields { args.push(k); args.push(v); }
        self.cmd(&args).map(|_| ())
    }
}
fn now_ms() -> i64 { SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0) }
fn file_ms(p: &Path) -> i64 {
    fs::metadata(p).and_then(|m| m.modified()).ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map(|d| d.as_millis() as i64).unwrap_or(0)
}
fn fmt_size(n: u64) -> String {
    if n >= 1_048_576 { format!("{:.1} MB", n as f64 / 1_048_576.0) }
    else if n >= 1024 { format!("{:.1} KB", n as f64 / 1024.0) }
    else { format!("{n} B") }
}
fn esc(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}
fn pct_encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/' | b':') { out.push(b as char); }
        else { out.push_str(&format!("%{b:02X}")); }
    }
    out
}
fn pct_decode(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let h = std::str::from_utf8(&b[i + 1..i + 3]).ok()?;
            out.push(u8::from_str_radix(h, 16).ok()?);
            i += 3;
        } else { out.push(b[i]); i += 1; }
    }
    String::from_utf8(out).ok()
}

#[derive(Clone)]
struct Entry { path: String, kind: &'static str, mtime_ms: i64, size: u64 }

const MEDIA_EXT: &[&str] = &["png", "jpg", "jpeg", "webp", "mp4", "webm", "ppm", "wav"];

fn is_media(p: &Path) -> bool {
    p.extension().and_then(|e| e.to_str()).map(|e| MEDIA_EXT.contains(&e.to_ascii_lowercase().as_str())).unwrap_or(false)
}
fn walk(dir: &Path, depth: usize, out: &mut Vec<Entry>) {
    if depth == 0 || out.len() >= 300 { return; }
    let Ok(rd) = fs::read_dir(dir) else { return; };
    for ent in rd.flatten() {
        let p = ent.path();
        if p.is_dir() {
            if let Some(n) = p.file_name().and_then(|n| n.to_str()) {
                if n == ".git" || n == "target" || n == "node_modules" { continue; }
            }
            walk(&p, depth - 1, out);
        } else if is_media(&p) {
            if let Ok(m) = fs::metadata(&p) {
                let path = p.to_string_lossy().replace('\\', "/");
                let kind = match p.extension().and_then(|e| e.to_str()).unwrap_or("").to_ascii_lowercase().as_str() {
                    "mp4" | "webm" => "video",
                    "wav" => "audio",
                    _ => "image",
                };
                out.push(Entry { path, kind, mtime_ms: file_ms(&p), size: m.len() });
            }
        }
    }
}
fn scan(roots: &[String]) -> Vec<Entry> {
    let mut out = Vec::new();
    for r in roots { walk(Path::new(r), 3, &mut out); }
    out.sort_by(|a, b| b.mtime_ms.cmp(&a.mtime_ms));
    out.dedup_by(|a, b| a.path == b.path);
    out
}
fn content_type(p: &str) -> &'static str {
    match p.rsplit('.').next().unwrap_or("").to_ascii_lowercase().as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "wav" => "audio/wav",
        "ppm" => "image/x-portable-pixmap",
        _ => "application/octet-stream",
    }
}

fn html(files: &[Entry], roots: &[String], status: Option<&str>) -> String {
    let mut s = String::from("<!doctype html><meta charset=utf-8><meta http-equiv=refresh content=8><title>KAR — ROK gallery</title>");
    s.push_str("<style>body{background:#111;color:#eee;font:14px/1.4 system-ui;margin:24px}h1{font-size:20px}small{color:#999}.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:14px}.card{background:#1b1b1b;border:1px solid #333;border-radius:8px;padding:10px}img,video{max-width:100%;border-radius:4px;display:block}a{color:#9cf}code{color:#9f9}</style>");
    s.push_str("<h1>KAR — ROK gallery <small>live</small></h1>");
    s.push_str(&format!("<p><small>heartbeat: <code>{}</code> · {} media files · roots: {}</small></p>", esc(status.unwrap_or("unknown")), files.len(), esc(&roots.join(", "))));
    s.push_str("<div class=grid>");
    for f in files.iter().take(80) {
        let name = f.path.rsplit('/').next().unwrap_or(&f.path);
        let url = format!("/media?p={}", pct_encode(&f.path));
        s.push_str("<div class=card>");
        if f.kind == "video" {
            s.push_str(&format!("<video controls preload=metadata src=\"{}\"></video>", esc(&url)));
        } else if f.kind == "audio" {
            s.push_str(&format!("<audio controls src=\"{}\"></audio>", esc(&url)));
        } else {
            s.push_str(&format!("<a href=\"{}\"><img loading=lazy src=\"{}\" alt=\"{}\"></a>", esc(&url), esc(&url), esc(name)));
        }
        s.push_str(&format!("<div><a href=\"{}\">{}</a><br><small>{} · {}</small></div>", esc(&url), esc(name), fmt_size(f.size), esc(&f.path)));
        s.push_str("</div>");
    }
    s.push_str("</div>");
    s
}
fn json_entries(files: &[Entry]) -> String {
    let arr: Vec<serde_json::Value> = files.iter().take(200).map(|f| serde_json::json!({
        "path": f.path, "kind": f.kind, "size": f.size, "mtime_ms": f.mtime_ms
    })).collect();
    serde_json::json!({"count": files.len(), "files": arr}).to_string()
}

fn handle_conn(mut stream: TcpStream, files: &[Entry], roots: &[String], status: Option<&str>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let mut buf = [0u8; 4096];
    let n = match stream.read(&mut buf) { Ok(n) => n, Err(_) => return };
    let req = String::from_utf8_lossy(&buf[..n]);
    let first = req.lines().next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("/");
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let (code, ctype, body): (&str, &str, Vec<u8>) = if method != "GET" && method != "HEAD" {
        ("405 Method Not Allowed", "text/plain", b"GET only".to_vec())
    } else if path == "/" {
        ("200 OK", "text/html; charset=utf-8", html(files, roots, status).into_bytes())
    } else if path == "/api/status" {
        ("200 OK", "application/json", serde_json::json!({"ok": true, "files": files.len(), "heartbeat": status}).to_string().into_bytes())
    } else if path == "/api/files" {
        ("200 OK", "application/json", json_entries(files).into_bytes())
    } else if path == "/media" {
        let p = query.split('&').find_map(|kv| kv.strip_prefix("p=")).and_then(pct_decode);
        match p {
            Some(p) if roots.iter().any(|r| Path::new(&p).starts_with(Path::new(r))) => match fs::read(&p) {
                Ok(b) => ("200 OK", content_type(&p), b),
                Err(_) => ("404 Not Found", "text/plain", b"not found".to_vec()),
            },
            _ => ("403 Forbidden", "text/plain", b"not allowed".to_vec()),
        }
    } else {
        ("404 Not Found", "text/plain", b"not found".to_vec())
    };
    let head = format!("HTTP/1.1 {code}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n", body.len());
    let _ = stream.write_all(head.as_bytes());
    if method != "HEAD" { let _ = stream.write_all(&body); }
}

fn arg(args: &[String], name: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == name).map(|w| w[1].clone())
}

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    let cmd = args.first().map(|s| s.as_str()).unwrap_or("");
    let redis_addr = arg(&args, "--redis").unwrap_or_else(|| "127.0.0.1:6390".into());
    let roots: Vec<String> = arg(&args, "--roots")
        .unwrap_or_else(|| "C:/filmbench/rok/OPUS/stills;C:/filmbench/rok/OPUS/cuts;C:/filmbench/rok/OPUS/ref;C:/filmbench/rok/out".into())
        .split(';').filter(|s| !s.is_empty()).map(|s| s.to_string()).collect();
    match cmd {
        "files" => { println!("{}", json_entries(&scan(&roots))); }
        "status" => {
            match Redis::connect(&redis_addr) {
                Ok(mut r) => {
                    println!("{}", r.get_str("hrk:kar:status").ok().flatten().unwrap_or_else(|| "no heartbeat".into()));
                    if let Ok(Resp::Array(Some(items))) = r.cmd(&["XREVRANGE", "hrk:kar:events", "+", "-", "COUNT", "10"]) {
                        for it in items.iter().take(10) { println!("{it:?}"); }
                    }
                }
                Err(e) => { eprintln!("status: {e}"); std::process::exit(1); }
            }
        }
        "serve" => {
            let http = arg(&args, "--http").unwrap_or_else(|| "127.0.0.1:8799".into());
            let interval_ms: u64 = arg(&args, "--interval-ms").and_then(|s| s.parse().ok()).unwrap_or(2000);
            let listener = match TcpListener::bind(&http) {
                Ok(l) => l,
                Err(e) => { eprintln!("kar-service bind {http}: {e}"); std::process::exit(1); }
            };
            listener.set_nonblocking(true).ok();
            let mut redis = Redis::connect(&redis_addr).ok();
            let mut files = scan(&roots);
            let mut known: std::collections::HashMap<String, i64> = files.iter().map(|f| (f.path.clone(), f.mtime_ms)).collect();
            let mut last_scan = 0u64;
            let mut last_status: Option<String> = None;
            println!("kar-service http=http://{http} redis={redis_addr} roots={} files={}", roots.len(), files.len());
            let start = std::time::Instant::now();
            loop {
                let now = start.elapsed().as_millis() as u64;
                if now.saturating_sub(last_scan) >= interval_ms {
                    last_scan = now;
                    files = scan(&roots);
                    let mut fresh = Vec::new();
                    for f in &files {
                        if known.get(&f.path).copied() != Some(f.mtime_ms) {
                            known.insert(f.path.clone(), f.mtime_ms);
                            fresh.push((f.kind, f.path.clone(), f.size));
                        }
                    }
                    let status = serde_json::json!({
                        "service": "kar-service", "ok": true, "pid": std::process::id(),
                        "alive_at_ms": now_ms(), "interval_ms": interval_ms,
                        "files": files.len(), "new_this_cycle": fresh.len(), "roots": roots
                    }).to_string();
                    if let Some(r) = redis.as_mut() {
                        let _ = r.set_str("hrk:kar:status", &status);
                        for (kind, path, size) in &fresh {
                            let _ = r.xadd("hrk:kar:events", &[("ts", &now_ms().to_string()), ("kind", kind), ("path", path), ("size", &size.to_string())]);
                        }
                    }
                    last_status = Some(status);
                    if !fresh.is_empty() {
                        println!("kar-service new files: {}", fresh.len());
                    }
                }
                match listener.accept() {
                    Ok((s, _)) => handle_conn(s, &files, &roots, last_status.as_deref()),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(_) => {}
                }
                std::thread::sleep(Duration::from_millis(75));
            }
        }
        _ => {
            eprintln!("usage: kar-service serve [--redis 127.0.0.1:6390] [--http 127.0.0.1:8799] [--roots dir;dir] [--interval-ms 2000]");
            eprintln!("       kar-service status [--redis 127.0.0.1:6390]");
            eprintln!("       kar-service files [--roots dir;dir]");
            std::process::exit(2);
        }
    }
}
