# kar-service — KAR gallery + heartbeat microservice

Live view of the KAR film work (ROK rebuild, stills, cuts) on `http://127.0.0.1:8799/`, plus Redis heartbeat and file events for the habitat bus.

## Run

```sh
cargo build --release --offline
target/release/kar-service.exe serve \
  --redis 127.0.0.1:6390 --http 127.0.0.1:8799 \
  --roots "C:/filmbench/rok/OPUS/stills;C:/filmbench/rok/OPUS/cuts;C:/filmbench/rok/OPUS/ref;C:/filmbench/rok/out" \
  --interval-ms 2000
```

`kar-service files [--roots ...]` prints the JSON file list; `kar-service status [--redis ...]` prints the Redis heartbeat and last events. On this machine the release binary is also at `C:/herakles/.hrk/var/cargo-target/release/kar-service.exe` (shared `CARGO_TARGET_DIR`).

## HTTP surface

- `GET /` — auto-refreshing gallery: images, videos and audio from the roots, newest first; status/heartbeat line; ROK film plays inline.
- `GET /api/status` — `{ok, files, heartbeat}`.
- `GET /api/files` — `{count, files:[{path, kind, size, mtime_ms}]}`.
- `GET /media?p=<urlencoded path>` — serves a file only if its path is inside a configured root (403 otherwise).

## Redis contract

- `SET hrk:kar:status` every interval: `service`, `ok`, `pid`, `alive_at_ms`, `interval_ms`, `files`, `new_this_cycle`, `roots`.
- `XADD hrk:kar:events *` on new/changed media: `ts`, `kind`, `path`, `size` (`MAXLEN ~500`).

## Verified (2026-12-26, BENCHMARK)

- `cargo build --release --offline` -> ok.
- `files` -> 14 media files across 4 roots.
- `GET /` -> 200, 5318 bytes; `/media?p=...` -> 200, 268516 bytes; `/api/status` and Redis `GET hrk:kar:status` -> live heartbeat (`ok:true`, `files:14`).
- Service running under `o2ctl services list` as `kar-service`.
