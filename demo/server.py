#!/usr/bin/env python3
"""CloudDrive: local invariant demonstrator; Python stdlib, SQLite, local blobs.

This does not run Go, PostgreSQL, Ceph, Kafka, or a production antivirus.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import mimetypes
import os
import re
import secrets
import sqlite3
import threading
import time
import uuid
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

ROOT = Path(__file__).resolve().parent
QUOTA_LIMIT = 10 * 1024 * 1024
MAX_FILE_SIZE = 5 * 1024 * 1024
BLOCK_MARKERS = (b"EICAR", b"CLOUDDRIVE_DEMO_BLOCK")


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class APIError(Exception):
    def __init__(self, status, code, message):
        self.status, self.code, self.message = status, code, message


class Store:
    def __init__(self, data_dir, delay=1.25):
        self.data_dir = Path(data_dir).resolve()
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.blobs = self.data_dir / "blobs"
        self.blobs.mkdir(exist_ok=True)
        self.db_path = self.data_dir / "demo.sqlite3"
        self.lock = threading.RLock()
        self.stop = threading.Event()
        self.wake = threading.Event()
        self.delay = delay
        self.generation = 0
        with closing(self.connect()) as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS quota (
                    id INTEGER PRIMARY KEY CHECK(id=1),
                    quota_limit INTEGER NOT NULL,
                    used INTEGER NOT NULL CHECK(used>=0),
                    reserved INTEGER NOT NULL CHECK(reserved>=0),
                    CHECK(used+reserved<=quota_limit)
                );
                INSERT OR IGNORE INTO quota VALUES(1,10485760,0,0);
                CREATE TABLE IF NOT EXISTS control (
                    id INTEGER PRIMARY KEY CHECK(id=1), paused INTEGER NOT NULL
                );
                INSERT OR IGNORE INTO control VALUES(1,0);
                CREATE TABLE IF NOT EXISTS files (
                    id TEXT PRIMARY KEY, name TEXT NOT NULL, size INTEGER NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('QUARANTINED','READY','BLOCKED')),
                    version INTEGER NOT NULL, created_at TEXT NOT NULL,
                    expected_sha256 TEXT NOT NULL, sha256 TEXT, block_reason TEXT,
                    UNIQUE(name,version)
                );
                CREATE TABLE IF NOT EXISTS idempotency (
                    key TEXT PRIMARY KEY, fingerprint TEXT NOT NULL,
                    file_id TEXT NOT NULL REFERENCES files(id)
                );
                CREATE TABLE IF NOT EXISTS events (
                    id TEXT PRIMARY KEY, name TEXT NOT NULL, message TEXT NOT NULL,
                    file_id TEXT, status TEXT NOT NULL, created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS outbox (
                    event_id TEXT PRIMARY KEY REFERENCES events(id),
                    file_id TEXT NOT NULL REFERENCES files(id),
                    status TEXT NOT NULL CHECK(status IN ('PENDING','PROCESSING','DONE')),
                    attempts INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS inbox (
                    event_id TEXT PRIMARY KEY REFERENCES outbox(event_id),
                    file_id TEXT NOT NULL, processed_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS shares (
                    token TEXT PRIMARY KEY, file_id TEXT NOT NULL REFERENCES files(id),
                    revoked INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL
                );
            """)
            # A process may stop between claim and commit. Durable work is replayed.
            db.execute("UPDATE outbox SET status='PENDING' WHERE status='PROCESSING'")
        self.thread = threading.Thread(target=self.worker, name="outbox-worker", daemon=True)
        self.thread.start()

    def connect(self):
        db = sqlite3.connect(self.db_path, timeout=15, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA busy_timeout=15000")
        return db

    @contextmanager
    def transaction(self):
        with self.lock:
            db = self.connect()
            try:
                db.execute("BEGIN IMMEDIATE")
                yield db
                self.assert_invariants(db)
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
            finally:
                db.close()

    @staticmethod
    def assert_invariants(db):
        quota = db.execute("SELECT * FROM quota WHERE id=1").fetchone()
        sums = db.execute("""SELECT
            COALESCE(SUM(CASE WHEN status='READY' THEN size ELSE 0 END),0) AS used,
            COALESCE(SUM(CASE WHEN status='QUARANTINED' THEN size ELSE 0 END),0) AS reserved
            FROM files""").fetchone()
        if quota["used"] != sums["used"] or quota["reserved"] != sums["reserved"]:
            raise RuntimeError("Quota accounting invariant violated")
        if quota["used"] + quota["reserved"] > quota["quota_limit"]:
            raise RuntimeError("Quota limit invariant violated")

    @staticmethod
    def event(db, name, message, file_id=None, status="OK"):
        event_id = uuid.uuid4().hex
        db.execute("INSERT INTO events VALUES(?,?,?,?,?,?)",
                   (event_id, name, message, file_id, status, now()))
        return event_id

    @staticmethod
    def public_file(row):
        return {k: row[k] for k in
                ("id", "name", "size", "status", "sha256", "version", "created_at", "block_reason")}

    def state(self):
        with self.lock, closing(self.connect()) as db:
            files = [self.public_file(r) for r in db.execute(
                "SELECT * FROM files ORDER BY created_at DESC,rowid DESC")]
            q = db.execute("SELECT * FROM quota WHERE id=1").fetchone()
            rows = db.execute("""SELECT e.*, o.status AS delivery_status
                FROM events e LEFT JOIN outbox o ON o.event_id=e.id
                ORDER BY e.rowid DESC LIMIT 100""").fetchall()
            events = [{**dict(r), "type": r["name"], "event_type": r["name"],
                       "event_id": r["id"], "details": r["message"],
                       "retryable": r["delivery_status"] is not None} for r in rows]
            return {
                "files": files,
                "quota": {"limit": q["quota_limit"], "used": q["used"], "reserved": q["reserved"]},
                "events": events,
                "worker": {"paused": bool(db.execute("SELECT paused FROM control WHERE id=1").fetchone()[0])},
                "counters": {
                    "outbox_pending": db.execute("SELECT COUNT(*) FROM outbox WHERE status!='DONE'").fetchone()[0],
                    "inbox_processed": db.execute("SELECT COUNT(*) FROM inbox").fetchone()[0],
                },
                "demo": {"storage": "SQLite + local immutable files", "max_file_size": MAX_FILE_SIZE,
                         "scanner": "SHA-256 integrity + EICAR/CLOUDDRIVE_DEMO_BLOCK markers only; no antivirus"},
            }

    def upload(self, name, body, key):
        digest = hashlib.sha256(body).hexdigest()
        fingerprint = hashlib.sha256(json.dumps([name, len(body), digest], ensure_ascii=False).encode()).hexdigest()
        blob_path = None
        try:
            with self.transaction() as db:
                existing = db.execute("SELECT * FROM idempotency WHERE key=?", (key,)).fetchone()
                if existing:
                    if existing["fingerprint"] != fingerprint:
                        raise APIError(409, "IDEMPOTENCY_CONFLICT", "Этот ключ уже использован для другого файла.")
                    row = db.execute("SELECT * FROM files WHERE id=?", (existing["file_id"],)).fetchone()
                    self.event(db, "UPLOAD_REPLAYED", "Повтор запроса вернул исходную версию без новой резервации.", row["id"])
                    return self.public_file(row), True
                q = db.execute("SELECT * FROM quota WHERE id=1").fetchone()
                if q["used"] + q["reserved"] + len(body) > q["quota_limit"]:
                    raise APIError(409, "QUOTA_EXCEEDED", "Недостаточно квоты: учтены готовые версии и резервы.")
                file_id = uuid.uuid4().hex
                version = db.execute("SELECT COALESCE(MAX(version),0)+1 FROM files WHERE name=?", (name,)).fetchone()[0]
                # Unique UUID path, exclusive creation; published blobs are never overwritten.
                blob_path = self.blobs / (file_id + ".blob")
                with blob_path.open("xb") as output:
                    output.write(body)
                    output.flush()
                    os.fsync(output.fileno())
                db.execute("INSERT INTO files VALUES(?,?,?,?,?,?,?,?,?)",
                           (file_id, name, len(body), "QUARANTINED", version, now(), digest, None, None))
                db.execute("UPDATE quota SET reserved=reserved+? WHERE id=1", (len(body),))
                db.execute("INSERT INTO idempotency VALUES(?,?,?)", (key, fingerprint, file_id))
                event_id = self.event(db, "FILE_UPLOADED", "Версия в карантине; квота зарезервирована, событие сохранено в outbox.", file_id, "PENDING")
                db.execute("INSERT INTO outbox VALUES(?,?,?,0,?)", (event_id, file_id, "PENDING", now()))
                row = db.execute("SELECT * FROM files WHERE id=?", (file_id,)).fetchone()
            self.wake.set()
            return self.public_file(row), False
        except BaseException:
            if blob_path is not None:
                blob_path.unlink(missing_ok=True)
            raise

    def pause(self, paused):
        with self.transaction() as db:
            db.execute("UPDATE control SET paused=? WHERE id=1", (int(paused),))
            self.event(db, "WORKER_PAUSED" if paused else "WORKER_RESUMED",
                       "Worker приостановлен: резервы и outbox сохранены." if paused else "Worker продолжает обработку outbox.")
        self.wake.set()
        return {"paused": paused}

    def retry(self, event_id):
        with self.transaction() as db:
            job = db.execute("SELECT * FROM outbox WHERE event_id=?", (event_id,)).fetchone()
            if not job:
                raise APIError(404, "EVENT_NOT_FOUND", "Повторять можно только событие FILE_UPLOADED из outbox.")
            # Do not steal an in-flight claim; its completion already delivers the event.
            if job["status"] != "PROCESSING":
                db.execute("UPDATE outbox SET status='PENDING' WHERE event_id=?", (event_id,))
            self.event(db, "EVENT_RETRY_REQUESTED", "Запрошена повторная доставка; inbox исключит повторный эффект.", job["file_id"], "PENDING")
        self.wake.set()
        return {"event_id": event_id, "queued": True}

    def share(self, file_id, base_url):
        with self.transaction() as db:
            row = db.execute("SELECT * FROM files WHERE id=?", (file_id,)).fetchone()
            if not row:
                raise APIError(404, "FILE_NOT_FOUND", "Версия не найдена.")
            if row["status"] != "READY":
                raise APIError(409, "FILE_NOT_READY", "Публичная ссылка доступна только для READY-версии.")
            token = secrets.token_urlsafe(24)
            db.execute("INSERT INTO shares VALUES(?,?,0,?)", (token, file_id, now()))
            self.event(db, "SHARE_CREATED", "Создана ссылка на конкретную неизменяемую READY-версию.", file_id)
        return {"url": base_url + "/s/" + token, "token": token}

    def revoke(self, token):
        with self.transaction() as db:
            row = db.execute("SELECT * FROM shares WHERE token=?", (token,)).fetchone()
            if not row:
                raise APIError(404, "SHARE_NOT_FOUND", "Ссылка не найдена.")
            db.execute("UPDATE shares SET revoked=1 WHERE token=?", (token,))
            if not row["revoked"]:
                self.event(db, "SHARE_REVOKED", "Ссылка отозвана; следующая проверка доступа отклонит скачивание.", row["file_id"])
        return {"revoked": True, "token": token}

    def download(self, file_id=None, token=None):
        with self.transaction() as db:
            if token is not None:
                share = db.execute("SELECT * FROM shares WHERE token=?", (token,)).fetchone()
                if not share:
                    raise APIError(404, "SHARE_NOT_FOUND", "Ссылка не найдена.")
                if share["revoked"]:
                    raise APIError(410, "SHARE_REVOKED", "Ссылка отозвана.")
                file_id = share["file_id"]
            row = db.execute("SELECT * FROM files WHERE id=?", (file_id,)).fetchone()
            if not row:
                raise APIError(404, "FILE_NOT_FOUND", "Версия не найдена.")
            if row["status"] != "READY":
                raise APIError(409, "FILE_NOT_READY", "Скачивание доступно только после перехода в READY.")
            try:
                body = (self.blobs / (row["id"] + ".blob")).read_bytes()
            except FileNotFoundError:
                raise APIError(409, "BLOB_MISSING", "Локальный объект отсутствует.")
            # Validate again at the delivery boundary, including external disk edits.
            if hashlib.sha256(body).hexdigest() != row["sha256"]:
                raise APIError(409, "INTEGRITY_ERROR", "Контрольная сумма объекта не совпала. Скачивание отклонено.")
            self.event(db, "SHARE_DOWNLOADED" if token else "FILE_DOWNLOADED", "Проверены READY, доступ и SHA-256; выданы исходные байты.", file_id)
            return self.public_file(row), body

    def reset(self):
        # Delete only this application's rows and UUID-named blobs, never a directory tree.
        with self.transaction() as db:
            self.generation += 1
            for table in ("shares", "inbox", "outbox", "events", "idempotency", "files"):
                db.execute("DELETE FROM " + table)
            db.execute("UPDATE quota SET used=0,reserved=0 WHERE id=1")
            db.execute("UPDATE control SET paused=0 WHERE id=1")
            self.event(db, "DEMO_RESET", "Очищены только локальные данные демонстрационного прототипа.")
            for path in self.blobs.glob("*.blob"):
                if re.fullmatch(r"[0-9a-f]{32}\.blob", path.name) and path.is_file():
                    path.unlink()
        self.wake.set()
        return {"reset": True}

    def worker(self):
        while not self.stop.is_set():
            try:
                with self.transaction() as db:
                    paused = db.execute("SELECT paused FROM control WHERE id=1").fetchone()[0]
                    job = None if paused else db.execute("SELECT * FROM outbox WHERE status='PENDING' ORDER BY rowid LIMIT 1").fetchone()
                    generation = self.generation
                    if job:
                        db.execute("UPDATE outbox SET status='PROCESSING',attempts=attempts+1 WHERE event_id=?", (job["event_id"],))
                        self.event(db, "WORKER_STARTED", "Worker получил событие из outbox; выполняется демонстрационная задержка.", job["file_id"], "PROCESSING")
                if not job:
                    self.wake.wait(0.25)
                    self.wake.clear()
                    continue
                if self.stop.wait(self.delay):
                    break
                with self.transaction() as db:
                    if generation != self.generation:
                        continue
                    if db.execute("SELECT paused FROM control WHERE id=1").fetchone()[0]:
                        db.execute("UPDATE outbox SET status='PENDING' WHERE event_id=?", (job["event_id"],))
                        continue
                    if db.execute("SELECT 1 FROM inbox WHERE event_id=?", (job["event_id"],)).fetchone():
                        db.execute("UPDATE outbox SET status='DONE' WHERE event_id=?", (job["event_id"],))
                        self.event(db, "DUPLICATE_IGNORED", "Inbox уже содержит event_id: квота, версия и результат не изменены.", job["file_id"])
                        continue
                    row = db.execute("SELECT * FROM files WHERE id=?", (job["file_id"],)).fetchone()
                    try:
                        body = (self.blobs / (row["id"] + ".blob")).read_bytes()
                        digest = hashlib.sha256(body).hexdigest()
                        reason = ("INTEGRITY_MISMATCH" if digest != row["expected_sha256"] else
                                  "DEMO_BLOCK_MARKER" if any(marker in body for marker in BLOCK_MARKERS) else None)
                    except OSError:
                        digest, reason = None, "BLOB_UNAVAILABLE"
                    status = "BLOCKED" if reason else "READY"
                    db.execute("UPDATE files SET status=?,sha256=?,block_reason=? WHERE id=?",
                               (status, digest, reason, row["id"]))
                    db.execute("UPDATE quota SET reserved=reserved-?,used=used+? WHERE id=1",
                               (row["size"], row["size"] if status == "READY" else 0))
                    db.execute("INSERT INTO inbox VALUES(?,?,?)", (job["event_id"], row["id"], now()))
                    db.execute("UPDATE outbox SET status='DONE' WHERE event_id=?", (job["event_id"],))
                    db.execute("UPDATE events SET status='DONE' WHERE id=?", (job["event_id"],))
                    self.event(db, "FILE_BLOCKED" if reason else "FILE_READY",
                               "Версия заблокирована: " + reason + "; резерв освобождён." if reason else
                               "SHA-256 совпал, демо-маркеры отсутствуют. Резерв переведён в used; это не антивирусная проверка.",
                               row["id"], status)
            except Exception as exc:
                # Preserve work after transient errors; transaction rolled back completely.
                print("Worker error:", type(exc).__name__, str(exc), flush=True)
                with self.transaction() as db:
                    db.execute("UPDATE outbox SET status='PENDING' WHERE status='PROCESSING'")
                self.stop.wait(0.5)

    def close(self):
        self.stop.set()
        self.wake.set()
        self.thread.join(timeout=3)


class Handler(BaseHTTPRequestHandler):
    server_version = "CloudDriveDemo/1.0"

    @property
    def store(self):
        return self.server.store

    def log_message(self, fmt, *args):
        print("%s %s" % (now(), fmt % args), flush=True)

    def check_origin(self):
        host = self.headers.get("Host", "")
        if host not in (f"127.0.0.1:{self.server.server_port}", f"localhost:{self.server.server_port}"):
            raise APIError(403, "LOCALHOST_ONLY", "Демо доступно только на localhost.")
        origin = self.headers.get("Origin")
        if origin and origin not in (f"http://127.0.0.1:{self.server.server_port}", f"http://localhost:{self.server.server_port}"):
            raise APIError(403, "ORIGIN_REJECTED", "Запрос должен исходить из локального демо.")

    def send_bytes(self, status, body, content_type, extra=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'")
        for key, value in (extra or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def send_json(self, status, body):
        self.send_bytes(status, json.dumps(body, ensure_ascii=False).encode(), "application/json; charset=utf-8")

    def read_body(self, limit):
        if self.headers.get("Transfer-Encoding"):
            raise APIError(400, "CONTENT_LENGTH_REQUIRED", "Передайте Content-Length; chunked upload не поддерживается.")
        try:
            length = int(self.headers.get("Content-Length", "-1"))
        except ValueError:
            length = -1
        if length < 0:
            raise APIError(411, "CONTENT_LENGTH_REQUIRED", "Требуется Content-Length.")
        if length > limit:
            # Drain ordinary oversized browser bodies before replying, so a client
            # sending 5 MiB + 1 receives a useful JSON 413 instead of a broken pipe.
            # Very large/slow requests are bounded and this connection is closed.
            self.connection.settimeout(5)
            remaining = min(length, 32 * 1024 * 1024)
            while remaining:
                part = self.rfile.read(min(remaining, 65536))
                if not part:
                    break
                remaining -= len(part)
            raise APIError(413, "FILE_TOO_LARGE", "Максимальный размер файла — 5 MiB." if limit == MAX_FILE_SIZE else "Слишком большой запрос.")
        self.connection.settimeout(20)
        body = self.rfile.read(length)
        if len(body) != length:
            raise APIError(400, "INCOMPLETE_BODY", "Тело запроса получено не полностью.")
        return body

    def read_json(self):
        if self.headers.get("Content-Length") is None and not self.headers.get("Transfer-Encoding"):
            return {}
        body = self.read_body(16384)
        try:
            value = json.loads(body) if body else {}
        except (ValueError, UnicodeDecodeError):
            raise APIError(400, "INVALID_JSON", "Некорректный JSON.")
        if not isinstance(value, dict):
            raise APIError(400, "INVALID_JSON", "Ожидался JSON-объект.")
        return value

    def do_GET(self):
        self.dispatch("GET")

    def do_POST(self):
        self.dispatch("POST")

    def dispatch(self, method):
        try:
            self.check_origin()
            path = urlsplit(self.path).path
            if method == "GET" and path == "/api/state":
                return self.send_json(200, self.store.state())
            match = re.fullmatch(r"/api/files/([0-9a-f]{32})/download", path)
            shared = re.fullmatch(r"/s/([A-Za-z0-9_-]{20,64})", path)
            if method == "GET" and (match or shared):
                row, body = self.store.download(file_id=match[1] if match else None,
                                                token=shared[1] if shared else None)
                fallback = re.sub(r"[^A-Za-z0-9._ -]", "_", row["name"]).strip(" .")[:100] or "download.bin"
                disposition = 'attachment; filename="' + fallback + '"; filename*=UTF-8\'\'' + quote(row["name"], safe="")
                return self.send_bytes(200, body, "application/octet-stream", {"Content-Disposition": disposition, "X-Content-SHA256": row["sha256"]})
            if method == "POST" and path == "/api/upload":
                try:
                    name = unquote(self.headers.get("X-File-Name", ""), errors="strict")
                except (UnicodeDecodeError, ValueError):
                    raise APIError(400, "INVALID_FILENAME", "Имя файла должно быть encodeURIComponent UTF-8.")
                if not name or len(name) > 255 or name in (".", "..") or any(ord(c) < 32 or c in "/\\" for c in name):
                    raise APIError(400, "INVALID_FILENAME", "Некорректное имя файла.")
                key = self.headers.get("Idempotency-Key", "")
                if not key or len(key) > 200 or any(ord(c) < 33 or ord(c) > 126 for c in key):
                    raise APIError(400, "IDEMPOTENCY_KEY_REQUIRED", "Требуется Idempotency-Key (до 200 ASCII-символов).")
                body = self.read_body(MAX_FILE_SIZE)
                row, replayed = self.store.upload(name, body, key)
                return self.send_json(200 if replayed else 201, {"file": row, "idempotent": replayed})
            if method == "POST" and path == "/api/worker/pause":
                data = self.read_json()
                if type(data.get("paused")) is not bool:
                    raise APIError(400, "INVALID_PAUSED", "Поле paused должно быть true или false.")
                return self.send_json(200, self.store.pause(data["paused"]))
            if method == "POST" and path == "/api/reset":
                self.read_json()
                return self.send_json(200, self.store.reset())
            match = re.fullmatch(r"/api/events/([0-9a-f]{32})/retry", path)
            if method == "POST" and match:
                self.read_json()
                return self.send_json(202, self.store.retry(match[1]))
            match = re.fullmatch(r"/api/files/([0-9a-f]{32})/share", path)
            if method == "POST" and match:
                self.read_json()
                return self.send_json(201, self.store.share(match[1], f"http://{self.headers['Host']}"))
            match = re.fullmatch(r"/api/shares/([A-Za-z0-9_-]{20,64})/revoke", path)
            if method == "POST" and match:
                self.read_json()
                return self.send_json(200, self.store.revoke(match[1]))
            if method == "GET" and not path.startswith("/api/") and not path.startswith("/s/"):
                static_root = ROOT / "static"
                static_name = "index.html" if path == "/" else unquote(path).lstrip("/")
                if static_name.startswith("static/"):
                    static_name = static_name[len("static/"):]
                target = (static_root / static_name).resolve()
                try:
                    target.relative_to(static_root.resolve())
                except ValueError:
                    raise APIError(404, "NOT_FOUND", "Не найдено.")
                if target.is_file():
                    content_type = mimetypes.guess_type(str(target))[0] or "application/octet-stream"
                    if content_type.startswith("text/") or content_type in ("application/javascript", "application/json"):
                        content_type += "; charset=utf-8"
                    return self.send_bytes(200, target.read_bytes(), content_type)
            raise APIError(404, "NOT_FOUND", "Не найдено.")
        except APIError as exc:
            self.send_json(exc.status, {"error": exc.message, "code": exc.code})
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            return
        except Exception as exc:
            print("Request error:", type(exc).__name__, str(exc), flush=True)
            self.send_json(500, {"error": "Внутренняя ошибка демонстрационного сервера.", "code": "INTERNAL_ERROR"})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--data-dir", type=Path, default=ROOT / ".data", help="Isolated demo/test data directory")
    parser.add_argument("--worker-delay", type=float, default=1.25, help="Visible job delay in seconds (default: 1.25)")
    args = parser.parse_args()
    if args.worker_delay < 0:
        parser.error("--worker-delay must be non-negative")
    store = Store(args.data_dir, args.worker_delay)
    try:
        server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    except BaseException:
        store.close()
        raise
    server.store = store
    server.daemon_threads = True
    print(f"CloudDrive local demo: http://127.0.0.1:{server.server_port}", flush=True)
    print("Python/SQLite/local immutable blobs. SHA-256 + test markers only: NOT an antivirus.", flush=True)
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        print("\nStopping demo.", flush=True)
    finally:
        server.server_close()
        store.close()


if __name__ == "__main__":
    main()
