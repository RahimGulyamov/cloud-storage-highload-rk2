#!/usr/bin/env python3
"""Black-box API tests for the local CloudDrive invariant demonstration.

Run from the project root with ``python3 demo/test_server.py``. A separate
server and temporary storage are created; the presenter's demo data is untouched.
"""

import hashlib
import http.client
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from urllib.parse import quote, urlsplit


MIB = 1024 * 1024


class CloudDriveAPITest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix="clouddrive-api-tests-")
        cls.server_log = tempfile.TemporaryFile(mode="w+b")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            cls.port = sock.getsockname()[1]
        cls.start_server()

    @classmethod
    def start_server(cls):
        cls.process = subprocess.Popen(
            [sys.executable, str(Path(__file__).with_name("server.py")),
             "--port", str(cls.port), "--data-dir", cls.temp.name],
            stdout=cls.server_log, stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                conn = http.client.HTTPConnection("127.0.0.1", cls.port, timeout=1)
                conn.request("GET", "/api/state")
                response = conn.getresponse()
                response.read()
                conn.close()
                if response.status == 200:
                    return
            except OSError:
                pass
            if cls.process.poll() is not None:
                break
            time.sleep(0.05)
        cls.process.terminate()
        cls.process.wait(timeout=5)
        cls.server_log.seek(0)
        raise RuntimeError("Demo server did not start:\n" + cls.server_log.read().decode())

    @classmethod
    def tearDownClass(cls):
        cls.process.terminate()
        try:
            cls.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            cls.process.kill()
            cls.process.wait(timeout=5)
        cls.server_log.close()
        cls.temp.cleanup()

    def request(self, method, path, body=None, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            response = conn.getresponse()
            return response.status, dict(response.getheaders()), response.read()
        finally:
            conn.close()

    def api(self, method, path, payload=None, expected=200):
        body = None if payload is None else json.dumps(payload).encode()
        status, _, raw = self.request(
            method, path, body, {"Content-Type": "application/json"})
        self.assertEqual(status, expected, raw.decode(errors="replace"))
        return json.loads(raw)

    def setUp(self):
        self.api("POST", "/api/reset")
        self.api("POST", "/api/worker/pause", {"paused": True})

    def upload(self, name, data, key, expected=201):
        status, _, raw = self.request("POST", "/api/upload", data, {
            "Content-Type": "application/octet-stream",
            "X-File-Name": quote(name, safe=""),
            "Idempotency-Key": key,
        })
        self.assertEqual(status, expected, raw.decode(errors="replace"))
        return json.loads(raw)

    def state(self):
        return self.api("GET", "/api/state")

    def wait_for(self, predicate, message, timeout=10):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = self.state()
            if predicate(last):
                return last
            time.sleep(0.07)
        self.fail(message + ": " + json.dumps(last, ensure_ascii=False))

    def resume_until(self, file_id, status="READY"):
        self.api("POST", "/api/worker/pause", {"paused": False})
        return self.wait_for(
            lambda s: any(f["id"] == file_id and f["status"] == status for f in s["files"]),
            "File did not reach " + status,
        )

    def test_upload_reserves_quota_then_downloads_exact_bytes_and_sha(self):
        data = b"Actual uploaded bytes\n\x00\xff\x80"
        result = self.upload("реальный файл.bin", data, "upload-exact-bytes")
        file = result["file"]
        self.assertEqual(file["status"], "QUARANTINED")
        self.assertEqual(file["name"], "реальный файл.bin")
        state = self.state()
        self.assertEqual(state["quota"]["reserved"], len(data))
        self.assertEqual(state["quota"]["used"], 0)
        status, _, _ = self.request("GET", "/api/files/" + file["id"] + "/download")
        self.assertNotEqual(status, 200, "Quarantined bytes must never be downloadable")

        state = self.resume_until(file["id"])
        ready = next(f for f in state["files"] if f["id"] == file["id"])
        self.assertEqual(ready["sha256"], hashlib.sha256(data).hexdigest())
        self.assertEqual(state["quota"]["used"], len(data))
        self.assertEqual(state["quota"]["reserved"], 0)
        status, headers, downloaded = self.request("GET", "/api/files/" + file["id"] + "/download")
        self.assertEqual(status, 200)
        self.assertEqual(downloaded, data)
        self.assertIn("attachment", headers.get("Content-Disposition", ""))
        self.assertIn("filename*=UTF-8''", headers.get("Content-Disposition", ""))

    def test_idempotency_replay_and_payload_conflict(self):
        first = self.upload("replay.txt", b"one effect", "repeat-key")
        replay = self.upload("replay.txt", b"one effect", "repeat-key", expected=200)
        self.assertEqual(first["file"]["id"], replay["file"]["id"])
        self.assertTrue(replay["idempotent"])
        self.upload("replay.txt", b"changed bytes", "repeat-key", expected=409)
        state = self.state()
        self.assertEqual(len(state["files"]), 1)
        self.assertEqual(state["quota"]["reserved"], len(b"one effect"))
        self.assertEqual(state["counters"]["outbox_pending"], 1)

    def test_immutable_old_version_remains_available_during_new_check(self):
        first = self.upload("report.txt", b"version one", "version-one")["file"]
        self.resume_until(first["id"])
        self.api("POST", "/api/worker/pause", {"paused": True})
        second = self.upload("report.txt", b"version two", "version-two")["file"]
        self.assertEqual(second["version"], first["version"] + 1)
        self.assertNotEqual(first["id"], second["id"])
        status, _, downloaded = self.request("GET", "/api/files/" + first["id"] + "/download")
        self.assertEqual(status, 200)
        self.assertEqual(downloaded, b"version one")
        status, _, _ = self.request("GET", "/api/files/" + second["id"] + "/download")
        self.assertNotEqual(status, 200)
        self.resume_until(second["id"])
        status, _, downloaded = self.request("GET", "/api/files/" + first["id"] + "/download")
        self.assertEqual((status, downloaded), (200, b"version one"))

    def test_max_file_size_and_quota_include_reservations(self):
        self.upload("too-large.bin", b"z" * (5 * MIB + 1), "too-large", expected=413)
        self.assertEqual(len(self.state()["files"]), 0)
        data = b"q" * (5 * MIB)
        self.upload("quota-one.bin", data, "quota-one")
        self.upload("quota-two.bin", data, "quota-two")
        state = self.state()
        self.assertEqual(state["quota"]["limit"], 10 * MIB)
        self.assertEqual(state["quota"]["reserved"], 10 * MIB)
        self.assertEqual(state["quota"]["used"], 0)
        status, _, raw = self.request("POST", "/api/upload", b"x", {
            "X-File-Name": "quota-three.bin", "Idempotency-Key": "quota-three"})
        self.assertIn(status, (409, 413, 422, 507), raw.decode(errors="replace"))
        state = self.state()
        self.assertEqual(len(state["files"]), 2)
        self.assertEqual(state["quota"]["reserved"], 10 * MIB)

    def test_demo_blocklist_releases_reservation_and_denies_download(self):
        file = self.upload("blocked-demo.txt", b"prefix CLOUDDRIVE_DEMO_BLOCK suffix", "blocked-file")["file"]
        state = self.resume_until(file["id"], status="BLOCKED")
        self.assertEqual(state["quota"]["reserved"], 0)
        self.assertEqual(state["quota"]["used"], 0)
        status, _, _ = self.request("GET", "/api/files/" + file["id"] + "/download")
        self.assertNotEqual(status, 200)
        status, _, _ = self.request("POST", "/api/files/" + file["id"] + "/share")
        self.assertNotIn(status, (200, 201))

    def test_concurrent_uploads_cannot_overreserve_quota(self):
        data = b"concurrent quota reservation\n" * (4 * MIB // 29)
        # Three individually valid files together exceed the account limit.
        data = data.ljust(4 * MIB, b"x")

        def submit(index):
            return self.request("POST", "/api/upload", data, {
                "X-File-Name": "concurrent-%s.bin" % index,
                "Idempotency-Key": "concurrent-%s" % index,
            })[0]

        with ThreadPoolExecutor(max_workers=3) as pool:
            statuses = list(pool.map(submit, range(3)))
        self.assertEqual(statuses.count(201), 2, statuses)
        self.assertEqual(sum(code in (409, 413, 422, 507) for code in statuses), 1, statuses)
        state = self.state()
        self.assertEqual(len(state["files"]), 2)
        self.assertEqual(state["quota"]["used"], 0)
        self.assertEqual(state["quota"]["reserved"], 8 * MIB)

    def test_share_revocation_rechecks_access(self):
        data = b"a real shared file"
        file = self.upload("shared.txt", data, "share-file")["file"]
        self.resume_until(file["id"])
        status, _, raw = self.request("POST", "/api/files/" + file["id"] + "/share")
        self.assertIn(status, (200, 201), raw.decode(errors="replace"))
        share = json.loads(raw)
        self.assertTrue(share["token"])
        share_path = urlsplit(share["url"]).path
        status, _, downloaded = self.request("GET", share_path)
        self.assertEqual((status, downloaded), (200, data))
        self.api("POST", "/api/shares/" + share["token"] + "/revoke")
        status, _, _ = self.request("GET", share_path)
        self.assertIn(status, (403, 404, 410))
        status, _, downloaded = self.request("GET", "/api/files/" + file["id"] + "/download")
        self.assertEqual((status, downloaded), (200, data))

    def test_replayed_event_is_recorded_without_second_quota_effect(self):
        data = b"inbox deduplication"
        file = self.upload("inbox.txt", data, "inbox-file")["file"]
        state = self.resume_until(file["id"])
        self.api("POST", "/api/worker/pause", {"paused": True})
        event = next(e for e in state["events"]
                     if e["name"] == "FILE_UPLOADED" and e["file_id"] == file["id"])
        inbox_before = state["counters"]["inbox_processed"]
        self.api("POST", "/api/events/" + str(event["id"]) + "/retry", expected=202)
        self.assertEqual(self.state()["counters"]["outbox_pending"], 1)
        self.api("POST", "/api/worker/pause", {"paused": False})
        state = self.wait_for(lambda s: s["counters"]["outbox_pending"] == 0,
                              "Replayed outbox event did not finish")
        self.assertEqual(state["counters"]["inbox_processed"], inbox_before)
        self.assertEqual(state["quota"]["used"], len(data))
        self.assertEqual(state["quota"]["reserved"], 0)
        self.assertEqual(len(state["files"]), 1)
        self.assertEqual(next(f for f in state["files"] if f["id"] == file["id"])["status"], "READY")

    def test_quarantined_blob_and_outbox_survive_process_restart(self):
        data = b"durable pending work survives a server restart\x00\xff"
        file = self.upload("restart.bin", data, "restart-file")["file"]
        self.assertEqual(self.state()["counters"]["outbox_pending"], 1)
        cls = type(self)
        cls.process.terminate()
        cls.process.wait(timeout=5)
        cls.start_server()
        state = self.resume_until(file["id"])
        self.assertEqual(state["quota"]["used"], len(data))
        self.assertEqual(state["quota"]["reserved"], 0)
        status, _, downloaded = self.request("GET", "/api/files/" + file["id"] + "/download")
        self.assertEqual((status, downloaded), (200, data))

    def test_static_routes_deliver_the_real_frontend_assets(self):
        static = Path(__file__).with_name("static")
        for route, filename, content_type in (
            ("/", "index.html", "text/html"),
            ("/static/app.js", "app.js", "javascript"),
            ("/static/style.css", "style.css", "text/css"),
        ):
            with self.subTest(route=route):
                status, headers, body = self.request("GET", route)
                self.assertEqual(status, 200)
                self.assertEqual(body, (static / filename).read_bytes())
                self.assertGreater(len(body), 100)
                self.assertIn(content_type, headers.get("Content-Type", ""))

    def test_integrity_mismatch_blocks_tampered_quarantined_blob(self):
        data = b"original bytes accepted by upload"
        file = self.upload("integrity.txt", data, "integrity-file")["file"]
        blob = Path(type(self).temp.name) / "blobs" / (file["id"] + ".blob")
        self.assertEqual(blob.read_bytes(), data)
        # This deliberate on-disk corruption models a storage-integrity fault;
        # the public API itself never overwrites an existing immutable blob.
        blob.chmod(0o600)
        blob.write_bytes(b"tampered content after the upload transaction")
        state = self.resume_until(file["id"], status="BLOCKED")
        blocked = next(f for f in state["files"] if f["id"] == file["id"])
        self.assertEqual(blocked["block_reason"], "INTEGRITY_MISMATCH")
        self.assertEqual(state["quota"]["used"], 0)
        self.assertEqual(state["quota"]["reserved"], 0)
        status, _, _ = self.request("GET", "/api/files/" + file["id"] + "/download")
        self.assertNotEqual(status, 200)


if __name__ == "__main__":
    unittest.main(verbosity=2)
