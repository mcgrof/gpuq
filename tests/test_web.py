# SPDX-License-Identifier: MIT
import json
import tempfile
import threading
import unittest
import urllib.request
from pathlib import Path

from gpuq import snapshot, web
from gpuq.store import Store


class WebTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.config = {
            "host": "node-a", "database": str(root / "state/queue.sqlite3"),
            "telemetry_seconds": 5.0, "resources": {"gpu": {}},
            "web": {"bind": "127.0.0.1", "port": 0, "refresh_seconds": 3},
        }
        self.store = Store(self.config["database"])
        self.store.initialize()
        self.store.submit(
            user={"uid": 1000, "user": "user1000"}, resource="gpu",
            description="<b>Example</b> & more", experiment_id="demo", run_id="first",
            command=["/bin/true"], cwd="/tmp", run_dir=root / "first", expected_seconds=600,
        )
        self.store.claim("first", 1000)

    def tearDown(self):
        self.temp.cleanup()

    def test_render_escapes_and_lists_jobs(self):
        page = web.render(snapshot.build(self.config, self.store.jobs()), 10)
        self.assertIn("gpuq on node-a", page)
        self.assertIn("&lt;b&gt;Example&lt;/b&gt; &amp; more", page)
        self.assertNotIn("<b>Example</b>", page)
        self.assertIn("user1000", page)
        self.assertIn('content="10"', page)

    def test_validate_rejects_bad_settings(self):
        for block in ({"port": 0}, {"port": "80"}, {"bind": ""}, {"refresh_seconds": 0}, {"extra": 1}, []):
            with self.assertRaises(ValueError):
                web.validate(block)
        web.validate({"bind": "0.0.0.0", "port": 8787, "refresh_seconds": 10})
        self.assertEqual(web.settings({}, port=1234)["port"], 1234)
        self.assertEqual(web.settings(self.config)["refresh_seconds"], 3)

    def test_server_serves_html_json_and_health(self):
        server = web.Server(("127.0.0.1", 0), self.config, 3)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base = f"http://127.0.0.1:{server.server_address[1]}"
            with urllib.request.urlopen(base + "/") as reply:
                self.assertEqual(reply.status, 200)
                self.assertIn("text/html", reply.headers["Content-Type"])
                self.assertIn("user1000", reply.read().decode())
            with urllib.request.urlopen(base + "/snapshot.json") as reply:
                view = json.loads(reply.read())
                self.assertEqual(view["schema"], snapshot.SCHEMA)
                self.assertEqual(view["resources"][0]["active"]["run_id"], "first")
            with urllib.request.urlopen(base + "/healthz") as reply:
                self.assertEqual(reply.read(), b"ok\n")
            with self.assertRaises(urllib.error.HTTPError) as caught:
                urllib.request.urlopen(base + "/nothing")
            self.assertEqual(caught.exception.code, 404)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
