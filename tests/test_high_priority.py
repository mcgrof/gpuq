# SPDX-License-Identifier: MIT
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import argparse

from gpuq import motd, runner, snapshot
from gpuq.cli import execute
from gpuq.config import account, load, run_path
from gpuq.store import PREEMPT_STOP, Store


class HighPriorityQueueTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.store = Store(self.root / "queue.sqlite3")
        self.store.initialize()

    def tearDown(self):
        self.temp.cleanup()

    def submit(self, name, uid=1000, priority="normal", expected=60, command=("/bin/true",), **extra):
        return self.store.submit(
            user={"uid": uid, "user": f"user{uid}"}, resource="gpu", description="Example",
            experiment_id="demo", run_id=name, command=list(command), cwd="/tmp",
            run_dir=self.root / name, expected_seconds=expected, priority=priority, **extra,
        )

    def test_high_claims_before_every_normal_and_low_job_fifo_among_high(self):
        self.submit("low", priority="low")
        self.submit("normal", 1001)
        self.submit("high-1", 1002, priority="high")
        self.submit("high-2", 1003, priority="high")
        for name, uid in (("low", 1000), ("normal", 1001), ("high-2", 1003)):
            self.assertFalse(self.store.claim(name, uid))
        self.assertTrue(self.store.claim("high-1", 1002))
        self.store.finish("high-1", 1002, state="completed", exit_code=0)
        self.assertFalse(self.store.claim("normal", 1001))
        self.assertTrue(self.store.claim("high-2", 1003))
        self.store.finish("high-2", 1003, state="completed", exit_code=0)
        self.assertFalse(self.store.claim("low", 1000))
        self.assertTrue(self.store.claim("normal", 1001))

    def test_high_runtime_is_capped_and_enforced_as_a_timeout(self):
        with self.assertRaises(ValueError):
            self.submit("too-long", priority="high", expected=301)
        self.assertEqual(self.submit("capped", priority="high", expected=60)["timeout_seconds"], 300)
        self.assertEqual(self.submit("shorter", 1001, priority="high", timeout_seconds=90)["timeout_seconds"], 90)
        self.assertEqual(self.submit("longer", 1002, priority="high", timeout_seconds=9000)["timeout_seconds"], 300)
        self.assertIsNone(self.submit("normal", expected=86400)["timeout_seconds"])
        # A deployment can set its own cap.
        job = self.submit("custom", 1003, priority="high", expected=600, high_limits={"high_max_minutes": 10})
        self.assertEqual(job["timeout_seconds"], 600)
        events = self.store.events("capped")
        self.assertEqual(json.loads(events[0]["details_json"]), {"priority": "high", "timeout_seconds": 300})

    def test_worker_caps_a_high_run_even_if_its_row_was_written_without_a_timeout(self):
        config = {"high_max_minutes": 2}
        self.assertEqual(runner.effective_limits(config, {"priority": "high", "timeout_seconds": None})
                         ["timeout_seconds"], 120)
        self.assertEqual(runner.effective_limits(config, {"priority": "high", "timeout_seconds": 9999})
                         ["timeout_seconds"], 120)
        self.assertEqual(runner.effective_limits(config, {"priority": "high", "timeout_seconds": 30})
                         ["timeout_seconds"], 30)
        self.assertIsNone(runner.effective_limits(config, {"priority": "normal", "timeout_seconds": None})
                          ["timeout_seconds"])

    def test_high_quota_one_unfinished_per_user_and_per_hour(self):
        self.submit("first", priority="high")
        with self.assertRaises(ValueError):
            self.submit("second", priority="high")
        self.submit("other-user", 1001, priority="high")  # the limit is per user
        self.store.finish("first", 1000, state="completed", exit_code=0)
        limits = {"high_per_hour": 2}
        self.submit("third", priority="high", high_limits=limits)
        self.store.finish("third", 1000, state="completed", exit_code=0)
        with self.assertRaises(ValueError):
            self.submit("fourth", priority="high", high_limits=limits)
        self.submit("normal-ok")  # normal submissions are unaffected

    def test_high_job_preempts_another_users_normal_run_with_a_short_grace(self):
        self.submit("normal-1", 1000, preempt_grace_seconds=900)
        self.store.claim("normal-1", 1000)
        self.submit("normal-2", 1001)
        self.submit("high", 1002, priority="high")
        self.assertIsNone(self.store.preempt_for("normal-2", 1001))  # normal never preempts normal
        self.assertEqual(self.store.preempt_for("high", 1002, 45), "normal-1")
        row = self.store.get("normal-1")
        self.assertEqual((row["state"], row["preempt_requested"], row["yield_grace_seconds"]), ("running", 1, 45))
        self.assertEqual(runner.preemption_grace(row), 45)
        self.assertIsNone(self.store.preempt_for("high", 1002, 45))  # already requested
        self.assertFalse(self.store.claim("high", 1002))  # the slot stays held until the run drains
        event = self.store.events("normal-1")[-1]
        self.assertEqual(event["event"], "preemption_requested")
        self.assertEqual(json.loads(event["details_json"])["reason"], "high-priority high")

    def test_preempted_run_is_requeued_at_the_front_of_its_tier_and_restarts(self):
        self.submit("normal-1", 1000)
        self.store.claim("normal-1", 1000)
        self.submit("normal-2", 1001)
        self.submit("high", 1002, priority="high")
        self.store.preempt_for("high", 1002, 60)
        self.store.requeue("normal-1", 1000, "gpuq-normal-1-r1.service")
        row = self.store.get("normal-1")
        self.assertEqual((row["state"], row["preempt_requested"], row["yield_grace_seconds"], row["requeues"]),
                         ("queued", 0, None, 1))
        self.assertFalse(self.store.claim("normal-1", 1000))
        self.assertTrue(self.store.claim("high", 1002))
        self.store.finish("high", 1002, state="completed", exit_code=0)
        self.submit("normal-3", 1003)  # arrived while the high job ran
        self.assertFalse(self.store.claim("normal-2", 1001))
        self.assertFalse(self.store.claim("normal-3", 1003))
        self.assertTrue(self.store.claim("normal-1", 1000))  # kept its place, first in the normal tier
        view = snapshot.build({"host": "h", "database": str(self.store.path), "telemetry_seconds": 5,
                               "resources": {"gpu": {}}}, self.store.jobs())
        self.assertEqual(view["resources"][0]["active"]["run_id"], "normal-1")

    def test_high_job_shortens_an_existing_low_preemption_and_keeps_a_stop_request(self):
        self.submit("low", priority="low", preempt_grace_seconds=900)
        self.store.claim("low", 1000)
        self.submit("normal", 1001)
        self.assertEqual(self.store.preempt_for("normal", 1001), "low")
        self.assertIsNone(self.store.get("low")["yield_grace_seconds"])
        self.submit("high", 1002, priority="high")
        self.assertEqual(self.store.preempt_for("high", 1002, 30), "low")
        self.assertEqual(runner.preemption_grace(self.store.get("low")), 30)
        self.store.finish("low", 1000, state="cancelled")
        self.store.finish("high", 1002, state="cancelled")
        self.store.finish("normal", 1001, state="cancelled")
        self.submit("mine")
        self.assertTrue(self.store.claim("mine", 1000))
        self.store.request_preemption("mine", 1000, PREEMPT_STOP)
        self.submit("high-2", 1002, priority="high")
        self.store.preempt_for("high-2", 1002, 30)
        row = self.store.get("mine")
        self.assertEqual((row["preempt_requested"], row["yield_grace_seconds"]), (PREEMPT_STOP, 30))

    def test_high_job_does_not_preempt_high_tandem_or_draining_runs(self):
        self.submit("high-1", priority="high")
        self.store.claim("high-1", 1000)
        self.submit("high-2", 1001, priority="high")
        self.assertIsNone(self.store.preempt_for("high-2", 1001))
        self.store.finish("high-1", 1000, state="completed", exit_code=0)
        self.store.finish("high-2", 1001, state="cancelled")
        self.submit("member", command=("/usr/bin/python3", "-m", "gpuq", "_tandem-member", "member"))
        self.store.claim("member", 1000)
        self.submit("high-3", 1002, priority="high")
        self.assertIsNone(self.store.preempt_for("high-3", 1002))
        self.store.finish("member", 1000, state="completed", exit_code=0)
        self.submit("draining", 1003)
        self.store.claim("draining", 1003)
        self.store.cancel("draining", 1003)
        self.assertIsNone(self.store.preempt_for("high-3", 1002))

    def test_status_motd_and_snapshot_mark_high_jobs(self):
        self.submit("normal")
        self.store.claim("normal", 1000)
        self.submit("high", 1001, priority="high")
        jobs = self.store.jobs()
        self.assertIn("queued (high)", motd.render(jobs))
        config = {"host": "h", "database": str(self.store.path), "telemetry_seconds": 5, "resources": {"gpu": {}}}
        view = snapshot.build(config, jobs)
        self.assertEqual([(job["run_id"], job["priority"], job["position"]) for job in view["resources"][0]["queue"]],
                         [("high", "high", 1)])
        self.assertIn("1. user1001 demo [high]", snapshot.waybar(view)["tooltip"])

    def test_config_validates_high_limits(self):
        base = {"host": "h", "database": "/tmp/q.sqlite3", "artifact_root": "/tmp/runs",
                "resources": {"gpu": {"guard_mode": "exit-zero-idle", "guard": ["/bin/true"]}}}
        path = self.root / "config.json"
        for bad in ({"high_max_minutes": 0}, {"high_per_hour": 1.5}, {"high_preempt_grace_seconds": -1},
                    {"high_max_minutes": "5"}):
            path.write_text(json.dumps({**base, **bad}))
            with self.assertRaises(ValueError):
                load(path)
        path.write_text(json.dumps({**base, "high_max_minutes": 3, "high_preempt_grace_seconds": 0}))
        self.assertEqual(runner.high_limits(load(path)),
                         {"high_max_minutes": 3, "high_preempt_grace_seconds": 0, "high_per_hour": 6})


class HighPriorityWorkerTests(unittest.TestCase):
    """Run the real worker and finalizer (systemd calls mocked) against a temporary queue."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.user = account()
        self.config = {
            "host": "test", "path": str(self.root / "config.json"),
            "database": str(self.root / "state/queue.sqlite3"), "artifact_root": str(self.root / "runs"),
            "poll_seconds": 0.1, "telemetry_seconds": 1,
            "high_preempt_grace_seconds": 1, "high_max_minutes": 5,
            "resources": {"gpu": {"guard_mode": "exit-zero-idle", "guard": ["/bin/true"]}},
        }
        self.store = Store(self.config["database"])
        self.store.initialize()

    def tearDown(self):
        self.temp.cleanup()

    def submit(self, name, script, uid=None, priority="normal", **extra):
        uid = self.user["uid"] if uid is None else uid
        directory = run_path(self.config, self.user, "demo", name)
        directory.mkdir(parents=True)
        return self.store.submit(
            user={"uid": uid, "user": "someone"}, resource="gpu", description="Example",
            experiment_id="demo", run_id=name, command=[sys.executable, "-c", script], cwd=str(self.root),
            run_dir=directory, expected_seconds=60, priority=priority, **extra,
        )

    def finalize(self, name, service_result="exit-code"):
        launched = []

        def systemctl(command, **kwargs):
            if command[:2] == ["systemctl", "--user"]:
                return subprocess.CompletedProcess(command, 0, "stop-post\n", "")
            return subprocess.run(command, **kwargs)

        environment = {"SERVICE_RESULT": service_result, "INVOCATION_ID": "test"}
        with patch.dict(os.environ, environment), patch("gpuq.runner.subprocess.run", side_effect=systemctl), \
                patch("gpuq.runner.launch", side_effect=lambda config, job: launched.append(job["unit"])), \
                patch("builtins.print"):
            runner.finalize(self.config, name)
        return launched

    def run_worker(self, name):
        with patch("builtins.print"):
            return runner.worker(self.config, name)

    def test_payload_ignoring_the_notice_is_terminated_after_the_short_grace_and_requeued(self):
        # The payload ignores SIGUSR1 and would run for a minute; its own grace is 15 minutes.
        self.submit("normal", "import signal, time; signal.signal(signal.SIGUSR1, signal.SIG_IGN); time.sleep(60)",
                    preempt_grace_seconds=900)
        asked = {}

        def high_job_arrives():
            time.sleep(0.5)
            self.submit("high", "pass", uid=self.user["uid"] + 1, priority="high")
            asked["at"] = time.monotonic()
            asked["run"] = self.store.preempt_for("high", self.user["uid"] + 1,
                                                  self.config["high_preempt_grace_seconds"])

        thread = threading.Thread(target=high_job_arrives)
        thread.start()
        self.run_worker("normal")
        waited = time.monotonic() - asked["at"]
        thread.join()
        self.assertEqual(asked["run"], "normal")
        self.assertLess(waited, 10)  # 1 s grace plus polling and termination, not 15 minutes
        job = self.store.get("normal")
        outcome = json.loads((Path(job["run_dir"]) / "outcome.json").read_text())
        self.assertTrue(outcome["preempted"])
        notice = json.loads((Path(job["run_dir"]) / "preempt.json").read_text())
        self.assertEqual((notice["grace_seconds"], notice["mode"]), (1, "requeue"))
        self.assertEqual(self.finalize("normal"), ["gpuq-normal-r1.service"])
        job = self.store.get("normal")
        self.assertEqual((job["state"], job["requeues"], job["unit"]), ("queued", 1, "gpuq-normal-r1.service"))
        self.assertEqual([e["event"] for e in self.store.events("normal")],
                         ["submitted", "started", "preemption_requested", "requeued"])

    def test_checkpointing_payload_exits_on_the_signal_and_resumes_with_the_next_attempt(self):
        script = ("import os, signal, sys, time, pathlib\n"
                  "ckpt = pathlib.Path(os.environ['GPUQ_RUN_DIR'], 'checkpoints'); ckpt.mkdir(exist_ok=True)\n"
                  "(ckpt / ('attempt' + os.environ['GPUQ_ATTEMPT'])).touch()\n"
                  "if os.environ['GPUQ_ATTEMPT'] != '1': sys.exit(0)\n"
                  "signal.signal(signal.SIGUSR1, lambda *a: sys.exit(75))\n"
                  "time.sleep(60)\n")
        self.submit("normal", script)

        def high_job_arrives():
            self.submit("high", "pass", uid=self.user["uid"] + 1, priority="high")
            self.store.preempt_for("high", self.user["uid"] + 1, 30)

        timer = threading.Timer(0.5, high_job_arrives)
        timer.start()
        self.assertEqual(self.run_worker("normal"), 75)
        timer.join()
        self.assertEqual(self.finalize("normal"), ["gpuq-normal-r1.service"])
        self.assertEqual(self.store.get("normal")["state"], "queued")
        # The high job runs and finishes; the preempted run then claims again and completes.
        self.store.finish("high", self.user["uid"] + 1, state="completed", exit_code=0)
        self.assertEqual(self.run_worker("normal"), 0)
        self.finalize("normal", "success")
        job = self.store.get("normal")
        self.assertEqual((job["state"], job["requeues"]), ("completed", 1))
        self.assertEqual(sorted(p.name for p in (Path(job["run_dir"]) / "checkpoints").iterdir()),
                         ["attempt1", "attempt2"])

    def test_high_run_that_overruns_its_cap_fails_with_a_timeout(self):
        self.config["high_max_minutes"] = 0.01  # 0.6 s
        self.submit("high", "import time; time.sleep(60)", priority="high")
        started = time.monotonic()
        self.run_worker("high")
        self.assertLess(time.monotonic() - started, 10)
        self.finalize("high")
        job = self.store.get("high")
        self.assertEqual((job["state"], job["service_result"]), ("failed", "timeout"))

    def cli(self, action, **fields):
        args = argparse.Namespace(action=action, config=self.config["path"], **fields)
        with patch("gpuq.cli.load", return_value=self.config), patch("builtins.print"):
            return execute(args)

    def test_cli_refuses_an_overlong_high_job_and_leaves_no_run_directory(self):
        with self.assertRaises(ValueError):
            self.cli("submit", resource="gpu", experiment="demo", description="", command=["--", "/bin/true"],
                     cwd=str(self.root), expected_minutes=6, parent_run=None, priority="high",
                     preempt_signal="SIGUSR1", preempt_grace_minutes=15, timeout_minutes=None,
                     idle_minutes=None, idle_percent=5)
        self.assertEqual(self.store.jobs(include_history=True), [])
        self.assertEqual(list((self.root / "runs/demo").iterdir()), [])

    def test_reconcile_restarts_a_preempted_run_instead_of_failing_it(self):
        self.submit("normal", "pass")
        self.store.claim("normal", self.user["uid"])
        self.submit("high", "pass", uid=self.user["uid"] + 1, priority="high")
        self.store.preempt_for("high", self.user["uid"] + 1, 30)
        # The finalizer never ran (for example, the host rebooted); the unit is gone.
        inactive = subprocess.CompletedProcess([], 0, "inactive\n", "")
        with patch("gpuq.cli.subprocess.run", return_value=inactive), \
                patch("gpuq.runner.launch") as launch, patch("gpuq.runner.guard_idle", return_value=True):
            self.cli("reconcile", run_id="normal")
        job = self.store.get("normal")
        self.assertEqual((job["state"], job["requeues"]), ("queued", 1))
        self.assertEqual(launch.call_args[0][1]["unit"], "gpuq-normal-r1.service")

    def test_relaunch_restarts_only_queued_runs_whose_worker_is_gone(self):
        self.submit("first", "pass")
        self.store.claim("first", self.user["uid"])
        self.submit("gone", "pass")
        self.submit("alive", "pass")
        states = {"gpuq-gone.service": "inactive\n", "gpuq-alive.service": "active\n"}
        show = lambda command, **kwargs: subprocess.CompletedProcess(command, 0, states[command[3]], "")
        with patch("gpuq.runner.subprocess.run", side_effect=show), patch("gpuq.runner.launch") as launch:
            self.cli("relaunch", run_ids=[])
        self.assertEqual([call[0][1]["run_id"] for call in launch.call_args_list], ["gone"])
        gone = self.store.get("gone")
        self.assertRegex(gone["unit"], r"^gpuq-gone-q[0-9]+\.service$")
        self.assertEqual(self.store.events("gone")[-1]["event"], "relaunched")
        self.assertEqual([job["run_id"] for job in self.store.jobs()], ["first", "gone", "alive"])  # order kept
        with self.assertRaises(ValueError):
            self.cli("relaunch", run_ids=["first"])  # running, not queued


if __name__ == "__main__":
    unittest.main()
