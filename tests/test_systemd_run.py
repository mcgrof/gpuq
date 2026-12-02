# SPDX-License-Identifier: MIT
import subprocess
import unittest
from unittest.mock import patch

from gpuq import runner


def version_output(text):
    return subprocess.CompletedProcess(["systemd-run", "--version"], 0, text, "")


class SystemdRunTest(unittest.TestCase):
    def setUp(self):
        runner.systemd_run_version.cache_clear()

    def tearDown(self):
        runner.systemd_run_version.cache_clear()

    def test_new_manager_disables_expansion(self):
        with patch("gpuq.runner.subprocess.run",
                   return_value=version_output("systemd 256 (256.5-1)\n+PAM")):
            options, argv = runner.literal_command(["/opt/a$b/python", "x"])
        self.assertEqual(options, ["--expand-environment=no"])
        self.assertEqual(argv, ["/opt/a$b/python", "x"])

    def test_old_manager_escapes_dollar(self):
        with patch("gpuq.runner.subprocess.run",
                   return_value=version_output("systemd 252 (252.26-1~deb12u2)\n")):
            options, argv = runner.literal_command(["/opt/a$b/python", "$HOME", "x"])
        self.assertEqual(options, [])
        self.assertEqual(argv, ["/opt/a$$b/python", "$$HOME", "x"])

    def test_unknown_version_escapes(self):
        with patch("gpuq.runner.subprocess.run", side_effect=OSError):
            options, argv = runner.literal_command(["$X"])
        self.assertEqual(options, [])
        self.assertEqual(argv, ["$$X"])

    def test_launch_omits_option_on_old_manager(self):
        calls = []

        def fake_run(command, **kwargs):
            if command[:2] == ["systemd-run", "--version"]:
                return version_output("systemd 252 (252.26)\n")
            calls.append(command)
            return subprocess.CompletedProcess(command, 0, "", "")

        job = {"run_id": "run-x", "unit": "gpuq-run-x.service", "description": "d"}
        with patch("gpuq.runner.subprocess.run", side_effect=fake_run):
            runner.launch({"path": "/etc/gpuq/config.json"}, job)
        self.assertEqual(len(calls), 1)
        self.assertNotIn("--expand-environment=no", calls[0])
        self.assertEqual(calls[0][-4:], ["--config", "/etc/gpuq/config.json",
                                         "_worker", "run-x"])


if __name__ == "__main__":
    unittest.main()
