"""Exercise the deployment check CLI with isolated cluster status commands."""

from pathlib import Path
import subprocess
import tempfile
import unittest


DEPLOY_SCRIPT = Path(__file__).resolve().parents[1] / "mo-ha-deploy.sh"
HEALTHY_STATUS = """Cluster name: mo
Node List:
  * Online: [ node1 node2 ]
Full List of Resources:
  * Promoted: [ node2 ]
  * p_fs (ocf:heartbeat:Filesystem): Started node2
"""
NO_FAILURES = "[PASS] 无 Failed Actions"
UNKNOWN_STATUS = "[FAIL] 不能确认 Failed Actions"

PCS = """#!/bin/sh
case "$*" in
    'status xml') printf '%s' "$PCS_XML" ;;
    status)
        if [ ! -f pcs-text-queried ]; then
            touch pcs-text-queried
            printf '%s' "$PCS_TEXT"
            printf '%s' "$PCS_STDERR" >&2
            exit "$PCS_EXIT"
        fi
        printf '%s' "$HEALTHY_STATUS"
        ;;
    'stonith status') echo 'fence (stonith:fixture): Started node2' ;;
    'stonith config') echo 'pcmk_host_list=node1;node2' ;;
    *) exit 99 ;;
esac
"""


class DeployCheckTest(unittest.TestCase):
    def run_check(self, status, *, xml="", stderr="", exit_code=0):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stubs = {
                "pcs": PCS,
                "corosync-quorumtool": "#!/bin/sh\necho 'Quorate: Yes'\n",
                "crm_attribute": "#!/bin/sh\nexit 0\n",
                "sleep": "#!/bin/sh\nexit 99\n",
            }
            for name, script in stubs.items():
                path = root / name
                path.write_text(script)
                path.chmod(0o700)
            return subprocess.run(
                ["bash", str(DEPLOY_SCRIPT), "--self", "node2", "--peer", "node1",
                 "--stages", "check", "--no-mo", "--no-open-ports", "--yes"],
                cwd=root,
                env={
                    "PATH": f"{root}:/usr/bin:/bin",
                    "DRBD_VOLUME": str(root / "no-drbd-device"),
                    "PCS_TEXT": status,
                    "PCS_XML": xml,
                    "PCS_STDERR": stderr,
                    "PCS_EXIT": str(exit_code),
                    "HEALTHY_STATUS": HEALTHY_STATUS,
                },
                capture_output=True,
                encoding="utf-8",
                timeout=10,
            )

    def assert_failed(self, result, reason):
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn(reason, result.stdout)
        self.assertNotIn(NO_FAILURES, result.stdout)
        self.assertIn("PASS=8 WARN=0 FAIL=1", result.stdout)

    def test_empty_or_unrecognized_status_fails(self):
        for status in ("", "  \n\t", "fixture unrecognized status", "Cluster name: mo\n"):
            with self.subTest(status=status):
                self.assert_failed(self.run_check(status), UNKNOWN_STATUS)

    def test_status_must_come_from_stdout(self):
        result = self.run_check("", stderr=HEALTHY_STATUS)
        self.assert_failed(result, UNKNOWN_STATUS)

    def test_xml_without_failures_still_needs_recognizable_text(self):
        result = self.run_check("", xml="<crm_mon><failures/></crm_mon>")
        self.assert_failed(result, UNKNOWN_STATUS)

    def test_recognized_status_without_failures_passes(self):
        for status in (
            HEALTHY_STATUS,
            HEALTHY_STATUS.replace("Full List of Resources", "Full list of resources"),
            "Cluster name: mo\nOnline: [ node1 node2 ]\nNo resources\n",
        ):
            with self.subTest(status=status):
                result = self.run_check(status)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn(NO_FAILURES, result.stdout)
                self.assertIn("PASS=9 WARN=0 FAIL=0", result.stdout)

    def test_reported_failures_still_fail(self):
        for heading in ("Failed Actions", "Failed Resource Actions", "Failed Fencing Actions"):
            with self.subTest(heading=heading):
                expected = heading if heading != "Failed Actions" else "Failed Resource Actions"
                result = self.run_check(f"{HEALTHY_STATUS}\n{heading}:\n  * failed operation\n")
                self.assert_failed(result, f"[FAIL] 存在 {expected}")

        result = self.run_check(
            HEALTHY_STATUS, xml='<crm_mon><failures><failure op="monitor"/></failures></crm_mon>'
        )
        self.assert_failed(result, "[FAIL] 存在 1 条 Failed Resource Actions")

    def test_nonzero_status_still_fails(self):
        result = self.run_check(HEALTHY_STATUS, exit_code=2)
        self.assert_failed(result, f"{UNKNOWN_STATUS}：pcs status 退出码 2")


if __name__ == "__main__":
    unittest.main()
