#!/usr/bin/env python3
# Copyright 2026 Matrix Origin
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Focused tests for the opt-in Sirius-to-MO Pixi upgrade helper."""

import contextlib
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import sync_sirius_mo


SIRIUS = """[feature.mo.dependencies]
cuda-version = "13.3.*"
libcuvs = "==26.08.01"
librmm = "26.08.*"
patchelf = "*"

[feature.mo.target.linux-64.dependencies]
gcc_linux-64 = "14.*"
gxx_linux-64 = "14.*"

[feature.mo.target.linux-aarch64.dependencies]
gcc_linux-aarch64 = "14.*"
gxx_linux-aarch64 = "14.*"
"""

MO = """[workspace]
platforms = [
  { name = "linux-64-cuda13", platform = "linux-64", cuda = "13.3" },
  { name = "linux-aarch64-cuda13", platform = "linux-aarch64", cuda = "13.3" },
]

[dependencies]
cuda-version = "13.3.*"
libcuvs = "==26.08.01"
librmm = "26.08.*"
patchelf = "*"
cuda-nvcc = "13.3.*"
libraft = "26.08.*"

[target.linux-64.dependencies]
gcc_linux-64 = "14.*"
gxx_linux-64 = "14.*"
sysroot_linux-64 = "2.28.*"

[target.linux-aarch64.dependencies]
gcc_linux-aarch64 = "14.*"
gxx_linux-aarch64 = "14.*"
sysroot_linux-aarch64 = "2.28.*"
"""


class SiriusToolchainSyncTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="mo-sirius-sync-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.sirius = self.root / "sirius.toml"
        self.mo = self.root / "mo.toml"
        self.sirius.write_text(SIRIUS)
        self.mo.write_text(MO)

    def test_matching_profiles_only_check_sirius_lock(self):
        with patch.object(sync_sirius_mo.subprocess, "run") as run:
            status = sync_sirius_mo.main(
                ["--sirius-manifest", str(self.sirius), "--check"], self.mo
            )
        self.assertEqual(status, 0)
        run.assert_called_once_with(
            ["pixi", "lock", "--check", "--offline", "--manifest-path",
             str(self.sirius)],
            check=True,
        )

    def test_compilers_stay_with_their_platform(self):
        desired = sync_sirius_mo.desired_constraints(self.sirius)
        self.assertEqual(
            desired["target.linux-aarch64.dependencies"],
            {"gcc_linux-aarch64": "14.*", "gxx_linux-aarch64": "14.*"},
        )
        self.assertNotIn("gcc_linux-64", desired["dependencies"])

    def test_compiler_upgrade_rewrites_only_that_platform(self):
        self.sirius.write_text(SIRIUS.replace('gcc_linux-aarch64 = "14.*"', 'gcc_linux-aarch64 = "15.*"'))
        with patch.object(sync_sirius_mo.subprocess, "run") as run:
            status = sync_sirius_mo.main(["--sirius-manifest", str(self.sirius)], self.mo)
        self.assertEqual(status, 0)
        self.assertEqual(
            self.mo.read_text(),
            MO.replace('gcc_linux-aarch64 = "14.*"', 'gcc_linux-aarch64 = "15.*"'),
        )
        run.assert_called_with(["pixi", "lock", "--manifest-path", str(self.mo)], check=True)

    def test_missing_platform_compiler_fails_closed(self):
        self.sirius.write_text(SIRIUS.replace('gxx_linux-aarch64 = "14.*"\n', ""))
        with self.assertRaisesRegex(ValueError, "missing linux-aarch64 MO compilers"):
            sync_sirius_mo.desired_constraints(self.sirius)

    def test_platforms_must_share_one_cuda_version(self):
        self.mo.write_text(MO.replace('platform = "linux-aarch64", cuda = "13.3"',
                                      'platform = "linux-aarch64", cuda = "13.4"'))
        with self.assertRaisesRegex(ValueError, "one __cuda version"):
            sync_sirius_mo.declared_cuda(self.mo)

    def test_check_reports_cuda_and_cuvs_upgrade_without_writes(self):
        self.sirius.write_text(
            SIRIUS.replace("13.3.*", "13.4.*").replace("26.08.01", "26.10.02")
        )
        with patch.object(sync_sirius_mo.subprocess, "run") as run:
            status = sync_sirius_mo.main(
                ["--sirius-manifest", str(self.sirius), "--check"], self.mo
            )
        self.assertEqual(status, 1)
        run.assert_called_once_with(
            ["pixi", "lock", "--check", "--offline", "--manifest-path",
             str(self.sirius)],
            check=True,
        )
        self.assertEqual(self.mo.read_text(), MO)

    def test_update_rewrites_constraints_and_relocks_once(self):
        self.sirius.write_text(SIRIUS.replace("26.08.01", "26.10.02"))
        with patch.object(sync_sirius_mo.subprocess, "run") as run:
            status = sync_sirius_mo.main(
                ["--sirius-manifest", str(self.sirius)], self.mo
            )
        self.assertEqual(status, 0)
        self.assertEqual(run.call_count, 2)
        run.assert_any_call(
            ["pixi", "lock", "--check", "--offline", "--manifest-path",
             str(self.sirius)],
            check=True,
        )
        run.assert_any_call(["pixi", "lock", "--manifest-path", str(self.mo)], check=True)
        self.assertEqual(
            self.mo.read_text(),
            MO.replace("==26.08.01", "==26.10.02").replace('libraft = "26.08.*"', 'libraft = "26.10.*"'),
        )

    def test_cuda_upgrade_requires_explicit_virtual_platform_edit(self):
        self.sirius.write_text(SIRIUS.replace("13.3.*", "13.4.*"))
        stderr = io.StringIO()
        with patch.object(sync_sirius_mo.subprocess, "run") as run, \
                contextlib.redirect_stderr(stderr):
            status = sync_sirius_mo.main(
                ["--sirius-manifest", str(self.sirius)], self.mo
            )
        self.assertEqual(status, 2)
        self.assertEqual(run.call_count, 1)
        self.assertIn("linux-aarch64-cuda13", stderr.getvalue())
        self.assertEqual(self.mo.read_text(), MO)

    def test_missing_shared_dependency_fails_closed(self):
        self.sirius.write_text(SIRIUS.replace('libcuvs = "==26.08.01"\n', ""))
        with self.assertRaisesRegex(ValueError, "missing shared MO dependencies"):
            sync_sirius_mo.desired_constraints(self.sirius)


if __name__ == "__main__":
    unittest.main()
