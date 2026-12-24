"""Exercise public package version reporting in a fresh interpreter."""

import os
import shutil
import subprocess
import sys
from pathlib import Path


SDK_ROOT = Path(__file__).resolve().parents[2]


def reported_version(cwd, *pythonpath):
    env = dict(os.environ, PYTHONPATH=os.pathsep.join(map(str, pythonpath)))
    return subprocess.check_output(
        [sys.executable, "-c", "import matrixone; print(matrixone.__version__)"],
        cwd=cwd, env=env, text=True, timeout=60,
    ).strip()


def dist_info(root):
    info = root / "matrixone_python_sdk-3.2.1.dist-info"
    info.mkdir()
    (info / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: matrixone-python-sdk\nVersion: 3.2.1\n",
        encoding="utf-8",
    )


def test_installed_package_reports_distribution_version(tmp_path):
    installed = tmp_path / "site-packages"
    shutil.copytree(SDK_ROOT / "matrixone", installed / "matrixone")
    dist_info(installed)
    assert reported_version(tmp_path, installed) == "3.2.1"


def test_source_version_after_bump_even_with_other_install(tmp_path):
    checkout = tmp_path / "checkout"
    shutil.copytree(SDK_ROOT / "matrixone", checkout / "matrixone")
    shutil.copyfile(SDK_ROOT / "pyproject.toml", checkout / "pyproject.toml")
    subprocess.run(
        [sys.executable, str(SDK_ROOT / "scripts" / "update_version.py"), "7.8.9"],
        cwd=checkout, check=True, timeout=60,
    )
    installed = tmp_path / "site-packages"
    installed.mkdir()
    dist_info(installed)
    assert reported_version(tmp_path, checkout, installed) == "7.8.9"


def test_ordinary_source_checkout_reports_its_version(tmp_path):
    checkout = tmp_path / "checkout"
    shutil.copytree(SDK_ROOT / "matrixone", checkout / "matrixone")
    shutil.copyfile(SDK_ROOT / "pyproject.toml", checkout / "pyproject.toml")
    expected = subprocess.check_output(
        [sys.executable, "-c",
         "from scripts.update_version import get_current_version; print(get_current_version())"],
        cwd=SDK_ROOT, text=True, timeout=30,
    ).strip()
    assert reported_version(tmp_path, checkout) == expected
