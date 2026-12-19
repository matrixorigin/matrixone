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

"""Align MO's small GPU profile with Sirius's `mo` feature, then re-lock MO.

The Sirius lock contains many unrelated environments and is not copied into
MO's standalone profile. Pixi owns the complete transitive resolution here.
"""

import argparse
from pathlib import Path
import re
import subprocess
import sys


MO_MANIFEST = Path(__file__).resolve().with_name("pixi.toml")
# Both profiles cover these platforms; each has its own native compilers.
PLATFORMS = ("linux-64", "linux-aarch64")
SHARED = ("cuda-version", "libcuvs", "librmm", "patchelf")
COMPILERS = ("gcc", "gxx")
ASSIGNMENT = re.compile(r'^([A-Za-z0-9_-]+)\s*=\s*"([^"\n]+)"\s*(?:#.*)?$')
SECTION = re.compile(r"^\[([^]]+)\]$")
CUDA_VIRTUAL = re.compile(r'\bcuda\s*=\s*"([0-9]+(?:\.[0-9]+)?)"')


def read_dependencies(manifest: Path, section: str) -> dict[str, str]:
    """Read the direct string dependencies used by these two Pixi manifests."""
    found = False
    in_section = False
    values = {}
    for number, line in enumerate(manifest.read_text().splitlines(), 1):
        stripped = line.strip()
        header = SECTION.fullmatch(stripped)
        if header:
            in_section = header.group(1) == section
            found = found or in_section
            continue
        if not in_section or not stripped or stripped.startswith("#"):
            continue
        assignment = ASSIGNMENT.fullmatch(stripped)
        if not assignment:
            raise ValueError(f"{manifest}:{number}: unsupported dependency syntax")
        name, constraint = assignment.groups()
        if name in values:
            raise ValueError(f"{manifest}:{number}: duplicate dependency {name}")
        values[name] = constraint
    if not found:
        raise ValueError(f"{manifest}: missing [{section}]")
    return values


def target_section(platform: str) -> str:
    return f"target.{platform}.dependencies"


def desired_constraints(sirius_manifest: Path) -> dict[str, dict[str, str]]:
    """Map each MO manifest section to the constraints it takes from Sirius."""
    sirius = read_dependencies(sirius_manifest, "feature.mo.dependencies")
    missing = [name for name in SHARED if name not in sirius]
    if missing:
        raise ValueError(f"{sirius_manifest}: missing shared MO dependencies: {missing}")
    common = {name: sirius[name] for name in SHARED}
    common["cuda-nvcc"] = sirius["cuda-version"]
    cuvs = re.fullmatch(r"==([0-9]+)\.([0-9]+)\.[0-9]+", sirius["libcuvs"])
    if not cuvs:
        raise ValueError("Sirius's MO libcuvs version must be an exact major.minor.patch")
    common["libraft"] = f"{cuvs.group(1)}.{cuvs.group(2)}.*"
    desired = {"dependencies": common}
    for platform in PLATFORMS:
        native = read_dependencies(sirius_manifest, "feature.mo." + target_section(platform))
        names = [f"{compiler}_{platform}" for compiler in COMPILERS]
        missing = [name for name in names if name not in native]
        if missing:
            raise ValueError(f"{sirius_manifest}: missing {platform} MO compilers: {missing}")
        desired[target_section(platform)] = {name: native[name] for name in names}
    return desired


def declared_cuda(manifest: Path) -> str:
    workspace = manifest.read_text().split("[dependencies]", 1)[0]
    versions = set(CUDA_VIRTUAL.findall(workspace))
    if len(versions) != 1:
        raise ValueError(f"{manifest}: expected one __cuda version for every MO GPU platform")
    return versions.pop()


def set_constraints(manifest: Path, section: str, changes: dict[str, str]) -> None:
    """Rewrite existing `name = "constraint"` lines of one manifest section."""
    lines = manifest.read_text().splitlines(keepends=True)
    in_section = False
    pending = dict(changes)
    for index, line in enumerate(lines):
        stripped = line.strip()
        header = SECTION.fullmatch(stripped)
        if header:
            in_section = header.group(1) == section
            continue
        assignment = ASSIGNMENT.fullmatch(stripped) if in_section else None
        if assignment and assignment.group(1) in pending:
            name = assignment.group(1)
            lines[index] = f'{name} = "{pending.pop(name)}"\n'
    if pending:
        raise ValueError(f"{manifest}: [{section}] lacks {sorted(pending)}")
    manifest.write_text("".join(lines))


def main(argv=None, mo_manifest: Path = MO_MANIFEST) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sirius-manifest", required=True, type=Path)
    parser.add_argument("--check", action="store_true", help="report drift without modifying MO")
    args = parser.parse_args(argv)
    # The manifest is an upgrade source only when Sirius has locked it. Avoid
    # copying an unverified proposal into MO's standalone dependency graph.
    subprocess.run(
        ["pixi", "lock", "--check", "--offline", "--manifest-path",
         str(args.sirius_manifest)],
        check=True,
    )
    desired = desired_constraints(args.sirius_manifest)
    cuda = re.fullmatch(r"([0-9]+\.[0-9]+)\.\*", desired["dependencies"]["cuda-version"])
    if not cuda:
        raise ValueError("Sirius's MO cuda-version must pin a major.minor series")
    desired_cuda = cuda.group(1)
    current_cuda = declared_cuda(mo_manifest)
    changes = {}
    for section, wanted in desired.items():
        current = read_dependencies(mo_manifest, section)
        missing = [name for name in wanted if name not in current]
        if missing:
            raise ValueError(f"{mo_manifest}: [{section}] lacks MO GPU dependencies: {missing}")
        changed = {name: value for name, value in wanted.items() if current[name] != value}
        for name, value in changed.items():
            print(f"[{section}] {name}: {current[name]} -> {value}")
        if changed:
            changes[section] = changed
    if not changes and current_cuda == desired_cuda:
        print("MO GPU constraints already match Sirius's mo profile")
        return 0
    if current_cuda != desired_cuda:
        print(f"MO platform __cuda: {current_cuda} -> {desired_cuda}")
    if args.check:
        return 1
    if current_cuda != desired_cuda:
        edits = " && ".join(
            f"pixi workspace platform edit --no-install --manifest-path {mo_manifest} "
            f"--cuda {desired_cuda} {platform}-cuda13"
            for platform in PLATFORMS
        )
        print(f"Update MO's virtual CUDA version first with: {edits}", file=sys.stderr)
        return 2
    for section, changed in changes.items():
        set_constraints(mo_manifest, section, changed)
    subprocess.run(["pixi", "lock", "--manifest-path", str(mo_manifest)], check=True)
    print("MO pixi.toml and pixi.lock updated; verify the GPU-only and combined builds")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
