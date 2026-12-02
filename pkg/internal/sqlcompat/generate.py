"""Refresh the standard library code used for MatrixOne 4.2 SQL semantics."""

import os
from pathlib import Path
import re
import shutil
import subprocess

VERSION = "go1.26.4"
TARGET = Path(__file__).resolve().parent
IMPORT_PATH = "github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"

goroot = Path(subprocess.check_output(
    ["go", "env", "GOROOT"], text=True, env={**os.environ, "GOTOOLCHAIN": VERSION}
).strip())
if (goroot / "VERSION").read_text().splitlines()[0] != VERSION:
    raise SystemExit("unexpected Go source version")
source = goroot / "src"
written = []


def write(relative_path, original_path, text):
    path = TARGET / relative_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f"// Code generated from {VERSION} {original_path}. DO NOT EDIT.\n\n" + text
    )
    written.append(path)


def copy_package(original, destination, files, transform=lambda text: text):
    for filename in files.split():
        text = (source / original / filename).read_text()
        text = text.replace('"unicode"', f'"{IMPORT_PATH}/unicode"')
        text = text.replace('"regexp/syntax"', f'"{IMPORT_PATH}/regexp/syntax"')
        text = re.sub(r"^//go:generate .*\n", "", text, flags=re.MULTILINE)
        write(f"{destination}/{filename}", f"src/{original}/{filename}", transform(text))


for name in ("LICENSE", "PATENTS"):
    shutil.copyfile(goroot / name, TARGET / name)

copy_package("unicode", "unicode", "casetables.go digit.go graphic.go letter.go tables.go")
copy_package("regexp", "regexp", "backtrack.go exec.go onepass.go regexp.go")
copy_package("regexp/syntax", "regexp/syntax",
             "compile.go op_string.go parse.go perl_groups.go prog.go regexp.go simplify.go")

copyright_header = (
    "// Copyright 2009 The Go Authors. All rights reserved.\n"
    "// Use of this source code is governed by a BSD-style\n"
    "// license that can be found in the LICENSE file.\n\n"
)

def extract(path, symbol):
    text = (source / path).read_text()
    match = re.search(rf"^func {symbol}\(.*?^\}}", text, re.MULTILINE | re.DOTALL)
    if match is None:
        raise ValueError(f"{symbol} not found in {path}")
    return match.group(0)


methods = []
for name in ("ToUpper", "ToLower"):
    method = extract("bytes/bytes.go", name).replace(f"func {name}(", f"func {name}Bytes(", 1)
    method = method.replace("bytealg.MakeNoZero(len(s))[:len(s):len(s)]", "make([]byte, len(s))")
    method = method.replace("return Map(", "return bytes.Map(")
    methods.append(f"// {name}Bytes returns a mapped copy using Unicode 15.0.\n{method}")

for name, direction in (("ToUpper", "uppercase"), ("ToLower", "lowercase")):
    method = extract("strings/strings.go", name).replace("b   Builder", "b   strings.Builder")
    method = method.replace("return Map(", "return strings.Map(")
    methods.append(f"// {name} maps a string to {direction} using Unicode 15.0.\n{method}")
methods.append("// EqualFold compares strings under Unicode 15.0 simple case folding.\n"
               + extract("strings/strings.go", "EqualFold"))

write("case.go", "src/bytes/bytes.go and src/strings/strings.go",
      copyright_header
      + "// Package sqlcompat implements SQL text behavior from the 4.2 release line.\n"
      + "package sqlcompat\n\n"
      + 'import (\n\t"bytes"\n\t"strings"\n\t"unicode/utf8"\n\n'
      + f'\t"{IMPORT_PATH}/unicode"\n)\n\n'
      + "\n\n".join(methods) + "\n")


def regexp_test(text):
    # The upstream race builders change the iteration count of benchmarks.
    return text.replace('\t"internal/testenv"\n', "").replace(
        'strings.HasSuffix(testenv.Builder(), "-race")', "false")


def unicode_test(text):
    # Exercise the pinned special-case mapping through the same string mapper.
    return text.replace(
        'strings.ToLowerSpecial(SpecialCase([]CaseRange{noChangeForCapitalA}), "ABC")',
        'strings.Map(SpecialCase([]CaseRange{noChangeForCapitalA}).ToLower, "ABC")')


copy_package("unicode", "unicode", "digit_test.go graphic_test.go letter_test.go script_test.go", unicode_test)
copy_package("regexp", "regexp", "all_test.go exec_test.go exec2_test.go find_test.go onepass_test.go", regexp_test)
copy_package("regexp/syntax", "regexp/syntax", "parse_test.go prog_test.go simplify_test.go")
data_directory = TARGET / "regexp" / "testdata"
data_directory.mkdir(exist_ok=True)
for pattern in ("*.dat", "re2-search.txt", "re2-exhaustive.txt.bz2"):
    for entry in (source / "regexp" / "testdata").glob(pattern):
        shutil.copyfile(entry, data_directory / entry.name)

# Use the release formatter even when running this script on a newer Go installation.
subprocess.run([goroot / "bin" / "gofmt", "-w", *written], check=True)
