#!/usr/bin/env python3
"""Every C++ example in the documentation must compile, and every link to a file or heading must lead there.

    STACK=../qbuem-stack CXX=g++-14 tool/check_docs.py [file.md ...]

An example is a ```cpp block. It may be a whole file, declarations, or statements: with one
of these it has to compile, with all of qbuem-db included and `using namespace qbuem`. What a block
needs but does not show stands before it, in a comment that readers do not see:

    <!-- cpp: App app; -->        statements before the block
    <!-- cpp-top: struct X {}; -->  declarations before the block
    <!-- cpp: skip, the reason -->

A comment that begins with `cpp-all:` holds declarations for all blocks of the file.
"""
import argparse
import concurrent.futures as futures
import os
import pathlib
import re
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
BLOCK = re.compile(r"((?:<!-- cpp(?:-top)?:.*?-->\s*)*)^```cpp[^\n]*\n(.*?)^```", re.S | re.M)
NOTE = re.compile(r"<!-- (cpp(?:-top)?):(.*?)-->", re.S)

args = argparse.ArgumentParser()
args.add_argument("--jobs", type=int, default=os.cpu_count())
args.add_argument("files", nargs="*")
opt = args.parse_args()

cxx = os.environ.get("CXX", "c++")
flags = ["-std=c++23", "-fsyntax-only", "-Wall", "-Wno-unused", "-I", str(ROOT / "include"), "-I", str(ROOT / "tls/include"), "-I", os.environ.get("STACK", str(ROOT.parent / "qbuem-stack")) + "/include"]
if "clang" in cxx or sys.platform == "darwin" and cxx == "c++":
    flags += ["-fexperimental-library"]
flags += os.environ.get("CXXFLAGS", "").split()


def compiles(source, directory, name):
    path = pathlib.Path(directory, name + ".cpp")
    path.write_text(source)
    run = subprocess.run([cxx, *flags, *pch, str(path)], capture_output=True, text=True)
    errors = [l for l in run.stderr.splitlines() if " error: " in l or "fatal error" in l]
    return run.returncode == 0, errors


def check(job):
    file, line, top, before, code, directory = job
    name = f"{file.stem}_{line}"
    head = f'#include "all.hpp"\n{top}\n'
    if re.search(r"^\s*int main\(", code, re.M) or "#include" in code and re.search(r"^#include", code, re.M):
        whole, errors = compiles(head + code, directory, name)
        if whole:
            return None
        if "int main(" in code:
            return f"{file}:{line}", errors
        code = re.sub(r"^#include.*$", "", code, flags=re.M)
    declared, first = compiles(head + code, directory, name + "_d")
    if declared and not before.strip():
        return None
    end = "\nco_return;" if re.search(r"\bco_await\b|\bco_return\b", code + before) else ""
    kind = "Task<void>" if end else "void"
    ran, second = compiles(head + f"{kind} example() {{\n{before}\n{{\n{code}\n}}{end}\n}}\n", directory, name + "_s")
    if ran or declared:
        return None
    return f"{file}:{line}", ["as declarations: " + e for e in first[:2]] + ["as statements: " + e for e in second[:2]]


files = [pathlib.Path(f) for f in opt.files] or [
    ROOT / "README.md", ROOT / "CHANGELOG.md", ROOT / "CLAUDE.md", ROOT / "llms.txt"]


def headings(text):
    """What GitHub makes of the headings."""
    for h in re.findall(r"^#+ (.*)$", re.sub(r"^```.*?^```", "", text, flags=re.S | re.M), re.M):
        h = re.sub(r"\[([^]]*)\]\([^)]*\)", r"\1", h).strip().lower()
        yield re.sub(r"[^\w\- ]", "", h).replace(" ", "-")


dead = 0
for file in files:
    text = re.sub(r"^```.*?^```", "", file.read_text(), flags=re.S | re.M)
    for link in re.findall(r"\]\(([^)\s]+)\)", text):
        if re.match(r"\w+:", link):
            continue
        path, _, anchor = link.partition("#")
        target = file.parent / path if path else file
        if not target.exists() or anchor and anchor not in headings(target.read_text()):
            dead += 1
            print(f"✗ {file}: {link} leads nowhere")
failed = skipped = 0
with tempfile.TemporaryDirectory() as directory:
    headers = sorted(p.relative_to(ROOT / "include").as_posix() for p in (ROOT / "include").rglob("*.hpp"))
    pathlib.Path(directory, "all.hpp").write_text(
        "#pragma once\n" + "".join(f"#include <{h}>\n" for h in headers) + "#include <iostream>\nusing namespace qbuem;\nusing namespace std::chrono_literals;\n")
    flags += ["-I", directory]
    pch = []
    gch = pathlib.Path(directory, "all.hpp." + ("gch" if "g++" in cxx and "clang" not in cxx else "pch"))
    made = subprocess.run([cxx, *[f for f in flags if f != "-fsyntax-only"], "-x", "c++-header", f"{directory}/all.hpp", "-o", str(gch)],
                          capture_output=True, text=True)
    if made.returncode != 0:
        sys.exit(made.stderr)
    if gch.suffix == ".pch":
        pch = ["-include-pch", str(gch)]
    jobs = []
    for file in files:
        text = file.read_text()
        everywhere = "\n".join(re.findall(r"<!-- cpp-all:(.*?)-->", text, re.S))
        for m in BLOCK.finditer(text):
            notes = NOTE.findall(m[1])
            if any(body.strip().startswith("skip") for _, body in notes):
                skipped += 1
                continue
            top = everywhere + "\n" + "\n".join(b for k, b in notes if k == "cpp-top")
            before = "\n".join(b for k, b in notes if k == "cpp")
            shown = file.relative_to(ROOT) if file.is_absolute() else file
            jobs.append((shown, text.count("\n", 0, m.start(2)) + 1, top, before, m[2], directory))
    with futures.ThreadPoolExecutor(opt.jobs) as pool:
        for result in pool.map(check, jobs):
            if result:
                failed += 1
                print(f"✗ {result[0]}")
                for e in result[1][:4]:
                    print("    " + re.sub(r"(: )?/\S*?error: |^\S*?error: ", ": ", e))
print(f"{len(jobs)} examples, {failed} do not compile, {skipped} skipped, {dead} dead links")
sys.exit(1 if failed or dead else 0)
