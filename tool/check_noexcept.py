#!/usr/bin/env python3
"""Finds functions that must not throw, but can when there is no memory: then the program ends.

    STACK=../qbuem-stack [FLAGS=...] tool/check_noexcept.py [--cxx clang++] [FILE...]     without files: src/ and tests/

No warning of a compiler and no rule of clang-tidy tells that `noexcept` and `push_back()` do not go together. But the
compiler knows: where a call within such a function can throw, it adds a way to std::terminate(). This reads the code that
clang makes of each file, before it is optimised, follows the calls down to operator new, and prints the way there. Calls
through a pointer or a virtual function are not seen.
"""
import argparse
import collections
import concurrent.futures as futures
import functools
import os
import pathlib
import re
import subprocess
import sys

# Looked at: why it cannot happen. The beginning of the function's name, without what is in <>.
FINE = {
    "qbuem::db::ConnectionPool::State::give_back": "of qbuem-stack: there is room in idle, and take_old() catches it",
}
ALLOCATE = {"_Znwm", "_Znam", "_ZnwmSt11align_val_t", "_ZnamSt11align_val_t"}


def code_of(cxx, flags, file):
    r = subprocess.run([cxx, *flags, "-O1", "-Xclang", "-disable-llvm-passes", "-S", "-emit-llvm", "-w", "-o", "-", file],
                       capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit(f"{file} does not compile:\n{r.stderr[:2000]}")
    return calls_in(r.stdout)


def calls_in(text):
    """For each function: whom it calls so that an exception gets out, and whom so that it ends the program."""
    out = {}
    for f in re.finditer(r'^define [^@]*@("?[^"(\s]+"?)\(.*?^\}', text, re.S | re.M):
        body = f.group(0)
        ends, catches = set(), set()
        for block in re.split(r"\n(?=[\w.$-]+:)", body):
            label = re.match(r"([\w.$-]+):", block)
            if label and ("__clang_call_terminate" in block or "@_ZSt9terminatev" in block):
                ends.add(label.group(1))
            if label and "landingpad" in block and "catch ptr" in block:
                catches.add(label.group(1))
        free, bound = set(), set()
        for c in re.finditer(r'\b(invoke|call) [^@\n]*@("?[^"(\s]+"?)\(.*', body):
            name = c.group(2).strip('"')
            if c.group(1) == "call":
                free.add(name)
                continue
            pad = re.search(r"unwind label %([\w.$-]+)", body[c.start():c.end() + 200])
            pad = pad.group(1) if pad else ""
            if pad in ends:
                bound.add(name)
            elif pad not in catches:
                free.add(name)
        out[f.group(1).strip('"')] = (free, bound)
    return out


def without_arguments(name):
    name = re.sub(r"std::__(1|cxx11)::", "std::", name)
    name = re.sub(r"\[abi:\w+\]", "", name)
    out, depth = "", 0
    for ch in name:
        depth += (ch == "<") - (ch == ">")
        if depth == 0 and ch != ">":
            out += ch
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--cxx", default=os.environ.get("CLANGXX", "clang++"))
    parser.add_argument("--jobs", type=int, default=os.cpu_count())
    parser.add_argument("files", nargs="*")
    args = parser.parse_args()
    root = pathlib.Path(__file__).resolve().parent.parent
    os.chdir(root)
    mac = sys.platform == "darwin"
    files = args.files or [str(p) for p in sorted([*pathlib.Path(".").glob("src/**/*.cpp"), *pathlib.Path(".").glob("tls/**/*.cpp"), *pathlib.Path("tests").glob("*_test.cpp")])]
    stack = os.environ.get("STACK", "../qbuem-stack")
    flags = ["-std=c++23", "-Iinclude", "-Itls/include", "-Isrc", f"-I{stack}/include", *os.environ.get("FLAGS", "").split()]
    # clang 18 knows less of concepts than the library of GCC wants to hear before it has std::expected
    flags += ["-fexperimental-library"] if mac else ["-Wno-builtin-macro-redefined", "-D__cpp_concepts=202002L"]

    functions = {}
    with futures.ThreadPoolExecutor(args.jobs) as pool:
        for found in pool.map(functools.partial(code_of, args.cxx, flags), files):
            for name, (free, bound) in found.items():
                functions.setdefault(name, (free, bound))

    callers = collections.defaultdict(set)
    for name, (free, _) in functions.items():
        for callee in free:
            callers[callee].add(name)
    way = {a: None for a in ALLOCATE} # to operator new
    todo = list(ALLOCATE)
    while todo:
        callee = todo.pop()
        for name in callers[callee]:
            if name not in way:
                way[name] = callee
                todo.append(name)

    def way_down(name):
        while name is not None:
            yield name
            name = way[name]

    bad = [(name, callee) for name, (_, bound) in functions.items() for callee in bound if callee in way]
    mangled = sorted({n for name, callee in bad for n in (name, *way_down(callee))})
    plain = subprocess.run(["c++filt"], input="\n".join(mangled), capture_output=True, text=True, check=True).stdout.split("\n")
    plain = {m: re.sub(r"^\w+ (?=qbuem::)", "", without_arguments(p)) for m, p in zip(mangled, plain)}
    messages = set()
    for name, callee in bad:
        who = plain[name]
        if who.startswith("qbuem::") and not any(who.startswith(f) for f in FINE):
            messages.add(f"{who}\n" + "".join(f"    calls {plain[n][:140]}\n" for n in list(way_down(callee))[:6]))
    print("\n".join(sorted(messages)))
    print(f"{len(functions)} functions of {len(files)} files, {len(messages)} must not throw and can when there is no memory")
    return 1 if messages else 0


if __name__ == "__main__":
    sys.exit(main())
