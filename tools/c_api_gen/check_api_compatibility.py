#  Copyright (c) Meta Platforms, Inc. and affiliates.
#  This source code is licensed under both the GPLv2 (found in the COPYING file
#  in the root directory) and Apache 2.0 License (found in the LICENSE.Apache file
#  in the root directory).

#!/usr/bin/env python3
"""Compare public C declarations with a reference header.

Clang parses functions, callback typedefs, struct fields and enum values. New
declarations are allowed. Use --align-with during a fork migration to accept
changed declarations that exactly match the specified upstream header.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
C_HEADER_REL = "include/rocksdb/c.h"
ALLOWLIST_PATH = ROOT / "tools/c_api_gen/api_compatibility_allowlist.json"

PublicApi = dict[str, dict[str, str | int]]


def git_show(ref: str) -> str:
    return subprocess.check_output(
        ["git", "show", f"{ref}:{C_HEADER_REL}"], cwd=ROOT, text=True
    )


def parse_api(header: str, clang: str) -> PublicApi:
    ast = json.loads(
        subprocess.check_output(
            [
                clang,
                "-x", "c",
                "-Wno-pragma-once-outside-header",
                "-fsyntax-only",
                "-Xclang", "-ast-dump=json",
                "-",
            ],
            input=header,
            text=True,
        )
    )
    api: PublicApi = {
        "function": {}, "typedef": {}, "struct": {}, "enum constant": {}
    }
    for decl in ast["inner"]:
        location = decl.get("loc", {})
        if decl.get("isImplicit") or not location or "includedFrom" in location:
            continue
        kind = decl["kind"]
        if kind in ("FunctionDecl", "TypedefDecl"):
            if kind == "FunctionDecl" and not decl["name"].startswith("rocksdb_"):
                continue
            category = "function" if kind == "FunctionDecl" else "typedef"
            types = decl["type"]
            api[category][decl["name"]] = types.get("desugaredQualType", types["qualType"])
        elif kind == "RecordDecl" and decl.get("completeDefinition"):
            name = decl.get("name", "")
            if name.startswith("rocksdb_"):
                fields = (
                    f"{field['name']}: {field['type']['qualType']}"
                    for field in decl.get("inner", [])
                    if field["kind"] == "FieldDecl"
                )
                api["struct"][name] = "; ".join(fields)
        elif kind == "EnumDecl":
            value = -1
            for constant in decl.get("inner", []):
                if constant["kind"] != "EnumConstantDecl":
                    continue
                evaluated = next(
                    (
                        child["value"]
                        for child in constant.get("inner", [])
                        if child["kind"] == "ConstantExpr"
                    ),
                    None,
                )
                value = int(evaluated) if evaluated is not None else value + 1
                api["enum constant"][constant["name"]] = value
    if not api["function"]:
        raise ValueError(f"{C_HEADER_REL} contains no public RocksDB functions")
    return api


def load_allowlist() -> tuple[dict[str, set[str]], set[tuple[str, str | int, str | int]]]:
    allowed = {"removed": set(), "changed": set(), "removed_symbol": set()}
    symbol_changes = set()
    if ALLOWLIST_PATH.exists():
        data = json.loads(ALLOWLIST_PATH.read_text())
        for entry in data.get("allow", []):
            kind = entry.get("kind")
            name = entry.get("function") or entry.get("symbol")
            if kind == "changed_symbol":
                symbol_changes.add((entry["symbol"], entry["from"], entry["to"]))
            elif kind in allowed and name:
                allowed[kind].add(name)
    return allowed, symbol_changes


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ref", default="main", help="Compatibility baseline revision.")
    parser.add_argument(
        "--align-with", metavar="REVISION",
        help="Permit changed declarations that exactly match this upstream header.",
    )
    parser.add_argument("--clang", default="clang", help="Path to the Clang executable.")
    args = parser.parse_args()

    try:
        ref = parse_api(git_show(args.ref), args.clang)
        current = parse_api((ROOT / C_HEADER_REL).read_text(), args.clang)
        upstream = parse_api(git_show(args.align_with), args.clang) if args.align_with else None
        allowed, symbol_changes = load_allowlist()
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.stderr.write(f"error: could not read or parse C API: {error}\n")
        return 2

    failures = []
    aligned = []
    for kind, before in ref.items():
        after = current[kind]
        removal_kind = "removed" if kind == "function" else "removed_symbol"
        for name, old in sorted(before.items()):
            if name not in after:
                if name not in allowed[removal_kind]:
                    failures.append(f"removed {kind} {name} (was {old})")
            elif after[name] != old:
                if upstream is not None and upstream[kind].get(name) == after[name]:
                    aligned.append(f"{kind} {name}")
                    continue
                if kind == "function" and name in allowed["changed"]:
                    continue
                if kind != "function" and (name, old, after[name]) in symbol_changes:
                    continue
                failures.append(f"changed {kind} {name}: {old} -> {after[name]}")

    if failures:
        for failure in failures:
            sys.stderr.write(f"error: {failure}\n")
        return 1

    counts = ", ".join(f"{len(entries)} {kind}s" for kind, entries in ref.items())
    print(f"C API check passed against '{args.ref}' ({counts}).")
    for item in aligned:
        print(f"  aligned with {args.align_with}: {item}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
