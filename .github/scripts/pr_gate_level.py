#!/usr/bin/env python3
"""Prints which gates the change between two commits needs, for pr_gate.sh.

    pr_gate_level.py SKIP_LIST FROM_SHA TO_SHA

Both commits must be in the current git repository (blobs are fetched on demand in a partial
clone). Prints one level, the highest one any changed file needs:

    none     only added/modified files listed in SKIP_LIST (one exact path per line)
    docs     also files under docs/, which only the documentation build reads
    doctest  also Python files under src/ whose code is unchanged apart from docstrings, comments
             and formatting (the code without docstrings has the same AST)
    code     anything else, including deletions and renames outside docs/, files under tests/
             (their docstrings can be test inputs), files that don't parse and an empty diff

Any git or parse error prints "code", so the gates run.
"""
import ast
import subprocess
import sys

LEVELS = ("none", "docs", "doctest", "code")
SKIP_LIST_FILE = ".github/pr_gate_skip_files.txt"


def git(*args: str) -> str:
    return subprocess.run(
        ("git", *args), check=True, capture_output=True, text=True
    ).stdout


def changed_files(from_sha: str, to_sha: str):
    """Yields (status, path) pairs; renames are reported as a delete and an add."""
    out = git("diff", "--no-renames", "--name-status", "-z", from_sha, to_sha)
    fields = out.split("\0")
    yield from zip(fields[0::2], fields[1::2])


def strip_docstrings(tree: ast.AST) -> ast.AST:
    for node in ast.walk(tree):
        if isinstance(
            node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
        ):
            body = node.body
            if (
                body
                and isinstance(body[0], ast.Expr)
                and isinstance(body[0].value, ast.Constant)
                and isinstance(body[0].value.value, str)
            ):
                node.body = body[1:]
    return tree


def code_without_docstrings(sha: str, path: str) -> str:
    source = git("show", f"{sha}:{path}")
    return ast.dump(strip_docstrings(ast.parse(source)))


def file_level(status: str, path: str, from_sha: str, to_sha: str, skip: set) -> str:
    if path == SKIP_LIST_FILE:
        return "code"
    if status in ("A", "M") and path in skip:
        return "none"
    if path.startswith("docs/") and status in ("A", "M", "D"):
        return "docs"
    if status == "M" and path.startswith("src/") and path.endswith(".py"):
        try:
            same = code_without_docstrings(from_sha, path) == code_without_docstrings(
                to_sha, path
            )
        except (SyntaxError, ValueError, subprocess.CalledProcessError):
            return "code"
        return "doctest" if same else "code"
    return "code"


def level(skip_list: str, from_sha: str, to_sha: str) -> str:
    with open(skip_list, encoding="utf-8") as f:
        skip = {line.strip() for line in f if line.strip()}
    result = None
    for status, path in changed_files(from_sha, to_sha):
        file_lvl = file_level(status, path, from_sha, to_sha, skip)
        if result is None or LEVELS.index(file_lvl) > LEVELS.index(result):
            result = file_lvl
        if result == "code":
            break
    return result or "code"


def main() -> None:
    try:
        print(level(*sys.argv[1:4]))  # noqa: T201
    except Exception as e:  # any failure must run the gates
        print(f"pr_gate_level.py: {e}", file=sys.stderr)  # noqa: T201
        print("code")  # noqa: T201


if __name__ == "__main__":
    main()
