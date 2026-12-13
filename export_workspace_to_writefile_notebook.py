#!/usr/bin/env python3
"""Export workspace files into a notebook with Colab-style %%writefile cells.

Usage:
    python export_workspace_to_writefile_notebook.py
    python export_workspace_to_writefile_notebook.py --root . --out data_file.ipynb

By default this script:
1. Recursively scans the workspace folder.
2. Includes hidden folders/files (such as .github and .git when present).
3. Writes one code cell per text file using %%writefile <relative/path>.
4. Skips binary files and reports them in a summary markdown cell.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Iterable


DEFAULT_EXCLUDE_DIRS = {
    "__pycache__",
    ".ipynb_checkpoints",
    ".venv",
    "venv",
    "node_modules",
}

DEFAULT_EXCLUDE_FILES = {
    "Thumbs.db",
    ".DS_Store",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build an .ipynb with %%writefile cells for each text file in a folder."
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path.cwd(),
        help="Workspace root to scan (default: current folder).",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("data_file.ipynb"),
        help="Output notebook path (default: data_file.ipynb).",
    )
    parser.add_argument(
        "--encoding",
        default="utf-8",
        help="Text encoding used to decode files (default: utf-8).",
    )
    parser.add_argument(
        "--max-bytes",
        type=int,
        default=2_000_000,
        help="Skip files larger than this many bytes (default: 2000000).",
    )
    parser.add_argument(
        "--exclude-dir",
        action="append",
        default=[],
        help="Directory name to exclude (can be used multiple times).",
    )
    parser.add_argument(
        "--exclude-file",
        action="append",
        default=[],
        help="File name to exclude (can be used multiple times).",
    )
    return parser.parse_args()


def is_binary_blob(data: bytes) -> bool:
    if not data:
        return False
    if b"\x00" in data:
        return True
    # Heuristic: many control bytes likely indicates binary content.
    control = sum(1 for b in data if b < 9 or (13 < b < 32))
    return (control / len(data)) > 0.30


def gather_files(root: Path, out_file: Path, exclude_dirs: set[str], exclude_files: set[str]) -> Iterable[Path]:
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue

        rel = path.relative_to(root)

        if path.resolve() == out_file.resolve():
            continue

        if any(part in exclude_dirs for part in rel.parts[:-1]):
            continue

        if rel.name in exclude_files:
            continue

        yield path


def make_markdown_cell(lines: list[str]) -> dict:
    return {
        "cell_type": "markdown",
        "metadata": {},
        "source": [line if line.endswith("\n") else f"{line}\n" for line in lines],
    }


def make_code_cell(rel_path: str, content: str) -> dict:
    source = [f"%%writefile {rel_path}\n"]
    if content:
        source.append(content)
        if not content.endswith("\n"):
            source.append("\n")
    return {
        "cell_type": "code",
        "execution_count": None,
        "metadata": {},
        "outputs": [],
        "source": source,
    }


def build_notebook(root: Path, out_path: Path, encoding: str, max_bytes: int, exclude_dirs: set[str], exclude_files: set[str]) -> dict:
    written = 0
    skipped_binary: list[str] = []
    skipped_large: list[str] = []
    skipped_decode: list[str] = []

    cells: list[dict] = []
    cells.append(
        make_markdown_cell(
            [
                "# Workspace Snapshot as `%%writefile` Cells",
                "",
                f"Root: `{root.as_posix()}`",
                "Run each code cell in order to recreate files.",
            ]
        )
    )

    for file_path in gather_files(root, out_path, exclude_dirs, exclude_files):
        rel_path = file_path.relative_to(root).as_posix()
        size = file_path.stat().st_size
        if size > max_bytes:
            skipped_large.append(rel_path)
            continue

        raw = file_path.read_bytes()
        if is_binary_blob(raw):
            skipped_binary.append(rel_path)
            continue

        try:
            text = raw.decode(encoding)
        except UnicodeDecodeError:
            skipped_decode.append(rel_path)
            continue

        text = text.replace("\r\n", "\n")
        cells.append(make_code_cell(rel_path, text))
        written += 1

    summary = [
        "## Export Summary",
        "",
        f"- Text files exported: **{written}**",
        f"- Binary files skipped: **{len(skipped_binary)}**",
        f"- Large files skipped: **{len(skipped_large)}** (>{max_bytes} bytes)",
        f"- Decode-failed files skipped: **{len(skipped_decode)}**",
    ]

    if skipped_binary:
        summary.extend(["", "### Binary Skipped", *[f"- `{p}`" for p in skipped_binary[:200]]])
    if skipped_large:
        summary.extend(["", "### Large Skipped", *[f"- `{p}`" for p in skipped_large[:200]]])
    if skipped_decode:
        summary.extend(["", "### Decode Skipped", *[f"- `{p}`" for p in skipped_decode[:200]]])

    cells.insert(1, make_markdown_cell(summary))

    return {
        "cells": cells,
        "metadata": {
            "kernelspec": {
                "display_name": "Python 3",
                "language": "python",
                "name": "python3",
            },
            "language_info": {
                "name": "python",
            },
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


def main() -> None:
    args = parse_args()
    root = args.root.resolve()

    out_path = args.out
    if not out_path.is_absolute():
        out_path = (root / out_path).resolve()

    exclude_dirs = set(DEFAULT_EXCLUDE_DIRS)
    exclude_dirs.update(args.exclude_dir)

    exclude_files = set(DEFAULT_EXCLUDE_FILES)
    exclude_files.update(args.exclude_file)

    notebook = build_notebook(
        root=root,
        out_path=out_path,
        encoding=args.encoding,
        max_bytes=args.max_bytes,
        exclude_dirs=exclude_dirs,
        exclude_files=exclude_files,
    )

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(notebook, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Notebook generated: {out_path}")
    print("Tip: open the notebook and run cells to recreate files.")


if __name__ == "__main__":
    main()
