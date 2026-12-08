"""Runs Fabric notebook-content.py files on a local Spark session.

The test suite executes the exact notebook files that Fabric syncs from Git:
cells are split on Fabric's own markers, `%run NB_X` loads that notebook's
cells into the same namespace (as in Fabric), parameters are overridden after
the PARAMETERS cell (as a pipeline Notebook activity does), and
`notebookutils` is replaced by a small local stand-in.
"""
from __future__ import annotations

import os
import re
from pathlib import Path
from types import SimpleNamespace

WORKSPACE = Path(__file__).resolve().parents[1] / "workspace"
MARKER = re.compile(r"^# (CELL|PARAMETERS CELL|MARKDOWN|METADATA) \*+\s*$")


class NotebookExit(Exception):
    def __init__(self, value):
        super().__init__(value)
        self.value = value


class _FS:
    @staticmethod
    def ls(path):
        if not os.path.isdir(path):
            raise FileNotFoundError(f"Path not found: {path}")
        return [SimpleNamespace(name=n, path=os.path.join(path, n), isDir=os.path.isdir(os.path.join(path, n)))
                for n in sorted(os.listdir(path))]


class _Notebook:
    @staticmethod
    def exit(value):
        raise NotebookExit(value)


notebookutils = SimpleNamespace(fs=_FS(), notebook=_Notebook())


def cells(name: str) -> list[tuple[str, str]]:
    """[(kind, source)] for the code cells of a notebook, kind in {'code', 'parameters'}."""
    text = (WORKSPACE / f"{name}.Notebook" / "notebook-content.py").read_text()
    out, kind, buf = [], None, []
    for line in text.splitlines():
        m = MARKER.match(line)
        if m:
            if kind in ("code", "parameters"):
                out.append((kind, "\n".join(buf).strip("\n")))
            kind = {"CELL": "code", "PARAMETERS CELL": "parameters"}.get(m.group(1))
            buf = []
        elif kind:
            buf.append(line)
    if kind in ("code", "parameters"):
        out.append((kind, "\n".join(buf).strip("\n")))
    return out


def _exec(name: str, ns: dict, params: dict) -> None:
    for kind, src in cells(name):
        if src.startswith("%run "):
            _exec(src.split()[1], ns, {})
            continue
        exec(compile(src, f"{name}.Notebook", "exec"), ns)
        if kind == "parameters":
            ns.update(params)


def run_notebook(name: str, spark, **params):
    """Run a notebook; returns its notebookutils.notebook.exit value (or None)."""
    ns = {"spark": spark, "notebookutils": notebookutils, "__name__": "__fabric_notebook__"}
    try:
        _exec(name, ns, params)
    except NotebookExit as e:
        return e.value
    return None


def load_framework(spark) -> dict:
    ns = {"spark": spark, "notebookutils": notebookutils, "__name__": "__fabric_notebook__"}
    _exec("NB_Framework", ns, {})
    return ns
