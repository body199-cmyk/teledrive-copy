"""The notebook cell source compiles without warnings.

F-13: an invalid escape sequence in notebook_cells.py printed a SyntaxWarning
at compile time. The cell text itself must not change.
"""
from __future__ import annotations

import warnings
from pathlib import Path

MODULE = Path(__file__).resolve().parents[1] / "teledrive" / "notebook_cells.py"


def test_notebook_cells_compiles_without_syntax_warnings():
    source = MODULE.read_text(encoding="utf-8")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        compile(source, str(MODULE), "exec")
    syntax = [str(w.message) for w in caught if issubclass(w.category, SyntaxWarning)]
    assert syntax == []
