"""Regression tests for issue #224 robustness fixes (item 4).

Items 6 and 7, and the item 3+5 consistency case, covered v4 PDF code that the 5.0 flip (#373) deleted.
"""

import pytest


def test_load_spatial_extension_disabled_never_runs_network_install(tmp_path):
    """Item 4 superseded by IO-M1: load_spatial_extension is deprecated and disabled,
    never issuing INSTALL/LOAD spatial against the connection.
    """
    from datagrunt.core.databases.databases import DuckDBQueries

    csv = tmp_path / "x.csv"
    csv.write_text("a,b\n1,2\n")
    q = DuckDBQueries(str(csv))

    class FakeConn:
        def __init__(self):
            self.calls = []

        def execute(self, sql):
            self.calls.append(sql)

    conn = FakeConn()
    with pytest.warns(DeprecationWarning, match="load_spatial_extension"):
        with pytest.raises(RuntimeError, match="disabled"):
            q.load_spatial_extension(conn)

    assert conn.calls == []
