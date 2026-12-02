"""Allow ``python -m datagrunt.agent`` to launch the standalone CLI."""

from __future__ import annotations

import sys

from datagrunt.agent.cli import main

if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
