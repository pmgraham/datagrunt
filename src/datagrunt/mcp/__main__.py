"""Allow running the datagrunt MCP server with ``python -m datagrunt.mcp``."""

from datagrunt.mcp.cli import main

if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
