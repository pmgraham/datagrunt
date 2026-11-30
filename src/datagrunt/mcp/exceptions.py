"""Exceptions for the datagrunt MCP server."""

__all__ = [
    "ConfigurationError",
    "DatagruntMCPError",
    "PathAccessError",
    "UnsafeSQLError",
    "WriteDisabledError",
]


class DatagruntMCPError(Exception):
    """Base exception for deterministic datagrunt MCP server errors."""


class ConfigurationError(DatagruntMCPError):
    """Raised when server or hosting configuration violates a required invariant."""


class PathAccessError(DatagruntMCPError):
    """Raised when a requested path escapes the configured sandbox roots or is invalid."""


class WriteDisabledError(DatagruntMCPError):
    """Raised when a write/export operation is attempted while writes are disabled."""


class UnsafeSQLError(DatagruntMCPError):
    """Raised when a SQL statement fails read-only validation or sandboxed execution guards."""
