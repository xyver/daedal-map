"""Which response format a path's published contract uses.

App and API responses are MessagePack. Paths with a published JSON contract
(MCP, agent discovery, the paid /api/v1 endpoints, well-known files, health
checks) stay JSON, including their errors.
"""

from __future__ import annotations


def is_json_contract_path(path: str) -> bool:
    """True for paths whose published contract is JSON, not MessagePack."""
    path = str(path or "").strip()
    if path in {"/apis.json", "/health", "/health/ready"}:
        return True
    return (
        path == "/mcp"
        or path.startswith("/mcp/")
        or path.startswith("/mcp-private/")
        or path.startswith("/api/v1/")
        or path.startswith("/.well-known/")
    )
