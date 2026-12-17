"""Compatibility re-exports for the queue topology definitions.

`topology.py` is the canonical module for topology classes; this module
only re-exports them so existing imports keep working.
"""

from __future__ import annotations

from topology import (
    MultiServerDedicated,
    MultiServerShared,
    SingleServer,
    Stages,
    TandemServers,
    Topology,
)

__all__ = [
    "Topology",
    "SingleServer",
    "MultiServerShared",
    "MultiServerDedicated",
    "TandemServers",
    "Stages",
]
