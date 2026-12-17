from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, List, Optional

if TYPE_CHECKING:
    from .time_distributions import TimeDistribution


class Topology:
    """Clase base para las topologías de servidores."""

    pass


@dataclass
class SingleServer(Topology):
    """Un servidor, una cola."""

    pass


@dataclass
class MultiServerShared(Topology):
    """
    n servidores homogéneos con una única cola compartida.
    """

    n: int

    def __post_init__(self):
        if self.n < 2:
            raise ValueError("MultiServerShared requiere n ≥ 2.")


@dataclass
class MultiServerDedicated(Topology):
    """
    N subsistemas independientes.
    """

    n: int
    arrival_dists: Optional[List["TimeDistribution"]] = None
    service_dists: Optional[List["TimeDistribution"]] = None

    def __post_init__(self):
        if self.n < 2:
            raise ValueError("MultiServerDedicated requiere n ≥ 2.")
        if self.arrival_dists is not None and len(self.arrival_dists) != self.n:
            raise ValueError(f"arrival_dists debe tener {self.n} distribuciones.")
        if self.service_dists is not None and len(self.service_dists) != self.n:
            raise ValueError(f"service_dists debe tener {self.n} distribuciones.")

    def arrival_dist_for(
        self, i: int, default: "TimeDistribution"
    ) -> "TimeDistribution":
        return self.arrival_dists[i] if self.arrival_dists else default

    def service_dist_for(
        self, i: int, default: "TimeDistribution"
    ) -> "TimeDistribution":
        return self.service_dists[i] if self.service_dists else default


@dataclass
class TandemServers(Topology):
    """
    n servidores en serie con paralelismo de pipeline.
    """

    n: int
    stage_service_dists: Optional[List["TimeDistribution"]] = None

    def __post_init__(self):
        if self.n < 2:
            raise ValueError("TandemServers requiere n ≥ 2.")
        if (
            self.stage_service_dists is not None
            and len(self.stage_service_dists) != self.n
        ):
            raise ValueError(
                f"stage_service_dists debe tener exactamente {self.n} distribuciones."
            )

    def dist_for(self, stage: int, default: "TimeDistribution") -> "TimeDistribution":
        """Distribución de servicio para la estación dada."""
        if self.stage_service_dists:
            return self.stage_service_dists[stage]
        return default


@dataclass
class Stages(Topology):
    """
    n etapas en serie SIN paralelismo.
    """

    stage_dists: List["TimeDistribution"]

    def __post_init__(self):
        if not self.stage_dists:
            raise ValueError("Stages requiere al menos una distribución.")
