from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from .client import Client
    from .queue_model_enums import ServerState


@dataclass
class ServerSlot:
    """
    Entidad puesto de servicio. Encapsulta todo lo relacionado
    al estado de un servidor.
    """

    index: int
    state: "ServerState" = field(default=None)
    current_client: Optional["Client"] = field(default=None)
    service_gen: int = field(default=0)
    interrupted_client: Optional["Client"] = field(default=None)
    interrupted_remaining: Optional[int] = field(default=None)

    def __post_init__(self):
        from .queue_model_enums import ServerState

        if self.state is None:
            self.state = ServerState.IDLE

    @property
    def is_idle(self) -> bool:
        return self.state.value == "Libre"

    @property
    def is_busy(self) -> bool:
        return self.state.value == "Ocupado"
