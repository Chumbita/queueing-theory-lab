# ══════════════════════════════════════════════════════════════════════════════
# CLIENTE
# ══════════════════════════════════════════════════════════════════════════════

from dataclasses import dataclass
from typing import Optional

from .queue_model_enums import ClientPriority


@dataclass
class Client:
    """
    Representa a un cliente en el sistema.
    """

    client_id: int
    arrival_time: int
    priority: ClientPriority = ClientPriority.HIGH

    # Atributos para métricas
    queue_entry_time: int = 0
    service_start_time: Optional[int] = None
    service_end_time: Optional[int] = None
    abandon_event_time: Optional[int] = None  # Cuándo abandonaría si no es atendido
    abandoned: bool = False
    stage_entry_time: Optional[int] = None
    stage_exit_time: Optional[int] = None

    def __lt__(self, other: "Client") -> bool:
        """Orden para la cola de prioridad: HIGH primero, luego FIFO."""
        if self.priority.value != other.priority.value:
            return self.priority.value < other.priority.value
        return self.arrival_time < other.arrival_time
