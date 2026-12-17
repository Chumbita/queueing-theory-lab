# ══════════════════════════════════════════════════════════════════════════════
# CLASE EVENTO
# ══════════════════════════════════════════════════════════════════════════════

from dataclasses import dataclass, field
from typing import Any, Dict, Optional

from .queue_model_enums import EventType


@dataclass
class Event:
    """
    Al ser una Simulación de Eventos Discretos, el motor (clase QueueModel) necesita una estructura
    central que le indique que va a suceder y cuando. Para ello se implementa un heap de eventos.
    Técnicamente: una colección de objetos de tipo Event.
    """

    time: int  # Instante de tiempo en el que el evento ocurrirá
    tiebreak: int = field(
        default=0
    )  # Contador autoincremental que se asigna en el momento de crear cada evento. Garantiza un orden FIFO ante empates.
    event_type: EventType = field(compare=False, default=None)  # Tipo de evento.
    client_id: Optional[int] = field(
        compare=False, default=None
    )  # Identificador del cliente involucrado en el evento. Es "Optional" ya que asigna solo cuando se trata de un evento de tipo cliente.
    service_gen: int = field(
        compare=False, default=0
    )  # Implementación de "lazy_invalidation" ya que al usar heap no es posible eliminar eventos obsoletos. Este atributo nos permite marcar un evento como obsoleto pata que el motor no lo procese.
    payload: Dict[str, Any] = field(
        compare=False, default_factory=dict
    )  # Diccionario de propósito general para adjuntar datos adicionales al evento.

    def __lt__(self, other):
        return (self.time, self.tiebreak) < (other.time, other.tiebreak)
