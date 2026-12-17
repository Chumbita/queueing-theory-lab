# ══════════════════════════════════════════════════════════════════════════════
# TIPO DE EVENTOS
# ══════════════════════════════════════════════════════════════════════════════

from enum import Enum, auto


class EventType(Enum):
    """
    Todos los eventos posibles del sistema están enumerados aquí.
    """

    ARRIVAL = auto()
    SERVICE_END = auto()
    SERVER_WORK_END = auto()
    SERVER_REST_END = auto()
    CLIENT_ABANDON = auto()
    STAGE_COMPLETE = auto()
