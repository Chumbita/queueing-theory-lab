# ══════════════════════════════════════════════════════════════════════════════
# ESTADOS DEL SERVIDOR
# ══════════════════════════════════════════════════════════════════════════════

from enum import Enum

class ServerState(Enum):
    IDLE    = "Libre"
    BUSY    = "Ocupado"
    RESTING = "Descansando"