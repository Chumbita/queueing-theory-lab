# ══════════════════════════════════════════════════════════════════════════════
#  DISTRIBUCIONES DE TIEMPO
# ══════════════════════════════════════════════════════════════════════════════
"""
Cada distribución encapsula UNA única responsabilidad: generar el próximo
valor de tiempo mediante su método `next()`. El modelo no necesita saber
si el tiempo es constante, exponencial o triangular; sólo llama a `next()`.
"""

import random
from abc import ABC, abstractmethod


class TimeDistribution(ABC):
    """
    Clase abstracta para todas las distribuciones de tiempo
    """

    @abstractmethod
    def next(self) -> int:
        """
        Retorna el valor muestreado siempre >= 0.
        """
        ...

    @property
    @abstractmethod
    def label(self) -> str:
        """Descripción legible de los parámetros de la distribución."""
        ...


# --- DISTRIBUCIÓN DE TIEMPO DETERMINISTA ----------------------------------------


class DeterministicDistribution(TimeDistribution):
    """
    Tiempo constante -> Determinista.
    """

    def __init__(self, value: int) -> None:
        if value < 0:
            raise ValueError("El tiempo debe ser positivo.")
        self._value = value

    def next(self) -> int:
        return self._value

    @property
    def label(self) -> str:
        return f"Determinista(c={self._value})"


# --- DISTRIBUCIÓN DE TIEMPO ALEATORIA -------------------------------------------


class UniformDistribution(TimeDistribution):
    """
    Distribución uniforme de tiempo en un rango [min, max]
    """

    def __init__(self, min_value: int, max_value: int) -> None:
        if min_value < 0 or max_value <= min_value:
            raise ValueError("El rango debe ser válido y positivo.")
        self._min = min_value
        self._max = max_value

    def next(self) -> int:
        return random.randint(self._min, self._max)

    @property
    def label(self) -> str:
        return f"Uniforme(min={self._min}, max={self._max})"
