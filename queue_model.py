"""Backward-compatible facade over :mod:`simulation`.

The old keyword API is kept so the exercises in ``run.py`` keep working, but
every call is translated into a declarative :class:`Scenario`.  New code can
pass ``scenario=`` directly to describe arbitrary combinations.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from tabulate import tabulate

from simulation import (
    ArrivalStream,
    BreakConfig,
    QueueConfig,
    Scenario,
    ServerConfig,
    Simulation,
    StationConfig,
)
from time_distributions import TimeDistribution
from topology import (
    MultiServerDedicated,
    MultiServerShared,
    SingleServer,
    Stages,
    TandemServers,
)


class QueueModel:
    """Build a scenario from the historical exercise-oriented arguments."""

    def __init__(
        self,
        service_dist: Optional[TimeDistribution] = None,
        arrival_dist: Optional[TimeDistribution] = None,
        *,
        topology: Optional[Any] = None,
        arrival_dist_a: Optional[TimeDistribution] = None,
        arrival_dist_b: Optional[TimeDistribution] = None,
        work_dist: Optional[TimeDistribution] = None,
        rest_dist: Optional[TimeDistribution] = None,
        abandon_dist: Optional[TimeDistribution] = None,
        security_dist: Optional[TimeDistribution] = None,
        priority_enabled: bool = False,
        max_arrivals: Optional[int] = None,
        initial_state: Optional[Dict[str, Any]] = None,
        stage_dists: Optional[List[TimeDistribution]] = None,
        seed: Optional[int] = None,
        scenario: Optional[Scenario] = None,
    ) -> None:
        if scenario is not None:
            self.scenario = scenario
        else:
            self.scenario = self._build_scenario(
                service_dist=service_dist,
                arrival_dist=arrival_dist,
                topology=topology or SingleServer(),
                arrival_dist_a=arrival_dist_a,
                arrival_dist_b=arrival_dist_b,
                work_dist=work_dist,
                rest_dist=rest_dist,
                abandon_dist=abandon_dist,
                security_dist=security_dist,
                priority_enabled=priority_enabled,
                max_arrivals=max_arrivals,
                initial_state=initial_state or {},
                stage_dists=stage_dists,
                seed=seed,
            )
        self.sim: Optional[Simulation] = None

    @staticmethod
    def _build_scenario(
        *,
        service_dist,
        arrival_dist,
        topology,
        arrival_dist_a,
        arrival_dist_b,
        work_dist,
        rest_dist,
        abandon_dist,
        security_dist,
        priority_enabled,
        max_arrivals,
        initial_state,
        stage_dists,
        seed,
    ) -> Scenario:
        if (work_dist is None) != (rest_dist is None):
            raise ValueError("work_dist y rest_dist deben proveerse juntos o ninguno.")
        if priority_enabled and (arrival_dist_a is None or arrival_dist_b is None):
            raise ValueError(
                "Con prioridades habilitadas, arrival_dist_a y arrival_dist_b son requeridas."
            )

        stages = stage_dists
        if isinstance(topology, Stages):
            stages = stages or topology.stage_dists
        if stages is None and service_dist is None:
            raise TypeError("service_dist es requerida.")

        break_policy = BreakConfig(work_dist, rest_dist) if work_dist else None
        levels = 2 if priority_enabled else 1

        def server(dist, pipeline=None) -> ServerConfig:
            return ServerConfig(
                service_dist=dist if not pipeline else None,
                service_stages=pipeline,
                break_policy=break_policy,
            )

        stations: List[StationConfig] = []
        streams: List[ArrivalStream] = []

        if stages:
            stations.append(StationConfig("S1", [server(None, stages)], QueueConfig(levels)))
        elif isinstance(topology, MultiServerShared):
            stations.append(
                StationConfig(
                    "S1",
                    [server(service_dist) for _ in range(topology.n)],
                    QueueConfig(levels),
                )
            )
        elif isinstance(topology, MultiServerDedicated):
            for i in range(topology.n):
                dist = (
                    topology.service_dist_for(i, service_dist)
                    if hasattr(topology, "service_dist_for")
                    else service_dist
                )
                stations.append(
                    StationConfig(f"S{i + 1}", [server(dist)], QueueConfig(levels))
                )
        elif isinstance(topology, TandemServers):
            for i in range(topology.n):
                dist = topology.dist_for(i, service_dist)
                stations.append(
                    StationConfig(
                        f"S{i + 1}",
                        [server(dist)],
                        QueueConfig(levels),
                        next_station=i + 1 if i + 1 < topology.n else None,
                    )
                )
        else:
            stations.append(StationConfig("S1", [server(service_dist)], QueueConfig(levels)))

        main_count = len(stations)
        shift = 0
        if security_dist is not None:
            for station in stations:
                if station.next_station is not None:
                    station.next_station += 1
            stations.insert(
                0,
                StationConfig(
                    "Seguridad",
                    [server(security_dist)],
                    QueueConfig(levels),
                    next_station=1,
                ),
            )
            shift = 1

        if abandon_dist is not None:
            for station in stations:
                station.queue.abandon_dist = abandon_dist

        if isinstance(topology, MultiServerDedicated) and not stages:
            for i in range(topology.n):
                target = i + shift
                arrival = (
                    topology.arrival_dist_for(i, arrival_dist)
                    if hasattr(topology, "arrival_dist_for")
                    else arrival_dist
                )
                if priority_enabled:
                    streams.append(ArrivalStream(arrival_dist_a, target, 0, max_arrivals))
                    streams.append(ArrivalStream(arrival_dist_b, target, 1, max_arrivals))
                elif arrival is not None:
                    streams.append(ArrivalStream(arrival, target, 0, max_arrivals))
        elif priority_enabled:
            streams.append(ArrivalStream(arrival_dist_a, shift, 0, max_arrivals))
            streams.append(ArrivalStream(arrival_dist_b, shift, 1, max_arrivals))
        elif arrival_dist is not None:
            streams.append(ArrivalStream(arrival_dist, shift, 0, max_arrivals))

        initial_clients: Dict[int, List[int]] = {}
        generic = int(initial_state.get("clients_in_queue", 0))
        high = int(
            initial_state.get("clients_in_queue_a", initial_state.get("clients_a_in_queue", 0))
        )
        low = int(
            initial_state.get("clients_in_queue_b", initial_state.get("clients_b_in_queue", 0))
        )
        if priority_enabled:
            if high or low:
                initial_clients[shift] = [high, low]
        elif generic:
            initial_clients[shift] = [generic]

        return Scenario(
            stations=stations,
            streams=streams,
            initial_clock=int(initial_state.get("clock", 0)),
            seed=seed,
            initial_clients=initial_clients,
        )

    # ------------------------------------------------------------------
    # Execution and reporting
    # ------------------------------------------------------------------
    def run(self, duration: int) -> "QueueModel":
        self.sim = Simulation(self.scenario).run(duration)
        self._print_table()
        self._print_metrics()
        return self

    def __getattr__(self, name: str) -> Any:
        if name in {"metrics", "rows", "headers", "clients", "completed", "in_system", "final_clock", "waiting"}:
            sim = self.__dict__.get("sim")
            if sim is None:
                raise AttributeError(f"{name} no disponible antes de run()")
            return getattr(sim, name)
        raise AttributeError(name)

    def _print_table(self) -> None:
        assert self.sim is not None
        sep = "═" * 92
        print(f"\n{sep}")
        print("  SIMULACIÓN DE TEORÍA DE COLAS — MODELO UNIVERSAL DE EVENTOS DISCRETOS")
        print(f"  Estaciones: {len(self.scenario.stations)} · Servidores: {len(self.sim.servers)} · Flujos: {len(self.scenario.streams)}")
        print(f"{sep}\n")
        print(
            tabulate(
                self.sim.rows,
                headers=self.sim.headers,
                tablefmt="rounded_outline",
                stralign="center",
                numalign="center",
            )
        )
        print()

    def _print_metrics(self) -> None:
        assert self.sim is not None
        m = self.sim.metrics
        sep = "═" * 52
        print(f"\n{sep}")
        print("  MÉTRICAS DE TEORÍA DE COLAS")
        print(sep)
        print(f"  Tiempo simulado            {Simulation._fmt(int(m['simulated_time']))}")
        print(f"  Clientes llegados          {m['arrivals']}")
        print(f"  Clientes atendidos         {m['served']}")
        print(f"  Clientes abandonaron       {m['abandoned']}")
        print(f"  Clientes en sistema        {m['in_system']}")
        print(f"  λ efectiva (cli/seg)       {m['lambda_eff']:.6f}")
        print(f"  μ efectiva (cli/seg)       {m['mu_eff']:.6f}")
        print(f"  ρ  Utilización servidor    {m['rho']:.2%}")
        print(f"  L  Clientes en sistema     {m['L']:.4f}")
        print(f"  Lq Clientes en cola        {m['Lq']:.4f}")
        print(f"  W  Tiempo en sistema       {Simulation._fmt(int(m['W']))}")
        print(f"  Wq Tiempo en cola          {Simulation._fmt(int(m['Wq']))}")
        print(f"  Little (referencia): λ·W   {m['little_L']:.4f}  (L calculado {m['L']:.4f})")
        print(sep + "\n")
