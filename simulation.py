"""Universal discrete-event engine for queueing systems.

The model is expressed as a set of stations connected by a routing chain.
Each station owns one or more servers, a waiting queue with N priority
levels, an optional abandonment policy and a downstream station.  Arrival
streams feed a chosen station with a chosen priority.  Server breaks are a
per-server policy, so they compose with every other feature.
"""

from __future__ import annotations

import heapq
import random
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from time_distributions import TimeDistribution

# Deterministic ordering for simultaneous events: a service that finishes at
# t frees its server before an arrival at t, and an abandonment at t is
# resolved before a new arrival at t.
_KIND_ORDER = {
    "SERVICE_END": 0,
    "ABANDON": 1,
    "REST_END": 2,
    "WORK_END": 3,
    "ARRIVAL": 4,
}


def _positive(value: int, label: str) -> int:
    if value is None or value <= 0:
        raise ValueError(f"{label} debe ser > 0 (recibido: {value!r}).")
    return value


def _nonnegative(value: int, label: str) -> int:
    if value is None or value < 0:
        raise ValueError(f"{label} debe ser >= 0 (recibido: {value!r}).")
    return value


@dataclass
class SimClient:
    """A client and the metrics accumulated over its whole stay."""

    client_id: int
    arrival_time: int
    priority: int = 0
    queue_entry_time: int = 0
    wait_total: int = 0
    service_total: int = 0
    sojourn: int = 0
    abandon_gen: int = 0
    abandon_deadline: Optional[int] = None
    abandoned: bool = False
    station: int = 0


@dataclass
class ArrivalStream:
    """An independent source of clients."""

    dist: TimeDistribution
    station: int = 0
    priority: int = 0
    max_arrivals: Optional[int] = None
    name: Optional[str] = None


@dataclass
class QueueConfig:
    """Waiting-room policy of one station."""

    levels: int = 1
    abandon_dist: Optional[TimeDistribution] = None

    def __post_init__(self) -> None:
        if self.levels < 1:
            raise ValueError("QueueConfig.levels debe ser >= 1.")


@dataclass
class BreakConfig:
    """Work/rest cycle of one server."""

    work_dist: TimeDistribution
    rest_dist: TimeDistribution


@dataclass
class ServerConfig:
    """Service process of one server."""

    service_dist: Optional[TimeDistribution] = None
    service_stages: Optional[List[TimeDistribution]] = None
    break_policy: Optional[BreakConfig] = None


@dataclass
class StationConfig:
    """One service station with its own queue and routing."""

    name: str
    servers: List[ServerConfig]
    queue: QueueConfig = field(default_factory=QueueConfig)
    next_station: Optional[int] = None


@dataclass
class Scenario:
    """Complete declarative description of a simulation run."""

    stations: List[StationConfig]
    streams: List[ArrivalStream] = field(default_factory=list)
    initial_clock: int = 0
    seed: Optional[int] = None
    initial_clients: Dict[int, List[int]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.stations:
            raise ValueError("Scenario requiere al menos una estación.")
        for i, station in enumerate(self.stations):
            if not station.servers:
                raise ValueError(f"La estación {i} no tiene servidores.")
            if station.next_station is not None:
                if not 0 <= station.next_station < len(self.stations):
                    raise ValueError("next_station fuera de rango.")
            max_level = station.queue.levels - 1
            for j, server in enumerate(station.servers):
                if server.service_dist is None and not server.service_stages:
                    raise ValueError(
                        f"El servidor {j} de la estación {i} no tiene distribución de servicio."
                    )
        for stream in self.streams:
            if not 0 <= stream.station < len(self.stations):
                raise ValueError("La estación de un flujo de llegadas no existe.")
            if stream.priority < 0:
                raise ValueError("La prioridad de un flujo debe ser >= 0.")


@dataclass
class _Server:
    index: int
    station: int
    config: ServerConfig
    state: str = "IDLE"
    client: Optional[SimClient] = None
    gen: int = 0
    stage_index: int = 0
    stage_durations: List[int] = field(default_factory=list)
    stage_end_time: Optional[int] = None
    segment_start: int = 0
    interrupted: Optional[SimClient] = None
    interrupted_remaining: Optional[int] = None
    interrupted_stage: int = 0
    interrupted_stage_durations: Optional[List[int]] = None
    break_gen: int = 0
    next_work_end: Optional[int] = None
    next_rest_end: Optional[int] = None


class Simulation:
    """Executes a :class:`Scenario` and exposes rows, metrics and clients."""

    def __init__(self, scenario: Scenario) -> None:
        self.scenario = scenario
        self.clock = scenario.initial_clock
        self.final_clock = scenario.initial_clock
        self._end = scenario.initial_clock
        self._heap: List[tuple] = []
        self._seq = 0
        self._client_counter = 0
        self._stream_arrived = [0 for _ in scenario.streams]
        self._stream_next: List[Optional[int]] = [None for _ in scenario.streams]

        self.servers: List[_Server] = []
        self.servers_by_station: List[List[_Server]] = []
        idx = 0
        for sidx, station in enumerate(scenario.stations):
            group = []
            for config in station.servers:
                group.append(_Server(index=idx, station=sidx, config=config))
                self.servers.append(group[-1])
                idx += 1
            self.servers_by_station.append(group)

        self.queues: List[Dict[int, List[SimClient]]] = [
            {level: [] for level in range(station.queue.levels)}
            for station in scenario.stations
        ]
        self.clients: Dict[int, SimClient] = {}
        self.completed: List[SimClient] = []
        self.abandoned_clients: List[SimClient] = []

        self.n_arrivals = 0
        self.n_served = 0
        self.n_abandoned = 0
        self.sum_wait = 0
        self.sum_sojourn = 0
        self.sum_service = 0

        self._area_lq = 0.0
        self._area_l = 0.0
        self._area_busy = 0.0
        self._metrics_last = scenario.initial_clock

        self.headers: List[str] = self._build_headers()
        self.rows: List[List[Any]] = []
        self.metrics: Dict[str, Any] = {}

    # ------------------------------------------------------------------
    # Event heap
    # ------------------------------------------------------------------
    def _push(self, kind: str, time: int, payload: Optional[Dict[str, Any]] = None) -> None:
        self._seq += 1
        heapq.heappush(
            self._heap,
            (time, _KIND_ORDER[kind], self._seq, kind, payload or {}),
        )

    # ------------------------------------------------------------------
    # Public entry point
    # ------------------------------------------------------------------
    def run(self, duration: int) -> "Simulation":
        if scenario_seed := self.scenario.seed:
            random.seed(scenario_seed)
        self._end = self.clock + duration

        self._schedule_initial_clients()
        for i in range(len(self.scenario.streams)):
            self._schedule_arrival(i, immediate=True)
        for server in self.servers:
            if server.config.break_policy is not None:
                self._schedule_work_end(server)
        for sidx in range(len(self.scenario.stations)):
            self._dispatch(sidx)

        self._log_state("INICIO")
        while self._heap and self._heap[0][0] < self._end:
            time, _, _, kind, payload = heapq.heappop(self._heap)
            self._advance_to(time)
            self.clock = time
            handler = getattr(self, f"_on_{kind.lower()}")
            result = handler(payload)
            if result is not False:
                self._log_state(kind)

        self._advance_to(self._end)
        self.clock = self._end
        self.final_clock = self._end
        self._log_state("FIN")
        self._finish_metrics()
        return self

    # ------------------------------------------------------------------
    # Scheduling helpers
    # ------------------------------------------------------------------
    def _schedule_arrival(self, stream_index: int, immediate: bool = False) -> None:
        stream = self.scenario.streams[stream_index]
        increment = 0 if immediate else _positive(
            stream.dist.next(), "tiempo de llegada"
        )
        t = self.clock + increment
        self._stream_next[stream_index] = t
        self._push("ARRIVAL", t, {"stream": stream_index})

    def _schedule_work_end(self, server: _Server) -> None:
        policy = server.config.break_policy
        assert policy is not None
        t = self.clock + _positive(policy.work_dist.next(), "tiempo de trabajo")
        server.next_work_end = t
        self._push(
            "WORK_END", t, {"server": server.index, "gen": server.break_gen}
        )

    def _schedule_rest_end(self, server: _Server) -> None:
        policy = server.config.break_policy
        assert policy is not None
        t = self.clock + _positive(policy.rest_dist.next(), "tiempo de descanso")
        server.next_rest_end = t
        self._push(
            "REST_END", t, {"server": server.index, "gen": server.break_gen}
        )

    def _schedule_abandon(self, client: SimClient, station: int) -> None:
        policy = self.scenario.stations[station].queue.abandon_dist
        assert policy is not None
        t = self.clock + _nonnegative(policy.next(), "tiempo de abandono")
        client.abandon_gen += 1
        client.abandon_deadline = t
        self._push(
            "ABANDON",
            t,
            {
                "client": client.client_id,
                "station": station,
                "gen": client.abandon_gen,
            },
        )

    def _cancel_abandon(self, client: SimClient) -> None:
        client.abandon_gen += 1
        client.abandon_deadline = None

    def _sample_stages(self, server: _Server) -> List[int]:
        config = server.config
        if config.service_stages:
            return [
                _positive(dist.next(), "tiempo de servicio")
                for dist in config.service_stages
            ]
        assert config.service_dist is not None
        return [_positive(config.service_dist.next(), "tiempo de servicio")]

    def _start_service(
        self,
        server: _Server,
        client: SimClient,
        *,
        remaining: Optional[int] = None,
        stage_index: int = 0,
        durations: Optional[List[int]] = None,
    ) -> None:
        server.client = client
        server.state = "BUSY"
        server.gen += 1
        server.stage_index = stage_index
        server.stage_durations = list(durations) if durations is not None else self._sample_stages(server)
        duration = remaining if remaining is not None else server.stage_durations[stage_index]
        server.stage_end_time = self.clock + duration
        server.segment_start = self.clock
        self._push(
            "SERVICE_END",
            server.stage_end_time,
            {"server": server.index, "gen": server.gen, "stage": stage_index},
        )

    # ------------------------------------------------------------------
    # Queue handling
    # ------------------------------------------------------------------
    def _schedule_initial_clients(self) -> None:
        for sidx, levels in self.scenario.initial_clients.items():
            for level, count in enumerate(levels):
                for _ in range(count):
                    client = self._new_client(self.scenario.streams[0].priority if self.scenario.streams else 0)
                    client.priority = level
                    self._enqueue(client, sidx)

    def _new_client(self, priority: int) -> SimClient:
        self._client_counter += 1
        client = SimClient(
            client_id=self._client_counter,
            arrival_time=self.clock,
            priority=priority,
        )
        self.clients[client.client_id] = client
        self.n_arrivals += 1
        return client

    def _enqueue(self, client: SimClient, station: int) -> None:
        levels = self.scenario.stations[station].queue.levels
        level = min(client.priority, levels - 1)
        client.station = station
        client.queue_entry_time = self.clock
        self.queues[station][level].append(client)
        if self.scenario.stations[station].queue.abandon_dist is not None:
            self._schedule_abandon(client, station)

    def _pop_client(self, station: int) -> Optional[SimClient]:
        for queue in self.queues[station].values():
            if queue:
                return queue.pop(0)
        return None

    def _dispatch(self, station: int) -> None:
        for server in self.servers_by_station[station]:
            if server.state != "IDLE":
                continue
            client = self._pop_client(station)
            if client is None:
                return
            self._cancel_abandon(client)
            client.wait_total += self.clock - client.queue_entry_time
            self._start_service(server, client)

    # ------------------------------------------------------------------
    # Event handlers
    # ------------------------------------------------------------------
    def _on_arrival(self, payload: Dict[str, Any]) -> None:
        index = payload["stream"]
        stream = self.scenario.streams[index]
        self._stream_arrived[index] += 1
        client = self._new_client(stream.priority)
        self._enqueue(client, stream.station)
        self._dispatch(stream.station)
        if stream.max_arrivals is None or self._stream_arrived[index] < stream.max_arrivals:
            self._schedule_arrival(index)
        else:
            self._stream_next[index] = None
        return True

    def _on_service_end(self, payload: Dict[str, Any]) -> None:
        server = self.servers[payload["server"]]
        if (
            payload["gen"] != server.gen
            or payload["stage"] != server.stage_index
            or server.state != "BUSY"
            or server.client is None
        ):
            return False
        client = server.client
        client.service_total += self.clock - server.segment_start
        if server.stage_index + 1 < len(server.stage_durations):
            server.stage_index += 1
            duration = server.stage_durations[server.stage_index]
            server.stage_end_time = self.clock + duration
            server.segment_start = self.clock
            self._push(
                "SERVICE_END",
                server.stage_end_time,
                {
                    "server": server.index,
                    "gen": server.gen,
                    "stage": server.stage_index,
                },
            )
            return True

        server.client = None
        server.stage_end_time = None
        server.state = "IDLE"
        station = server.station
        next_station = self.scenario.stations[station].next_station
        if next_station is None:
            client.sojourn = self.clock - client.arrival_time
            self.sum_wait += client.wait_total
            self.sum_sojourn += client.sojourn
            self.sum_service += client.service_total
            self.completed.append(client)
            self.n_served += 1
        else:
            self._enqueue(client, next_station)
            self._dispatch(next_station)
        self._dispatch(station)
        return True

    def _on_abandon(self, payload: Dict[str, Any]) -> None:
        client = self.clients.get(payload["client"])
        if client is None or payload["gen"] != client.abandon_gen:
            return False
        station = payload["station"]
        levels = self.scenario.stations[station].queue.levels
        level = min(client.priority, levels - 1)
        queue = self.queues[station][level]
        if not any(c.client_id == client.client_id for c in queue):
            return False
        queue[:] = [c for c in queue if c.client_id != client.client_id]
        client.abandoned = True
        client.abandon_deadline = None
        client.sojourn = self.clock - client.arrival_time
        self.n_abandoned += 1
        self.abandoned_clients.append(client)
        self._dispatch(station)
        return True

    def _on_work_end(self, payload: Dict[str, Any]) -> bool:
        server = self.servers[payload["server"]]
        if payload["gen"] != server.break_gen:
            return False
        server.next_work_end = None
        if server.state == "BUSY" and server.client is not None:
            client = server.client
            client.service_total += self.clock - server.segment_start
            server.interrupted = client
            server.interrupted_remaining = server.stage_end_time - self.clock
            server.interrupted_stage = server.stage_index
            server.interrupted_stage_durations = list(server.stage_durations)
            server.client = None
            server.stage_end_time = None
            server.gen += 1
        server.state = "RESTING"
        self._schedule_rest_end(server)
        return True

    def _on_rest_end(self, payload: Dict[str, Any]) -> bool:
        server = self.servers[payload["server"]]
        if payload["gen"] != server.break_gen:
            return False
        server.next_rest_end = None
        self._schedule_work_end(server)
        if server.interrupted is not None:
            client = server.interrupted
            remaining = server.interrupted_remaining
            stage = server.interrupted_stage
            durations = server.interrupted_stage_durations
            server.interrupted = None
            server.interrupted_remaining = None
            server.interrupted_stage = 0
            server.interrupted_stage_durations = None
            self._start_service(
                server, client, remaining=remaining, stage_index=stage, durations=durations
            )
        else:
            server.state = "IDLE"
            self._dispatch(server.station)
        return True

    # ------------------------------------------------------------------
    # Metrics
    # ------------------------------------------------------------------
    @property
    def waiting(self) -> int:
        return sum(len(queue) for station in self.queues for queue in station.values())

    @property
    def in_system(self) -> int:
        busy = sum(
            1
            for server in self.servers
            if server.client is not None or server.interrupted is not None
        )
        return self.waiting + busy

    def _advance_to(self, time: int) -> None:
        elapsed = time - self._metrics_last
        if elapsed > 0:
            self._area_lq += elapsed * self.waiting
            self._area_l += elapsed * self.in_system
            self._area_busy += elapsed * sum(1 for s in self.servers if s.state == "BUSY")
        self._metrics_last = time

    def _finish_metrics(self) -> None:
        total_time = self.final_clock - self.scenario.initial_clock
        n_servers = len(self.servers)
        served = self.n_served
        self.metrics = {
            "simulated_time": total_time,
            "arrivals": self.n_arrivals,
            "served": served,
            "abandoned": self.n_abandoned,
            "in_system": self.in_system,
            "rho": self._area_busy / (n_servers * total_time) if n_servers and total_time else 0.0,
            "L": self._area_l / total_time if total_time else 0.0,
            "Lq": self._area_lq / total_time if total_time else 0.0,
            "W": self.sum_sojourn / served if served else 0.0,
            "Wq": self.sum_wait / served if served else 0.0,
            "sum_service": self.sum_service,
            "sum_wait": self.sum_wait,
            "lambda_eff": served / total_time if total_time else 0.0,
            "mu_eff": served / self.sum_service if self.sum_service else 0.0,
        }
        self.metrics["little_L"] = self.metrics["lambda_eff"] * self.metrics["W"]

    # ------------------------------------------------------------------
    # Console output
    # ------------------------------------------------------------------
    @staticmethod
    def _fmt(value: Optional[int]) -> str:
        if value is None:
            return "—"
        h = value // 3600
        m = (value % 3600) // 60
        s = value % 60
        return f"{h:02d}:{m:02d}:{s:02d}"

    def _build_headers(self) -> List[str]:
        headers = ["Reloj"]
        for i, stream in enumerate(self.scenario.streams):
            if stream.name:
                name = stream.name
            elif len(self.scenario.streams) > 1:
                name = f"Llegada C{stream.station + 1}.{stream.priority + 1}"
            else:
                name = "Próx. Llegada"
            headers.append(name)
        for server in self.servers:
            label = f" S{server.index + 1}"
            headers.append(f"Fin Serv.{label}".strip())
            headers.append(f"Estado{label}".strip())
        for server in self.servers:
            if server.config.break_policy is not None:
                label = f" S{server.index + 1}"
                headers.append(f"Fin Trabajo{label}".strip())
                headers.append(f"Fin Descanso{label}".strip())
        for sidx, station in enumerate(self.scenario.stations):
            if station.queue.abandon_dist is not None:
                headers.append(f"Próx. Abandono S{sidx + 1}")
        if any(len(s.stage_durations) > 1 for s in self.servers):
            headers.append("Próx. Etapa")
        for sidx, station in enumerate(self.scenario.stations):
            if len(self.scenario.stations) == 1:
                headers.append("En Cola")
            elif station.next_station is None:
                headers.append(f"S{sidx + 1} ->")
            else:
                headers.append(f"S{sidx + 1} -> S{station.next_station + 1}")
        headers.append("Evento")
        return headers

    def _log_state(self, event_label: str) -> None:
        row: List[Any] = [self._fmt(self.clock)]
        row.extend(self._fmt(t) for t in self._stream_next)
        for server in self.servers:
            row.append(self._fmt(server.stage_end_time if server.state == "BUSY" else None))
            if server.state == "BUSY" and server.client is not None:
                state = f"1 [C{server.client.client_id}]"
            elif server.state == "RESTING":
                state = "0 [descanso]"
            else:
                state = "0"
            row.append(state)
        for server in self.servers:
            if server.config.break_policy is not None:
                row.append(self._fmt(server.next_work_end))
                row.append(self._fmt(server.next_rest_end))
        for sidx, station in enumerate(self.scenario.stations):
            if station.queue.abandon_dist is None:
                continue
            pending = [
                c.abandon_deadline
                for q in self.queues[sidx].values()
                for c in q
                if c.abandon_deadline is not None
            ]
            row.append(self._fmt(min(pending) if pending else None))
        if any(len(s.stage_durations) > 1 for s in self.servers):
            active = next((s for s in self.servers if s.state == "BUSY" and len(s.stage_durations) > 1), None)
            row.append(self._fmt(active.stage_end_time if active else None))
        for sidx in range(len(self.scenario.stations)):
            row.append(sum(len(q) for q in self.queues[sidx].values()))
        row.append(event_label)
        self.rows.append(row)
