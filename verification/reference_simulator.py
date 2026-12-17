"""Independent, standard-library-only reference simulator for queue systems.

This module is intentionally independent from the production engine: it does
not import ``simulation``, ``queue_model``, ``run`` or ``topology`` and uses
only the Python standard library.  It models the same declarative scenario
surface using integer-second deterministic durations so it can be compared
against the production engine on identical inputs.

Semantics implemented here:

* stations with one or more servers and a FIFO / N-priority queue;
* per-server work/rest cycles that interrupt a service and resume it later;
* per-station abandonment with generation-based lazy invalidation;
* routing between stations (keeping the client's priority) and stage
  sequences served by one server;
* the first arrival of every stream occurs at t=0 and the next arrival is
  scheduled from the current event time;
* horizon is exclusive: events at t == end are never processed;
* simultaneous events are ordered by
  ``SERVICE_END < ABANDON < REST_END < WORK_END < ARRIVAL`` and FIFO within
  the same kind (heap insertion sequence).
"""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# Neutral scenario description (deterministic constant durations)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class QueueSpec:
    levels: int = 1
    abandon: Optional[int] = None


@dataclass(frozen=True)
class ServerSpec:
    service: Optional[int] = None
    stages: Optional[Tuple[int, ...]] = None
    work: Optional[int] = None
    rest: Optional[int] = None


@dataclass(frozen=True)
class StationSpec:
    name: str
    servers: Tuple[ServerSpec, ...]
    queue: QueueSpec = field(default_factory=QueueSpec)
    next_station: Optional[int] = None


@dataclass(frozen=True)
class StreamSpec:
    interval: int
    station: int = 0
    priority: int = 0
    max_arrivals: Optional[int] = None


@dataclass(frozen=True)
class ScenarioSpec:
    stations: Tuple[StationSpec, ...]
    streams: Tuple[StreamSpec, ...] = ()


# ---------------------------------------------------------------------------
# Internal runtime state
# ---------------------------------------------------------------------------


_KIND_RANK = {
    "SERVICE_END": 0,
    "ABANDON": 1,
    "REST_END": 2,
    "WORK_END": 3,
    "ARRIVAL": 4,
}


def _positive(value: Optional[int], label: str) -> int:
    if value is None or value <= 0:
        raise ValueError(f"{label} debe ser > 0 (recibido: {value!r}).")
    return value


def _nonnegative(value: Optional[int], label: str) -> int:
    if value is None or value < 0:
        raise ValueError(f"{label} debe ser >= 0 (recibido: {value!r}).")
    return value


@dataclass
class _Client:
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
class _Server:
    index: int
    station: int
    spec: ServerSpec
    state: str = "IDLE"
    client: Optional[_Client] = None
    gen: int = 0
    stage_index: int = 0
    stage_durations: List[int] = field(default_factory=list)
    stage_end_time: Optional[int] = None
    segment_start: int = 0
    interrupted: Optional[_Client] = None
    interrupted_remaining: Optional[int] = None
    interrupted_stage: int = 0
    interrupted_durations: Optional[List[int]] = None
    break_gen: int = 0
    next_work_end: Optional[int] = None
    next_rest_end: Optional[int] = None


@dataclass
class ReferenceResult:
    metrics: Dict[str, float]
    events: List[Tuple[int, str]]
    final_clock: int
    clients: Dict[int, _Client]
    completed: List[_Client]
    abandoned_clients: List[_Client]


def format_time(value: int) -> str:
    hours = value // 3600
    minutes = (value % 3600) // 60
    seconds = value % 60
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


class ReferenceSimulation:
    """From-scratch discrete-event execution of a :class:`ScenarioSpec`."""

    def __init__(self, scenario: ScenarioSpec) -> None:
        if not scenario.stations:
            raise ValueError("Scenario requiere al menos una estación.")
        self.scenario = scenario
        self.clock = 0
        self.final_clock = 0
        self._end = 0
        self._heap: List[tuple] = []
        self._seq = 0
        self._client_counter = 0

        self._stream_arrived = [0 for _ in scenario.streams]
        self._stream_next: List[Optional[int]] = [None for _ in scenario.streams]

        self.servers: List[_Server] = []
        self.servers_by_station: List[List[_Server]] = []
        server_index = 0
        for station_index, station in enumerate(scenario.stations):
            if not station.servers:
                raise ValueError(f"La estación {station_index} no tiene servidores.")
            if station.queue.levels < 1:
                raise ValueError("QueueConfig.levels debe ser >= 1.")
            if station.next_station is not None and not (
                0 <= station.next_station < len(scenario.stations)
            ):
                raise ValueError("next_station fuera de rango.")
            if station.queue.abandon is not None:
                _nonnegative(station.queue.abandon, "tiempo de abandono")
            group: List[_Server] = []
            for server_spec in station.servers:
                if server_spec.stages:
                    for duration in server_spec.stages:
                        _positive(duration, "tiempo de servicio")
                elif server_spec.service is not None:
                    _positive(server_spec.service, "tiempo de servicio")
                else:
                    raise ValueError(
                        f"El servidor {server_index} no tiene distribución de servicio."
                    )
                if (server_spec.work is None) != (server_spec.rest is None):
                    raise ValueError("work_dist y rest_dist deben proveerse juntos.")
                if server_spec.work is not None:
                    _positive(server_spec.work, "tiempo de trabajo")
                    _positive(server_spec.rest, "tiempo de descanso")
                server = _Server(index=server_index, station=station_index, spec=server_spec)
                group.append(server)
                self.servers.append(server)
                server_index += 1
            self.servers_by_station.append(group)

        for stream_index, stream in enumerate(scenario.streams):
            if not 0 <= stream.station < len(scenario.stations):
                raise ValueError("La estación de un flujo de llegadas no existe.")
            if stream.priority < 0:
                raise ValueError("La prioridad de un flujo debe ser >= 0.")
            _positive(stream.interval, "tiempo de llegada")

        self.queues: List[List[List[_Client]]] = [
            [[] for _ in range(station.queue.levels)]
            for station in scenario.stations
        ]
        self.clients: Dict[int, _Client] = {}
        self.completed: List[_Client] = []
        self.abandoned_clients: List[_Client] = []
        self.events: List[Tuple[int, str]] = []

        self.n_arrivals = 0
        self.n_served = 0
        self.n_abandoned = 0
        self.sum_wait = 0
        self.sum_sojourn = 0
        self.sum_service = 0

        self._area_lq = 0.0
        self._area_l = 0.0
        self._area_busy = 0.0
        self._metrics_last = 0

        self.metrics: Dict[str, float] = {}

    # -- heap helpers -----------------------------------------------------
    def _push(self, kind: str, time: int, payload: Optional[Dict] = None) -> None:
        self._seq += 1
        heapq.heappush(
            self._heap,
            (time, _KIND_RANK[kind], self._seq, kind, payload or {}),
        )

    # -- public entry point ----------------------------------------------
    def run(self, duration: int) -> ReferenceResult:
        if duration < 0:
            raise ValueError("duration debe ser >= 0.")
        self._end = self.clock + duration

        for stream_index in range(len(self.scenario.streams)):
            self._schedule_arrival(stream_index, immediate=True)
        for server in self.servers:
            if server.spec.work is not None:
                self._schedule_work_end(server)
        for station_index in range(len(self.scenario.stations)):
            self._dispatch(station_index)

        self.events.append((self.clock, "INICIO"))

        while self._heap and self._heap[0][0] < self._end:
            time, _, _, kind, payload = heapq.heappop(self._heap)
            self._advance_to(time)
            self.clock = time
            handler = getattr(self, f"_on_{kind.lower()}")
            if handler(payload) is not False:
                self.events.append((time, kind))

        self._advance_to(self._end)
        self.clock = self._end
        self.final_clock = self._end
        self.events.append((self._end, "FIN"))
        self._finish_metrics()
        return ReferenceResult(
            metrics=self.metrics,
            events=self.events,
            final_clock=self.final_clock,
            clients=self.clients,
            completed=self.completed,
            abandoned_clients=self.abandoned_clients,
        )

    # -- scheduling -------------------------------------------------------
    def _schedule_arrival(self, stream_index: int, immediate: bool = False) -> None:
        stream = self.scenario.streams[stream_index]
        increment = 0 if immediate else _positive(
            stream.interval, "tiempo de llegada"
        )
        time = self.clock + increment
        self._stream_next[stream_index] = time
        self._push("ARRIVAL", time, {"stream": stream_index})

    def _schedule_work_end(self, server: _Server) -> None:
        time = self.clock + _positive(server.spec.work, "tiempo de trabajo")
        server.next_work_end = time
        self._push("WORK_END", time, {"server": server.index, "gen": server.break_gen})

    def _schedule_rest_end(self, server: _Server) -> None:
        time = self.clock + _positive(server.spec.rest, "tiempo de descanso")
        server.next_rest_end = time
        self._push("REST_END", time, {"server": server.index, "gen": server.break_gen})

    def _schedule_abandon(self, client: _Client, station_index: int) -> None:
        station = self.scenario.stations[station_index]
        delay = _nonnegative(station.queue.abandon, "tiempo de abandono")
        time = self.clock + delay
        client.abandon_gen += 1
        client.abandon_deadline = time
        self._push(
            "ABANDON",
            time,
            {"client": client.client_id, "station": station_index, "gen": client.abandon_gen},
        )

    def _cancel_abandon(self, client: _Client) -> None:
        client.abandon_gen += 1
        client.abandon_deadline = None

    # -- service helpers --------------------------------------------------
    def _sample_stages(self, server: _Server) -> List[int]:
        if server.spec.stages:
            return list(server.spec.stages)
        assert server.spec.service is not None
        return [server.spec.service]

    def _start_service(
        self,
        server: _Server,
        client: _Client,
        *,
        remaining: Optional[int] = None,
        stage_index: int = 0,
        durations: Optional[List[int]] = None,
    ) -> None:
        server.client = client
        server.state = "BUSY"
        server.gen += 1
        server.stage_index = stage_index
        server.stage_durations = (
            list(durations) if durations is not None else self._sample_stages(server)
        )
        duration = (
            remaining if remaining is not None else server.stage_durations[stage_index]
        )
        server.stage_end_time = self.clock + duration
        server.segment_start = self.clock
        self._push(
            "SERVICE_END",
            server.stage_end_time,
            {
                "server": server.index,
                "gen": server.gen,
                "stage": stage_index,
            },
        )

    # -- queue helpers ----------------------------------------------------
    def _new_client(self, priority: int) -> _Client:
        self._client_counter += 1
        client = _Client(
            client_id=self._client_counter,
            arrival_time=self.clock,
            priority=priority,
        )
        self.clients[client.client_id] = client
        self.n_arrivals += 1
        return client

    def _enqueue(self, client: _Client, station_index: int) -> None:
        station = self.scenario.stations[station_index]
        level = min(client.priority, station.queue.levels - 1)
        client.station = station_index
        client.queue_entry_time = self.clock
        self.queues[station_index][level].append(client)
        if station.queue.abandon is not None:
            self._schedule_abandon(client, station_index)

    def _pop_client(self, station_index: int) -> Optional[_Client]:
        for queue in self.queues[station_index]:
            if queue:
                return queue.pop(0)
        return None

    def _dispatch(self, station_index: int) -> None:
        for server in self.servers_by_station[station_index]:
            if server.state != "IDLE":
                continue
            client = self._pop_client(station_index)
            if client is None:
                return
            self._cancel_abandon(client)
            client.wait_total += self.clock - client.queue_entry_time
            self._start_service(server, client)

    # -- event handlers ---------------------------------------------------
    def _on_arrival(self, payload: Dict) -> bool:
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

    def _on_service_end(self, payload: Dict) -> bool:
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
        station_index = server.station
        next_station = self.scenario.stations[station_index].next_station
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
        self._dispatch(station_index)
        return True

    def _on_abandon(self, payload: Dict) -> bool:
        client = self.clients.get(payload["client"])
        if client is None or payload["gen"] != client.abandon_gen:
            return False
        station_index = payload["station"]
        levels = self.scenario.stations[station_index].queue.levels
        level = min(client.priority, levels - 1)
        queue = self.queues[station_index][level]
        if not any(c.client_id == client.client_id for c in queue):
            return False
        queue[:] = [c for c in queue if c.client_id != client.client_id]
        client.abandoned = True
        client.abandon_deadline = None
        client.sojourn = self.clock - client.arrival_time
        self.n_abandoned += 1
        self.abandoned_clients.append(client)
        self._dispatch(station_index)
        return True

    def _on_work_end(self, payload: Dict) -> bool:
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
            server.interrupted_durations = list(server.stage_durations)
            server.client = None
            server.stage_end_time = None
            server.gen += 1
        server.state = "RESTING"
        self._schedule_rest_end(server)
        return True

    def _on_rest_end(self, payload: Dict) -> bool:
        server = self.servers[payload["server"]]
        if payload["gen"] != server.break_gen:
            return False
        server.next_rest_end = None
        self._schedule_work_end(server)
        if server.interrupted is not None:
            client = server.interrupted
            remaining = server.interrupted_remaining
            stage = server.interrupted_stage
            durations = server.interrupted_durations
            server.interrupted = None
            server.interrupted_remaining = None
            server.interrupted_stage = 0
            server.interrupted_durations = None
            self._start_service(
                server,
                client,
                remaining=remaining,
                stage_index=stage,
                durations=durations,
            )
        else:
            server.state = "IDLE"
            self._dispatch(server.station)
        return True

    # -- metrics ----------------------------------------------------------
    @property
    def waiting(self) -> int:
        return sum(
            len(queue)
            for station_queues in self.queues
            for queue in station_queues
        )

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
            self._area_busy += elapsed * sum(
                1 for server in self.servers if server.state == "BUSY"
            )
        self._metrics_last = time

    def _finish_metrics(self) -> None:
        total_time = self.final_clock - 0
        n_servers = len(self.servers)
        served = self.n_served
        self.metrics = {
            "simulated_time": total_time,
            "arrivals": self.n_arrivals,
            "served": served,
            "abandoned": self.n_abandoned,
            "in_system": self.in_system,
            "rho": (
                self._area_busy / (n_servers * total_time)
                if n_servers and total_time
                else 0.0
            ),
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


def run_reference(scenario: ScenarioSpec, duration: int) -> ReferenceResult:
    """Run a neutral scenario for ``duration`` seconds on the reference engine."""

    return ReferenceSimulation(scenario).run(duration)
