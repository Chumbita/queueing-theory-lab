"""Cross-check the production queue engine against an independent simulator.

S14 objective 4: run the 11 simulations (ten ``run.py`` examples plus the
user's machine problem, reduced to 300-900 s) and compare queueing metrics and
event logs against an independent from-scratch reference engine.

Every ``UniformDistribution`` in the examples is replaced by its integer mean
(``(min + max) // 2``) so both engines receive identical deterministic inputs.
The reference engine lives in ``verification/reference_simulator.py`` and
imports only the Python standard library.

This script never modifies production code.  It exits with status 0 when all
11 scenarios pass and status 1 when any scenario has a mismatch.
"""

from __future__ import annotations

import contextlib
import io
import math
import sys
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
for _path in (str(HERE), str(ROOT)):
    if _path not in sys.path:
        sys.path.insert(0, _path)

from reference_simulator import (  # noqa: E402
    QueueSpec,
    ScenarioSpec,
    ServerSpec,
    StationSpec,
    StreamSpec,
    format_time,
    run_reference,
)

from queue_model import QueueModel  # noqa: E402
from simulation import (  # noqa: E402
    ArrivalStream,
    BreakConfig,
    QueueConfig,
    Scenario,
    ServerConfig,
    StationConfig,
)
from time_distributions import DeterministicDistribution as D  # noqa: E402

# Deterministic variants: each tuple is (name, horizon_seconds, ScenarioSpec).
# Horizons are kept in the requested 300-900 s range; the user's machine
# problem uses 900 s (the same reduced horizon used to reproduce S14).
VARIANTS = [
    (
        "1-simple",
        420,
        ScenarioSpec(
            stations=(StationSpec("S1", (ServerSpec(service=45),)),),
            streams=(StreamSpec(40, station=0, priority=0),),
        ),
    ),
    (
        "2-breaks",
        420,
        ScenarioSpec(
            stations=(
                StationSpec(
                    "S1",
                    (ServerSpec(service=40, work=30, rest=60),),
                ),
            ),
            streams=(StreamSpec(45, station=0, priority=0),),
        ),
    ),
    (
        "3-abandonment",
        420,
        ScenarioSpec(
            stations=(
                StationSpec(
                    "S1",
                    (ServerSpec(service=50),),  # U(40,60) -> 50
                    QueueSpec(levels=1, abandon=120),
                ),
            ),
            streams=(StreamSpec(60, station=0, priority=0),),
        ),
    ),
    (
        "4-priorities",
        420,
        ScenarioSpec(
            stations=(
                StationSpec(
                    "S1",
                    (ServerSpec(service=45),),
                    QueueSpec(levels=2),
                ),
            ),
            streams=(
                StreamSpec(60, station=0, priority=0),
                StreamSpec(30, station=0, priority=1),
            ),
        ),
    ),
    (
        "5-security",
        420,
        ScenarioSpec(
            stations=(
                StationSpec(
                    "Seguridad",
                    (ServerSpec(service=5),),
                    next_station=1,
                ),
                StationSpec("S1", (ServerSpec(service=10),)),
            ),
            streams=(StreamSpec(20, station=0, priority=0),),
        ),
    ),
    (
        "6-stages",
        360,
        ScenarioSpec(
            stations=(
                StationSpec(
                    "S1",
                    (ServerSpec(stages=(20, 30, 10)),),
                ),
            ),
            streams=(StreamSpec(30, station=0, priority=0),),
        ),
    ),
    (
        "7-subsystems",
        600,
        ScenarioSpec(
            stations=(
                StationSpec("S1", (ServerSpec(service=50),)),
                StationSpec("S2", (ServerSpec(service=70),)),
            ),
            streams=(
                StreamSpec(60, station=0, priority=0),
                StreamSpec(90, station=1, priority=0),
            ),
        ),
    ),
    (
        "8-shared-servers",
        600,
        ScenarioSpec(
            stations=(
                StationSpec(
                    "S1",
                    (ServerSpec(service=50), ServerSpec(service=50), ServerSpec(service=50)),
                ),
            ),
            streams=(StreamSpec(20, station=0, priority=0),),
        ),
    ),
    (
        "9-tandem-queues",
        600,
        ScenarioSpec(
            stations=(
                StationSpec("S1", (ServerSpec(service=15),), next_station=1),
                StationSpec("S2", (ServerSpec(service=20),), next_station=2),
                StationSpec("S3", (ServerSpec(service=10),)),
            ),
            streams=(StreamSpec(25, station=0, priority=0),),
        ),
    ),
    (
        "10-universal",
        600,
        ScenarioSpec(
            stations=(
                StationSpec(
                    "S1",
                    (
                        # U(20,40) -> 30, work D(120), rest D(30)
                        ServerSpec(service=30, work=120, rest=30),
                        ServerSpec(service=30),
                    ),
                    QueueSpec(levels=3, abandon=90),  # U(60,120) -> 90
                    next_station=1,
                ),
                StationSpec(
                    "S2",
                    (
                        # U(15,30) -> 22 (floor integer mean)
                        ServerSpec(service=22),
                    ),
                    QueueSpec(levels=3, abandon=90),  # U(60,120) -> 90
                ),
            ),
            streams=(
                # U(25,45) -> 35, U(40,70) -> 55, U(70,100) -> 85
                StreamSpec(35, station=0, priority=0),
                StreamSpec(55, station=0, priority=1),
                StreamSpec(85, station=0, priority=2),
            ),
        ),
    ),
    (
        "11-problem2",
        900,
        ScenarioSpec(
            stations=(
                StationSpec(
                    "M2",
                    (
                        # service U(40,60) -> 50, work D(300), rest D(30)
                        ServerSpec(service=50, work=300, rest=30),
                    ),
                    QueueSpec(levels=1, abandon=180),
                ),
            ),
            streams=(StreamSpec(60, station=0, priority=0),),
        ),
    ),
]

METRIC_KEYS = (
    "arrivals",
    "served",
    "abandoned",
    "in_system",
    "L",
    "Lq",
    "W",
    "Wq",
    "rho",
)


def to_production_scenario(spec: ScenarioSpec) -> Scenario:
    """Translate a neutral deterministic spec into production dataclasses."""

    stations = []
    for station_spec in spec.stations:
        servers = []
        for server_spec in station_spec.servers:
            stages = (
                [D(duration) for duration in server_spec.stages]
                if server_spec.stages
                else None
            )
            service = D(server_spec.service) if server_spec.service is not None else None
            break_policy = None
            if server_spec.work is not None:
                break_policy = BreakConfig(
                    work_dist=D(server_spec.work),
                    rest_dist=D(server_spec.rest),
                )
            servers.append(
                ServerConfig(
                    service_dist=service,
                    service_stages=stages,
                    break_policy=break_policy,
                )
            )
        station_queue = QueueConfig(
            levels=station_spec.queue.levels,
            abandon_dist=(
                D(station_spec.queue.abandon)
                if station_spec.queue.abandon is not None
                else None
            ),
        )
        stations.append(
            StationConfig(
                name=station_spec.name,
                servers=servers,
                queue=station_queue,
                next_station=station_spec.next_station,
            )
        )
    streams = [
        ArrivalStream(
            dist=D(stream.interval),
            station=stream.station,
            priority=stream.priority,
            max_arrivals=stream.max_arrivals,
        )
        for stream in spec.streams
    ]
    return Scenario(stations=stations, streams=streams)


def _metrics_match(reference_value, production_value) -> bool:
    if isinstance(reference_value, float) or isinstance(production_value, float):
        return math.isclose(
            float(reference_value),
            float(production_value),
            rel_tol=1e-9,
            abs_tol=1e-9,
        )
    return reference_value == production_value


def _format_counter(counter: Counter) -> str:
    return str(sorted(counter.items(), key=lambda item: (item[0][0], item[0][1])))


def compare_variant(name: str, horizon: int, spec: ScenarioSpec) -> bool:
    reference = run_reference(spec, horizon)

    production_scenario = to_production_scenario(spec)
    captured = io.StringIO()
    with contextlib.redirect_stdout(captured):
        production = QueueModel(scenario=production_scenario).run(horizon)

    production_metrics = production.metrics
    reference_metrics = reference.metrics

    metric_mismatches = []
    for key in METRIC_KEYS:
        reference_value = reference_metrics[key]
        production_value = production_metrics[key]
        if not _metrics_match(reference_value, production_value):
            metric_mismatches.append((key, reference_value, production_value))

    reference_events = Counter(
        (format_time(time), label) for time, label in reference.events
    )
    production_events = Counter(
        (str(row[0]), str(row[-1])) for row in production.rows
    )
    events_match = reference_events == production_events

    passed = not metric_mismatches and events_match
    status = "PASS" if passed else "FAIL"

    print(
        f"{status:4} | {name:16} | horizon={horizon:4d} | "
        f"arr={production_metrics['arrivals']:3} "
        f"served={production_metrics['served']:3} "
        f"aband={production_metrics['abandoned']:3} "
        f"in_sys={production_metrics['in_system']:3} | "
        f"L={production_metrics['L']:.6f} "
        f"Lq={production_metrics['Lq']:.6f} "
        f"W={production_metrics['W']:.6f} "
        f"Wq={production_metrics['Wq']:.6f} "
        f"rho={production_metrics['rho']:.6f} | "
        f"events={sum(production_events.values())}"
    )

    if not passed:
        if metric_mismatches:
            print("    metric mismatches (reference vs production):")
            for key, reference_value, production_value in metric_mismatches:
                print(
                    f"      {key}: reference={reference_value!r} "
                    f"production={production_value!r}"
                )
        if not events_match:
            missing = reference_events - production_events
            extra = production_events - reference_events
            print("    event multiset mismatch (time, label):")
            if missing:
                print(
                    f"      only in reference "
                    f"({sum(missing.values())}): {_format_counter(missing)}"
                )
            if extra:
                print(
                    f"      only in production "
                    f"({sum(extra.values())}): {_format_counter(extra)}"
                )
            reference_labels = Counter(label for _, label in reference_events.elements())
            production_labels = Counter(
                label for _, label in production_events.elements()
            )
            print(f"      reference label totals:  {dict(sorted(reference_labels.items()))}")
            print(f"      production label totals: {dict(sorted(production_labels.items()))}")
    return passed


def main() -> int:
    print(
        "Cross-check: production QueueModel vs independent reference simulator "
        "(deterministic variants)"
    )
    results = [
        compare_variant(name, horizon, spec)
        for name, horizon, spec in VARIANTS
    ]
    passed = sum(1 for result in results if result)
    total = len(results)
    print(f"Summary: {passed}/{total} scenarios PASS")
    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
