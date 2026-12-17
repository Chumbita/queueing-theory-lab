"""Command line catalogue of exercises for the universal queue simulator.

Usage: venv/bin/python run.py <example>
Run `venv/bin/python run.py --list` to see the available scenarios.
"""

from __future__ import annotations

import argparse

from queue_model import QueueModel
from simulation import (
    ArrivalStream,
    BreakConfig,
    QueueConfig,
    Scenario,
    ServerConfig,
    StationConfig,
)
from time_distributions import DeterministicDistribution as D
from time_distributions import UniformDistribution as U
from topology import MultiServerDedicated, MultiServerShared, TandemServers


def simple():
    return QueueModel(arrival_dist=D(40), service_dist=D(45)).run(420)


def server_breaks():
    return QueueModel(
        arrival_dist=D(45),
        service_dist=D(40),
        work_dist=D(30),
        rest_dist=D(60),
    ).run(420)


def abandonment():
    return QueueModel(
        arrival_dist=D(20),
        service_dist=D(240),
        abandon_dist=D(120),
    ).run(420)


def priorities():
    return QueueModel(
        service_dist=D(45),
        arrival_dist_a=D(60),
        arrival_dist_b=D(30),
        priority_enabled=True,
    ).run(420)


def security_zone():
    return QueueModel(
        arrival_dist=D(20),
        service_dist=D(10),
        security_dist=D(5),
    ).run(420)


def stages_no_queue():
    return QueueModel(
        arrival_dist=D(30),
        service_dist=D(60),
        stage_dists=[D(20), D(30), D(10)],
    ).run(360)


def independent_subsystems():
    return QueueModel(
        arrival_dist=D(60),
        service_dist=D(60),
        topology=MultiServerDedicated(
            n=2,
            arrival_dists=[D(60), D(90)],
            service_dists=[D(50), D(70)],
        ),
    ).run(600)


def shared_servers():
    return QueueModel(
        arrival_dist=D(20),
        service_dist=D(50),
        topology=MultiServerShared(n=3),
    ).run(600)


def tandem_with_queues():
    return QueueModel(
        arrival_dist=D(25),
        service_dist=D(20),
        topology=TandemServers(
            n=3,
            stage_service_dists=[D(15), D(20), D(10)],
        ),
    ).run(600)


def universal_combination():
    """Two stations, 3 priority levels, breaks, abandonment and random times."""
    scenario = Scenario(
        stations=[
            StationConfig(
                name="S1",
                servers=[
                    ServerConfig(
                        service_dist=U(20, 40),
                        break_policy=BreakConfig(work_dist=D(120), rest_dist=D(30)),
                    ),
                    ServerConfig(service_dist=U(20, 40)),
                ],
                queue=QueueConfig(levels=3, abandon_dist=U(60, 120)),
                next_station=1,
            ),
            StationConfig(
                name="S2",
                servers=[ServerConfig(service_dist=U(15, 30))],
                queue=QueueConfig(levels=3, abandon_dist=U(60, 120)),
            ),
        ],
        streams=[
            ArrivalStream(dist=U(25, 45), station=0, priority=0),
            ArrivalStream(dist=U(40, 70), station=0, priority=1),
            ArrivalStream(dist=U(70, 100), station=0, priority=2),
        ],
        seed=7,
    )
    return QueueModel(scenario=scenario).run(600)

def problem2():
    escenario = Scenario(
        stations=[
            StationConfig(
                name="M2",
                servers=[
                    ServerConfig(
                        service_dist=U(40, 60),
                        break_policy=BreakConfig(work_dist=D(300), rest_dist=D(30)),
                    )
                ],
                queue=QueueConfig(levels=1, abandon_dist=D(180)),
            )
        ],
        streams=[ArrivalStream(dist=D(60), station=0, priority=0)],
        seed=7,
    )
    return QueueModel(scenario=escenario).run(3600)


EXAMPLES = {
    "1-simple": simple,
    "2-breaks": server_breaks,
    "3-abandonment": abandonment,
    "4-priorities": priorities,
    "5-security": security_zone,
    "6-stages": stages_no_queue,
    "7-subsystems": independent_subsystems,
    "8-shared-servers": shared_servers,
    "9-tandem-queues": tandem_with_queues,
    "10-universal": universal_combination,
    "11-problem2": problem2,
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("example", nargs="?", choices=sorted(EXAMPLES), help="scenario to run")
    parser.add_argument("--list", action="store_true", help="list available scenarios")
    args = parser.parse_args()
    if args.list or args.example is None:
        print("Available scenarios:")
        for name in sorted(EXAMPLES):
            print(f"  {name}")
        return
    EXAMPLES[args.example]()


if __name__ == "__main__":
    main()
