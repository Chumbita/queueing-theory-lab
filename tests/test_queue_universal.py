"""Contract tests for the universal discrete-event queue simulator.

Every test states an observable outcome through the public API.  They are
written before the implementation so the first run is RED.
"""

import unittest

from queue_model_enums import ServerState
from simulation import (
    ArrivalStream,
    BreakConfig,
    QueueConfig,
    Scenario,
    ServerConfig,
    Simulation,
    StationConfig,
)
from time_distributions import DeterministicDistribution as D
from time_distributions import UniformDistribution as U


class HorizonTests(unittest.TestCase):
    def test_horizon_is_exact(self):
        scenario = Scenario(
            stations=[
                StationConfig(
                    name="S1",
                    servers=[ServerConfig(service_dist=D(45))],
                )
            ],
            streams=[ArrivalStream(dist=D(40), station=0)],
        )
        sim = Simulation(scenario).run(420)
        self.assertEqual(sim.metrics["simulated_time"], 420)
        self.assertEqual(sim.final_clock, 420)
        self.assertEqual(sim.rows[-1][0], "00:07:00")

    def test_initial_clock_is_relative_start(self):
        scenario = Scenario(
            stations=[StationConfig(name="S1", servers=[ServerConfig(service_dist=D(5))])],
            streams=[ArrivalStream(dist=D(20), station=0)],
            initial_clock=28800,
        )
        sim = Simulation(scenario).run(420)
        self.assertEqual(sim.metrics["simulated_time"], 420)
        self.assertEqual(sim.final_clock, 29220)
        self.assertEqual(sim.metrics["arrivals"], 21)

    def test_zero_intervals_are_rejected(self):
        base_station = [StationConfig(name="S1", servers=[ServerConfig(service_dist=D(10))])]
        with self.assertRaises(ValueError):
            Simulation(Scenario(stations=base_station, streams=[ArrivalStream(dist=D(0))])).run(10)
        with self.assertRaises(ValueError):
            Simulation(
                Scenario(
                    stations=[StationConfig(name="S1", servers=[ServerConfig(service_dist=D(0))])],
                    streams=[ArrivalStream(dist=D(10))],
                )
            ).run(10)
        with self.assertRaises(ValueError):
            Simulation(
                Scenario(
                    stations=[
                        StationConfig(
                            name="S1",
                            servers=[
                                ServerConfig(
                                    service_dist=D(10),
                                    break_policy=BreakConfig(work_dist=D(0), rest_dist=D(5)),
                                )
                            ],
                        )
                    ],
                    streams=[ArrivalStream(dist=D(10))],
                )
            ).run(10)


class TopologyTests(unittest.TestCase):
    def test_dedicated_subsystems_do_not_duplicate_arrivals(self):
        scenario = Scenario(
            stations=[
                StationConfig(name=f"S{i+1}", servers=[ServerConfig(service_dist=D(60))])
                for i in range(2)
            ],
            streams=[
                ArrivalStream(dist=D(60), station=0),
                ArrivalStream(dist=D(60), station=1),
            ],
        )
        sim = Simulation(scenario).run(360)
        self.assertEqual(sim.metrics["arrivals"], 12)
        self.assertGreater(sim.metrics["served"], 0)

    def test_tandem_counts_each_client_once(self):
        scenario = Scenario(
            stations=[
                StationConfig(name="S0", servers=[ServerConfig(service_dist=D(30))], next_station=1),
                StationConfig(name="S1", servers=[ServerConfig(service_dist=D(20))]),
            ],
            streams=[ArrivalStream(dist=D(60), station=0)],
        )
        sim = Simulation(scenario).run(360)
        self.assertEqual(sim.metrics["arrivals"], 6)
        self.assertEqual(sim.metrics["served"], 6)

    def test_tandem_abandon_removes_client_from_buffer(self):
        scenario = Scenario(
            stations=[
                StationConfig(name="S0", servers=[ServerConfig(service_dist=D(10))], next_station=1),
                StationConfig(
                    name="S1",
                    servers=[ServerConfig(service_dist=D(100))],
                    queue=QueueConfig(abandon_dist=D(20)),
                ),
            ],
            streams=[ArrivalStream(dist=D(15), station=0)],
        )
        sim = Simulation(scenario).run(200)
        self.assertGreater(sim.metrics["abandoned"], 0)
        self.assertEqual(
            sim.metrics["arrivals"],
            sim.metrics["served"] + sim.metrics["abandoned"] + sim.in_system,
        )


class PolicyTests(unittest.TestCase):
    def test_break_does_not_count_as_wait_or_reduce_service(self):
        scenario = Scenario(
            stations=[
                StationConfig(
                    name="S1",
                    servers=[
                        ServerConfig(
                            service_dist=D(40),
                            break_policy=BreakConfig(work_dist=D(30), rest_dist=D(60)),
                        )
                    ],
                )
            ],
            streams=[ArrivalStream(dist=D(100), station=0)],
        )
        sim = Simulation(scenario).run(500)
        first = sim.clients[1]
        self.assertEqual(first.wait_total, 0)
        self.assertEqual(first.service_total, 40)
        self.assertEqual(first.sojourn, 100)

    def test_multi_server_utilization_never_exceeds_one(self):
        scenario = Scenario(
            stations=[
                StationConfig(
                    name="S1",
                    servers=[ServerConfig(service_dist=D(60)) for _ in range(2)],
                )
            ],
            streams=[ArrivalStream(dist=D(60), station=0)],
        )
        sim = Simulation(scenario).run(600)
        self.assertLessEqual(sim.metrics["rho"], 1.0)

    def test_three_priority_levels_are_served_in_order(self):
        scenario = Scenario(
            stations=[
                StationConfig(
                    name="S1",
                    servers=[ServerConfig(service_dist=D(10))],
                    queue=QueueConfig(levels=3),
                )
            ],
            initial_clients={0: [1, 1, 1]},
        )
        sim = Simulation(scenario).run(11)
        self.assertEqual(sim.metrics["served"], 1)
        self.assertEqual(sim.completed[0].priority, 0)

    def test_full_combination_conserves_clients(self):
        scenario = Scenario(
            stations=[
                StationConfig(
                    name="S1",
                    servers=[
                        ServerConfig(
                            service_dist=D(20),
                            break_policy=BreakConfig(work_dist=D(100), rest_dist=D(30)),
                        )
                    ],
                    queue=QueueConfig(levels=3, abandon_dist=D(200)),
                )
            ],
            streams=[
                ArrivalStream(dist=D(50), station=0, priority=0),
                ArrivalStream(dist=D(70), station=0, priority=1),
                ArrivalStream(dist=D(90), station=0, priority=2),
            ],
        )
        sim = Simulation(scenario).run(600)
        self.assertGreater(sim.metrics["abandoned"], 0)
        self.assertEqual(
            sim.metrics["arrivals"],
            sim.metrics["served"] + sim.metrics["abandoned"] + sim.in_system,
        )
        for label in ("Descanso", "Abandono", "Llegada"):
            self.assertTrue(any(label in h for h in sim.headers), sim.headers)


class ReportingTests(unittest.TestCase):
    def test_table_shows_only_active_events(self):
        scenario = Scenario(
            stations=[StationConfig(name="S1", servers=[ServerConfig(service_dist=D(5))])],
            streams=[ArrivalStream(dist=D(20), station=0)],
        )
        headers = " | ".join(Simulation(scenario).run(60).headers)
        self.assertNotIn("Abandono", headers)
        self.assertNotIn("Descanso", headers)
        self.assertNotIn("Trabajo", headers)
        self.assertIn("En Cola", headers)

    def test_little_and_rates_are_reported(self):
        scenario = Scenario(
            stations=[StationConfig(name="S1", servers=[ServerConfig(service_dist=D(5))])],
            streams=[ArrivalStream(dist=D(10), station=0)],
        )
        metrics = Simulation(scenario).run(300).metrics
        for key in ("lambda_eff", "mu_eff", "rho", "L", "Lq", "W", "Wq", "little_L"):
            self.assertIn(key, metrics)
        self.assertAlmostEqual(metrics["lambda_eff"], metrics["served"] / 300)

    def test_seed_makes_random_runs_reproducible(self):
        def build():
            return Scenario(
                stations=[
                    StationConfig(name="S1", servers=[ServerConfig(service_dist=U(2, 9))])
                ],
                streams=[ArrivalStream(dist=U(2, 9), station=0)],
                seed=7,
            )

        first = Simulation(build()).run(1000).metrics
        second = Simulation(build()).run(1000).metrics
        self.assertEqual(first["served"], second["served"])
        self.assertEqual(first["sum_service"], second["sum_service"])


class CompatibilityTests(unittest.TestCase):
    def test_security_stage_and_stage_dists_are_supported(self):
        from queue_model import QueueModel

        security = QueueModel(
            arrival_dist=D(20),
            service_dist=D(10),
            security_dist=D(5),
        ).run(60)
        self.assertEqual(security.metrics["arrivals"], 3)

        stages = QueueModel(
            arrival_dist=D(20),
            service_dist=D(10),
            stage_dists=[D(2), D(3)],
        ).run(60)
        self.assertEqual(stages.metrics["arrivals"], 3)

    def test_initial_state_with_busy_server_does_not_hang(self):
        from queue_model import QueueModel

        sim = QueueModel(
            arrival_dist=D(1000),
            service_dist=D(5),
            initial_state={
                "clock": 100,
                "clients_in_queue": 2,
                "server_state": ServerState.BUSY,
            },
        ).run(200)
        self.assertEqual(sim.metrics["simulated_time"], 200)
        # The stream's first arrival happens at t=0 by contract; the two
        # pre-loaded clients and that arrival are all served within 200 s.
        self.assertEqual(sim.metrics["served"], 3)


class EventLogTests(unittest.TestCase):
    def test_stale_abandon_events_are_not_logged(self):
        from queue_model import QueueModel

        sim = QueueModel(
            arrival_dist=D(60),
            service_dist=D(10),
            work_dist=D(300),
            rest_dist=D(30),
            abandon_dist=D(180),
            seed=1,
        ).run(900)
        logged = [row[-1] for row in sim.rows]
        self.assertEqual(logged.count("ABANDON"), 0)
        self.assertEqual(sim.metrics["abandoned"], 0)

    def test_real_abandon_events_are_logged_and_counted(self):
        sim = Scenario(
            stations=[
                StationConfig(
                    name="S1",
                    servers=[ServerConfig(service_dist=D(240))],
                    queue=QueueConfig(abandon_dist=D(60)),
                )
            ],
            streams=[ArrivalStream(dist=D(20), station=0)],
        )
        result = Simulation(sim).run(300)
        logged = [row[-1] for row in result.rows]
        self.assertEqual(logged.count("ABANDON"), result.metrics["abandoned"])
        self.assertGreater(result.metrics["abandoned"], 0)


if __name__ == "__main__":
    unittest.main()
