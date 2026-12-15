import io
import os
import shlex
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from pg_support import Cluster, I64, PGError
from run import (
    Owner, UPDATE_OIDS, collect_write_evidence, execute_update, mixed_cell, plan_updates, qplan,
    verify_write_evidence,
)


class ReplayTests(unittest.TestCase):
    def test_owner_connection_limit_is_forwarded_and_bounded(self):
        with tempfile.TemporaryDirectory() as temp, patch("run.subprocess.Popen") as popen, \
                patch("run.select.select", return_value=([1], [], [])):
            popen.return_value.stdout.readline.return_value = b"127.0.0.1:12345\n"
            for options, want in (({}, "32"), ({"max_connections": 140}, "140")):
                with self.subTest(options=options), patch.dict(os.environ):
                    owner = Owner(temp, "tcp", temp, "owner", **options)
                    with owner.logs:
                        owner.start()
                    argv = popen.call_args.args[0]
                    self.assertEqual(argv[argv.index("-max-connections") + 1], want)

        for invalid in (True, 0, 257, "140"):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "max_connections"):
                Owner(None, "tcp", None, "owner", max_connections=invalid)

    def test_mixed_cell_reports_custom_client_and_operation_counts(self):
        lanes = [(0, 1, [1000, 4000], 0, 0)] + [(0, 1, [2000] * 4, 0, 0)] * 7
        with patch("run.run_lanes", return_value=lanes) as run_lanes, \
                patch("run.verify_updates"), redirect_stdout(io.StringIO()):
            cell = mixed_cell(None, "heap_t", 301, 4, 0, write_state={}, clients=8)
        self.assertEqual(run_lanes.call_args.args[1], 8)
        self.assertEqual((cell["clients"], cell["n"]), (8, 30))
        self.assertEqual((cell["read_p95_us"], cell["write_p99_us"]), (2.0, 4.0))
        with self.assertRaisesRegex(ValueError, "at least two clients"):
            mixed_cell(None, "heap_t", 301, 4, 0, write_state={}, clients=1)

    def test_private_cluster_connection_limit(self):
        with tempfile.TemporaryDirectory() as temp, patch("pg_support.LibPQ"), \
                patch("pg_support.os.geteuid", return_value=1000), \
                patch.object(Cluster, "pg") as pg, \
                patch.object(Cluster, "connection") as connection:
            args = SimpleNamespace(pg_bindir=temp, pg_sharedir=None, work_dir=temp, output=Path(temp))
            for limit in (None, 140):
                with self.subTest(limit=limit):
                    if limit is not None:
                        args.max_connections = limit
                    cluster = Cluster(args, "test")
                    connection.return_value.__enter__.return_value.scalar.side_effect = (
                        lambda setting: os.fsencode(cluster.data) if setting == "SHOW data_directory" else b"on"
                    )
                    with cluster:
                        command = pg.call_args.args
                        options = shlex.split(command[command.index("-o") + 1])
                        settings = [option for option in options if option.startswith("max_connections=")]
                        self.assertEqual(settings, [] if limit is None else ["max_connections=140"])

        for invalid in (True, 3, "140", 140.5):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "max_connections"):
                Cluster(SimpleNamespace(max_connections=invalid), "test")

    def test_matched_update_plan(self):
        for table in ("heap_t", "ipc_t", "pgwire_t"):
            self.assertEqual(qplan(table, "update"), (f"update {table} set payload=$2 where id=$1", 2))
        self.assertEqual(UPDATE_OIDS, [20, 17])
        state = {}
        observed = {}
        cases = [
            (1, 10, 0, False, 11, "b765b3cf6d94102b1ead9696281976279a2fe34b0de7c82cf951e77abf392ea1"),
            (4, 10, 0, False, 30, "a3a72c2910f795278e198177f291ac8d18aa01ecff4b1fae4a77de516c872e6c"),
            (4, 20, 0, True, 9, "c17c14fb2689f1251ccfda000f805b658bd9f5478bb3f8c7224b7f0815e3f026"),
            (1, 10, 1, False, 7, "887d41eea901278ce4a4c2fcf75acf1daf5121049343471732a76cdffc815781"),
        ]
        for clients, n, rep, mixed, count, want in cases:
            lanes, expected, digest = plan_updates(state, 301, n, rep, clients, 9, mixed)
            self.assertEqual(digest, want)
            self.assertEqual(len(expected), count)
            for warm, timed in lanes:
                for k, payload in warm + timed:
                    row_id = I64.unpack(k)[0]
                    self.assertEqual(payload[:8], k)
                    self.assertNotEqual(payload[-1], observed.get(row_id, ord("a")))
                    observed[row_id] = payload[-1]
            self.assertEqual(state, observed)

    def test_missing_or_mismatched_write_evidence_fails(self):
        records = {}
        for clients in (1, 4):
            collect_write_evidence(records, dict(op="update", clients=clients, rep=0,
                                                 update_digest="a" * 64, verified_updates=1))
        arms = ["heap_t", "ipc_t", "pgwire_t", "native_t"]
        evidence = {arm: dict(records) for arm in arms}
        with redirect_stdout(io.StringIO()):
            verify_write_evidence(evidence, arms, 1, False)
        evidence["native_t"][("update", 4, 0)] = ("b" * 64, 1)
        with self.assertRaisesRegex(RuntimeError, "unmatched write evidence"):
            verify_write_evidence(evidence, arms, 1, False)
        evidence["native_t"].pop(("update", 4, 0))
        with self.assertRaisesRegex(RuntimeError, "missing or unexpected write cells"):
            verify_write_evidence(evidence, arms, 1, False)

    def test_update_retries_only_serialization_and_reuses_exact_bytes(self):
        class Wire:
            def __init__(self, sqlstate):
                self.sqlstate = sqlstate
                self.pq = self
                self.attempts = []
                self.cleared = 0

            def timed_execute(self, _name, args):
                self.attempts.append(args)
                return len(self.attempts), 1

            def check(self, res, _status):
                if res == 1:
                    raise PGError("deliberately ambiguous message", self.sqlstate)

            def PQcmdTuples(self, _res):
                return b"1"

            def PQclear(self, _res):
                self.cleared += 1

        args = (I64.pack(0), b"\x00" * 8 + b"b")
        retryable = Wire("40001")
        self.assertEqual(execute_update(retryable, "q", args), (2, 1))
        self.assertEqual(retryable.attempts, [args, args])
        self.assertEqual(retryable.cleared, 2)
        fatal = Wire("XX000")
        with self.assertRaises(PGError):
            execute_update(fatal, "q", args)
        self.assertEqual(fatal.attempts, [args])
        self.assertEqual(fatal.cleared, 1)

    def test_wrong_engine_and_private_prefix_fail_before_build(self):
        script = Path(__file__).resolve().parents[1] / "build.sh"
        with tempfile.TemporaryDirectory() as temp:
            fake_go = Path(temp) / "go"
            fake_go.write_text("#!/bin/sh\necho unexpected_go_call >&2\nexit 90\n")
            fake_go.chmod(0o755)
            env = dict(os.environ, PATH=f"{temp}{os.pathsep}{os.environ['PATH']}", ENGINE_DIR="")
            for four_way, engine, prefix, message in [
                ("1", "", temp, "ENGINE_DIR must be an absolute"),
                ("1", "/nonexistent-treedb-engine", temp, "ENGINE_DIR does not exist"),
                ("0", "", "relative", "PG_PRIVATE_PREFIX must be an absolute"),
                ("0", "", "/", "PostgreSQL prefix must be privately owned"),
            ]:
                result = subprocess.run(
                    ["bash", str(script), prefix], env=dict(env, FOUR_WAY=four_way, ENGINE_DIR=engine),
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=10,
                )
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn(message, result.stderr)
                self.assertNotIn("unexpected_go_call", result.stderr)
