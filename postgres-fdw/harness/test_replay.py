import io
import json
import os
import runpy
import shlex
import signal
import subprocess
import sys
import tempfile
import textwrap
import unittest
from contextlib import nullcontext, redirect_stderr, redirect_stdout
from errno import EBADF
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from pg_support import Cluster, I64, PGError
from run import (
    Owner, UPDATE_OIDS, cell, collect_write_evidence, execute_update, make_blob, mixed_cell, plan_updates, qplan,
    read_child_address, run_lanes, run_native_sql_bench, verify_write_evidence,
)


class ReplayTests(unittest.TestCase):
    def test_pinned_embedded_replay_does_not_require_pgwire(self):
        script = Path(__file__).with_name("run.py")
        sha = "a" * 40
        with tempfile.TemporaryDirectory() as temp:
            args = [str(script), "--output", temp, "--owner-bin", "owner", "--native-sql-bin", "embedded"]
            with patch.object(sys, "argv", args), redirect_stderr(io.StringIO()) as stderr:
                with self.assertRaises(SystemExit) as error:
                    runpy.run_path(str(script), run_name="__main__")
                self.assertEqual(error.exception.code, 2)
                self.assertIn("--engine-sha", stderr.getvalue())

            build_ids = [f"treedb-engine-{sha}/{name}" for name in ("owner", "native-sql-bench")]
            with patch.object(sys, "argv", args + ["--engine-sha", sha]), \
                    patch("subprocess.check_output", side_effect=build_ids) as build_id, \
                    patch("shutil.which", return_value=None), patch("signal.signal"), patch.dict(os.environ), \
                    patch("subprocess.Popen", side_effect=RuntimeError("stop at owner startup")):
                with self.assertRaisesRegex(RuntimeError, "stop at owner startup"):
                    runpy.run_path(str(script), run_name="__main__")
                self.assertEqual([call.args[0] for call in build_id.call_args_list], [
                    ["go", "tool", "buildid", "owner"], ["go", "tool", "buildid", "embedded"],
                ])

    def test_owner_connection_limit_is_forwarded_and_bounded(self):
        with tempfile.TemporaryDirectory() as temp, patch("run.subprocess.Popen") as popen, \
                patch("run.read_child_address", return_value="127.0.0.1:12345"):
            for options, want in (({}, None), ({"max_connections": 32}, None), ({"max_connections": 140}, "140")):
                with self.subTest(options=options), patch.dict(os.environ):
                    owner = Owner(temp, "tcp", temp, "owner", **options)
                    with owner.logs:
                        owner.start()
                    argv = popen.call_args.args[0]
                    flags = [value for flag, value in zip(argv[1::2], argv[2::2]) if flag == "-max-connections"]
                    self.assertEqual(flags, [] if want is None else [want])

        for invalid in (True, 0, 257, "140"):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "max_connections"):
                Owner(None, "tcp", None, "owner", max_connections=invalid)

    def test_replay_requires_four_connections_before_startup(self):
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as temp:
            nonexistent = Path(temp) / "absent"
            for limit in ("3", "257", "NaN"):
                with self.subTest(limit=limit):
                    result = subprocess.run(
                        ["bash", str(root / "replay.sh")],
                        env=dict(os.environ, OWNER_MAX_CONNECTIONS=limit, PG_PRIVATE_PREFIX=temp,
                                 TMPDIR=str(nonexistent)),
                        capture_output=True, text=True, timeout=10,
                    )
                    self.assertEqual(result.returncode, 2, result.stderr)
                    self.assertIn("between 4 and 256", result.stderr)
            result = subprocess.run(
                [sys.executable, str(root / "harness" / "run.py"), "--owner-max-connections", "3",
                 "--output", str(nonexistent)],
                capture_output=True, text=True, timeout=10,
            )
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertIn("between 4 and 256", result.stderr)
            self.assertFalse(nonexistent.exists())

    def test_child_startup_requires_a_complete_address_before_deadline(self):
        for data, close, want in (
            (b"127.0.0.1:9012\n", False, None),
            (b"127.0.0.1:", False, "timed out"),
            (b"127.0.0.1:", True, "valid startup address"),
            (b"x" * 4096, False, "valid startup address"),
        ):
            with self.subTest(data=data[:20], close=close):
                reader, writer = os.pipe()
                with os.fdopen(reader, "rb") as stdout, os.fdopen(writer, "wb", 0) as child:
                    child.write(data)
                    if close:
                        child.close()
                    proc = SimpleNamespace(stdout=stdout)
                    if want is None:
                        self.assertEqual(read_child_address(proc, 0.03, "owner", "/tmp"), "127.0.0.1:9012")
                    else:
                        with self.assertRaisesRegex(RuntimeError, want):
                            read_child_address(proc, 0.03, "owner", "/tmp")

    def test_interrupt_during_server_launch_reaps_child_before_scratch_cleanup(self):
        script = textwrap.dedent("""\
            import signal
            import subprocess
            import sys
            import tempfile
            from pathlib import Path
            from unittest.mock import patch
            from run import Owner, PGWireServer, terminate_run

            server_kind, phase, signal_arg = sys.argv[1:]
            signum = int(signal_arg)
            popen = subprocess.Popen
            started = []

            def launch(_command, **kwargs):
                if phase == "before":
                    signal.raise_signal(signum)
                child = popen([sys.executable, "-c", "import time; time.sleep(6)"], **kwargs)
                started.append(child)
                if phase in ("during", "restart"):
                    signal.raise_signal(signum)
                return child

            def address(proc, *_args):
                assert phase == "after" and proc is started[-1]
                signal.raise_signal(signum)
                raise AssertionError("interrupt was not delivered")

            signal.signal(signal.SIGTERM, terminate_run)
            with tempfile.TemporaryDirectory() as area:
                if server_kind == "owner":
                    server = Owner(area, "tcp", area, "owner")
                else:
                    server = PGWireServer(area, area, "pgwire")
                if phase == "restart":
                    server.proc = popen([sys.executable, "-c", "pass"], stdout=subprocess.PIPE)
                    server.proc.wait()
                    server.proc.stdout.close()
                try:
                    with patch("run.subprocess.Popen", launch), patch("run.read_child_address", address):
                        try:
                            server.start()
                        finally:
                            server.stop()
                            server.logs.close()
                except (KeyboardInterrupt, SystemExit):
                    assert Path(area).is_dir()
                    assert started or phase == "before"
                    for child in started:
                        assert server.proc is child, "child was not registered"
                        assert child.returncode == -signal.SIGTERM, "child was not reaped"
                    raise SystemExit(128 + signum)
                finally:
                    for child in started:
                        if child.poll() is None:
                            child.kill()
                            child.wait()
                        child.stdout.close()
            """)
        scenarios = [
            (kind, phase, signum)
            for kind in ("owner", "pgwire")
            for phase, signum in (("before", signal.SIGTERM), ("during", signal.SIGTERM), ("after", signal.SIGINT))
        ]
        scenarios.append(("owner", "restart", signal.SIGTERM))
        for kind, phase, signum in scenarios:
            with self.subTest(server=kind, phase=phase):
                result = subprocess.run(
                    [sys.executable, "-c", script, kind, phase, str(int(signum))], cwd=Path(__file__).parent,
                    capture_output=True, text=True, timeout=10,
                )
                self.assertEqual(result.returncode, 128 + signum, result.stderr)
                self.assertEqual(result.stderr, "")

    def test_interrupted_teardown_and_embedded_launch_reap_children(self):
        script = textwrap.dedent("""\
            import runpy
            import signal
            import subprocess
            import sys
            import tempfile
            from pathlib import Path
            from unittest.mock import patch
            import run

            scenario = sys.argv[1]
            popen = subprocess.Popen
            sigmask = signal.pthread_sigmask
            child = None
            interrupt_mask = False

            def launch(_command, **kwargs):
                global child
                child = popen([sys.executable, '-c',
                               "import time; print('127.0.0.1:9234', flush=True); time.sleep(30)"], **kwargs)
                if scenario == 'embedded':
                    signal.raise_signal(signal.SIGTERM)
                return child

            def before_mask(how, signums):
                global interrupt_mask
                if interrupt_mask and how == signal.SIG_BLOCK:
                    interrupt_mask = False
                    signal.raise_signal(signal.SIGTERM)
                return sigmask(how, signums)

            class InterruptedCluster:
                def __enter__(self):
                    global interrupt_mask
                    interrupt_mask = True
                    if scenario == 'second stop':
                        signal.raise_signal(signal.SIGTERM)
                    raise RuntimeError('start teardown after cluster error')

                def __exit__(self, *_):
                    return False

            signal.signal(signal.SIGTERM, run.terminate_run)
            with tempfile.TemporaryDirectory() as output:
                try:
                    with patch('subprocess.Popen', launch), patch('signal.pthread_sigmask', before_mask):
                        if scenario == 'embedded':
                            run.run_native_sql_bench('stub', 400, 40, 1, 128, True)
                        else:
                            argv = ['run.py', '--output', output, '--network', 'tcp']
                            with patch('pg_support.Cluster', lambda *_: InterruptedCluster()), \\
                                    patch('shutil.which', return_value=None), patch.object(sys, 'argv', argv):
                                runpy.run_path(run.__file__, run_name='__main__')
                except SystemExit as error:
                    assert error.code == 128 + signal.SIGTERM, error
                    assert not interrupt_mask and child is not None
                    assert child.returncode == -signal.SIGTERM, 'child was not reaped'
                    assert not tuple(Path(output).glob('owner-*')), 'scratch was not removed'
                else:
                    raise AssertionError('SIGTERM was not delivered')
                finally:
                    if child is not None:
                        if child.poll() is None:
                            child.kill()
                            child.wait()
                        child.stdout.close()
            """)
        for scenario in ("first stop", "second stop", "embedded"):
            with self.subTest(scenario=scenario):
                result = subprocess.run([sys.executable, "-c", script, scenario], cwd=Path(__file__).parent,
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stderr, "")

    def test_embedded_scratch_is_removed_after_bad_child_output(self):
        popen = subprocess.Popen
        processes = []
        with tempfile.TemporaryDirectory() as scratch:
            def launch(command, **kwargs):
                db = Path(command[command.index("-dir") + 1])
                self.assertEqual(db.parent, Path(scratch))
                (db / "database-pages").touch()
                proc = popen([sys.executable, "-c",
                              "import time; print('invalid json', flush=True); time.sleep(30)"], **kwargs)
                processes.append(proc)
                return proc

            with patch("run.subprocess.Popen", side_effect=launch), self.assertRaises(json.JSONDecodeError):
                run_native_sql_bench("embedded", 400, 40, 1, 128, True, scratch_dir=scratch)
            self.assertEqual(processes[0].returncode, -signal.SIGTERM)
            self.assertEqual(list(Path(scratch).iterdir()), [])

    def test_partial_worker_start_closes_pipes(self):
        pipe = os.pipe
        for fail_pipe in (True, False):
            fds = []

            def allocate():
                if fail_pipe and fds:
                    raise OSError("pipe unavailable")
                pair = pipe()
                fds.extend(pair)
                return pair

            with self.subTest(fail_pipe=fail_pipe), patch("run.os.pipe", side_effect=allocate), \
                    patch("run.os.fork", side_effect=OSError("fork unavailable")):
                with self.assertRaisesRegex(OSError, "pipe unavailable" if fail_pipe else "fork unavailable"):
                    run_lanes(None, 2)
                for fd in fds:
                    with self.assertRaises(OSError) as err:
                        os.fstat(fd)
                    self.assertEqual(err.exception.errno, EBADF)

    def test_signal_during_worker_start_handoff_reaps_all_children(self):
        script = textwrap.dedent("""\
            import os
            import signal
            import time
            from run import run_lanes, terminate_run

            parent = os.getpid()
            real_pipe, real_fork, real_close = os.pipe, os.fork, os.close
            pipes, workers = [], []

            def pipe():
                pair = real_pipe()
                pipes.append(pair)
                return pair

            def fork():
                pid = real_fork()
                if pid:
                    workers.append(pid)
                return pid

            def close(fd):
                real_close(fd)
                if os.getpid() == parent and fd == pipes[0][1]:
                    os.kill(parent, signal.SIGTERM)

            def lane(i, read, write):
                os.write(write, b"R")
                os.read(read, 1)
                time.sleep(30)

            signal.signal(signal.SIGTERM, terminate_run)
            os.pipe, os.fork, os.close = pipe, fork, close
            try:
                run_lanes(lane, 2)
            except SystemExit:
                assert len(workers) == 2, workers
                for pid in workers:
                    try:
                        os.waitpid(pid, os.WNOHANG)
                    except ChildProcessError:
                        continue
                    raise AssertionError(f"worker {pid} was not reaped")
                raise
            """)
        result = subprocess.run([sys.executable, "-c", script], cwd=Path(__file__).parent,
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 143, result.stderr)
        self.assertEqual(result.stderr, "")

    def test_signal_before_failed_worker_cleanup_reaps_its_peer(self):
        script = textwrap.dedent("""\
            import os
            import signal
            import sys
            import time
            from unittest.mock import patch
            from run import install_run_signal_handlers, run_lanes

            signum = int(sys.argv[1])
            real_read, real_fork = os.read, os.fork
            real_sigmask = signal.pthread_sigmask
            peers = []
            interrupt = False
            parent = os.getpid()

            def fork():
                pid = real_fork()
                if pid:
                    peers.append(pid)
                return pid

            def read(fd, size):
                result = real_read(fd, size)
                if os.getpid() == parent and size == 65536:
                    global interrupt
                    interrupt = True
                return result

            def mask(how, signums):
                global interrupt
                if how == signal.SIG_BLOCK and interrupt:
                    interrupt = False
                    signal.raise_signal(signum)
                return real_sigmask(how, signums)

            def lane(i, _read, _write):
                if i == 0:
                    raise RuntimeError("break before worker readiness")
                time.sleep(30)

            install_run_signal_handlers()
            try:
                with patch("os.fork", fork), patch("os.read", read), patch("signal.pthread_sigmask", mask):
                    run_lanes(lane, 2)
            except (KeyboardInterrupt, SystemExit):
                assert len(peers) == 2 and not interrupt
                for pid in reversed(peers):
                    try:
                        exited, _ = os.waitpid(pid, os.WNOHANG)
                    except ChildProcessError:
                        continue
                    raise AssertionError(f"worker {pid} was not reaped, still_alive={exited == 0}")
                raise SystemExit(128 + signum)
            finally:
                for pid in peers:
                    try:
                        if os.waitpid(pid, os.WNOHANG)[0] == 0:
                            os.kill(pid, signal.SIGKILL)
                            os.waitpid(pid, 0)
                    except ChildProcessError:
                        pass
            """)
        for signum in (signal.SIGINT, signal.SIGTERM):
            with self.subTest(signum=signum):
                result = subprocess.run(
                    [sys.executable, "-c", script, str(int(signum))], cwd=Path(__file__).parent,
                    capture_output=True, text=True, timeout=10,
                )
                self.assertEqual(result.returncode, 128 + signum, result.stderr)
                self.assertEqual(result.stderr, "")

    def test_standalone_write_cells_initialize_omitted_state(self):
        update_lane = (0, 1, [1000], 0, 0)
        for write_cell, lanes, options in (
            (lambda **kw: cell(None, "heap_t", "update", 1, 301, 4, 0, **kw), [update_lane], {}),
            (lambda **kw: mixed_cell(None, "heap_t", 301, 4, 0, **kw), [update_lane] * 4, {}),
            (lambda **kw: mixed_cell(None, "heap_t", 301, 4, 0, **kw), [update_lane + (1,)] * 4,
             {"verify_reads": True}),
        ):
            with self.subTest(lanes=len(lanes), options=options), \
                    patch("run.run_lanes", return_value=lanes), patch("run.verify_updates"), \
                    redirect_stdout(io.StringIO()):
                explicit = {}
                want = write_cell(write_state=explicit, **options)["update_digest"]
                self.assertTrue(explicit)
                self.assertEqual(write_cell(**options)["update_digest"], want)
                self.assertEqual(write_cell(**options)["update_digest"], want)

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

    def test_mixed_read_verification_checks_sampled_results_and_concurrent_payloads(self):
        clients, rows, n = 3, 301, 33
        prior = {125: ord("c")}
        final = prior.copy()
        plans, _, _ = plan_updates(final, rows, n, 0, clients, 128, mixed=True)
        admitted = prior.copy()
        admitted.update((I64.unpack(key)[0], payload[-1]) for key, payload in plans[0][0])
        cluster = SimpleNamespace(connection=lambda: nullcontext(None))

        def run(state, corrupt=None, *, verify_reads=True):
            def bytes_at(_res, row, col):
                if col == 0:
                    value = I64.pack(row)
                elif col == 1:
                    value = I64.pack(row % 128)
                else:
                    value = make_blob(row)[:-1] + bytes([state.get(row, ord("a"))])
                if corrupt is not None and (row, col) == corrupt[:2]:
                    return corrupt[2]
                return value

            wire = SimpleNamespace(
                pq=SimpleNamespace(PQntuples=lambda _: 128, PQclear=lambda _: None),
                check=lambda *_: None, timed_execute=lambda *_: (0, 1000), bytes_at=bytes_at,
            )
            with patch("run.Binary", return_value=wire), patch("run.prep"), patch("run.verify_updates"), \
                    patch("run.execute_update", return_value=(1000, 0)), patch("run.os.write"), \
                    patch("run.os.read", return_value=b"G"), patch("run.random.Random") as rng, \
                    patch("run.run_lanes", side_effect=lambda lane, count: [lane(i, 0, 1) for i in range(count)]), \
                    redirect_stdout(io.StringIO()):
                rng.return_value.randrange.return_value = 0
                return mixed_cell(cluster, "heap_t", rows, n, 0, write_state=prior.copy(),
                                  clients=clients, verify_reads=verify_reads)

        for state in (admitted, final):
            self.assertEqual(run(state)["verified_reads"], 4)
        for error, corrupt in (
            ("id", (6, 0, I64.pack(7))),
            ("bucket", (7, 1, I64.pack(8))),
            ("payload", (125, 2, make_blob(125))),
            ("payload", (0, 2, make_blob(0))),
            ("payload", (126, 2, make_blob(126)[:-1] + b"b")),
            ("payload", (127, 2, b"z" + make_blob(127)[1:])),
        ):
            with self.subTest(error=error, row=corrupt[0]), self.assertRaisesRegex(RuntimeError, f"{error} mismatch"):
                run(admitted, corrupt)
        self.assertNotIn("verified_reads", run(admitted, (125, 2, b"corrupt"), verify_reads=False))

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

    def test_private_cluster_interrupt_waits_for_pg_ctl(self):
        socket_mask = signal.pthread_sigmask
        original = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}

        def interrupt(signum, _frame):
            raise SystemExit(128 + signum)

        with tempfile.TemporaryDirectory() as temp, patch("pg_support.LibPQ"), \
                patch("pg_support.os.geteuid", return_value=1000):
            args = SimpleNamespace(pg_bindir=temp, pg_sharedir=None, work_dir=temp, output=Path(temp))
            try:
                for signum in original:
                    signal.signal(signum, interrupt)
                    for phase in ("start", "stop"):
                        with self.subTest(signum=signum, phase=phase):
                            cluster = Cluster(args, "signal")
                            called = []

                            def pg(utility, *argv):
                                if utility == "initdb":
                                    return
                                action = argv[-1]
                                pid_file = cluster.data / "postmaster.pid"
                                if action == phase:
                                    signal.raise_signal(signum)
                                if action == "start":
                                    cluster.data.mkdir()
                                    cluster.log.touch()
                                    pid_file.touch()
                                elif action == "stop":
                                    pid_file.unlink()
                                called.append(action)

                            with patch.object(cluster, "pg", pg), patch.object(cluster, "connection") as connection:
                                connection.return_value.__enter__.return_value.scalar.side_effect = (
                                    lambda setting: os.fsencode(cluster.data) if setting == "SHOW data_directory" else b"on"
                                )
                                with self.assertRaises(SystemExit) as error:
                                    with cluster:
                                        pass
                                self.assertEqual(error.exception.code, 128 + signum)
                                self.assertEqual(called, ["start", "stop"])
                                self.assertFalse(cluster.work.exists())
                                self.assertTrue((args.output / "signal.postgres.log").is_file())
                                self.assertNotIn(signum, socket_mask(signal.SIG_BLOCK, set()))
            finally:
                for sig, handler in original.items():
                    signal.signal(sig, handler)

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
            if os.geteuid() != 0:
                prefix = Path(temp) / "pg"
                bin_dir = prefix / "usr/lib/postgresql/17/bin"
                bin_dir.mkdir(parents=True)
                (prefix / "usr/lib/postgresql/17/lib").mkdir()
                (prefix / "usr/share/postgresql/17/extension").mkdir(parents=True)
                include_dir = prefix / "usr/include/postgresql/17/server"
                include_dir.mkdir(parents=True)
                (include_dir / "postgres.h").touch()
                for name in ("postgres", "pg_ctl", "initdb"):
                    binary = bin_dir / name
                    binary.write_text("#!/bin/sh\necho 'postgres (PostgreSQL) 17.12'\n")
                    binary.chmod(0o644 if name == "initdb" else 0o755)
                result = subprocess.run(
                    ["bash", str(script), str(prefix)], env=dict(env, FOUR_WAY="0"),
                    capture_output=True, text=True, timeout=10,
                )
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn("executable regular file: initdb", result.stderr)
                self.assertNotIn("unexpected_go_call", result.stderr)
