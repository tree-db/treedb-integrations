#!/usr/bin/env python3
"""23-check E2E smoke test for the single-binary Luxo + embedded TreeDB app."""

import argparse
import json
import os
import queue
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request


READY_RE = re.compile(r"ready at (http://127\.0\.0\.1:\d+)")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", required=True, help="Path to fieldnotes-v2 binary")
    parser.add_argument(
        "--data-dir",
        default="",
        help="Optional empty or new directory (defaults to a temp dir cleaned up on exit)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=0,
        help="Listen port (0 = ephemeral free port reported by child)",
    )
    args = parser.parse_args()

    owns_data_dir = False
    if args.data_dir:
        if os.path.exists(args.data_dir):
            if not os.path.isdir(args.data_dir) or os.listdir(args.data_dir):
                print(
                    f"Refusing to use existing non-empty data dir: {args.data_dir}",
                    file=sys.stderr,
                )
                sys.exit(2)
        else:
            os.makedirs(args.data_dir, exist_ok=True)
        data_dir = args.data_dir
    else:
        data_dir = tempfile.mkdtemp(prefix="fieldnotes-e2e-")
        owns_data_dir = True

    def stop(proc: subprocess.Popen, require_clean: bool = False) -> None:
        if proc.poll() is not None:
            if require_clean:
                raise RuntimeError(f"server exited before SIGTERM with code {proc.returncode}")
            return
        proc.send_signal(signal.SIGTERM)
        try:
            rc = proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
            if require_clean:
                raise RuntimeError("server did not exit within 8s after SIGTERM")
            return
        if require_clean and rc != 0:
            raise RuntimeError(f"server exited with non-zero code {rc} after SIGTERM")

    def start() -> tuple[subprocess.Popen, str]:
        env = os.environ.copy()
        env["LISTEN_ADDR"] = f"127.0.0.1:{args.port}"
        env["DATA_DIR"] = data_dir
        env["JWT_SECRET"] = "e2e-test-jwt-secret-0123456789abcdef"
        proc = subprocess.Popen(
            [args.bin],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        log_q: queue.Queue[str | None] = queue.Queue()

        def _reader() -> None:
            assert proc.stdout is not None
            try:
                for line in proc.stdout:
                    log_q.put(line)
            finally:
                log_q.put(None)

        reader = threading.Thread(target=_reader, daemon=True)
        reader.start()

        bound_url = ""
        lines: list[str] = []
        deadline = time.monotonic() + 15.0
        try:
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    while True:
                        try:
                            item = log_q.get_nowait()
                            if item is None:
                                break
                            lines.append(item)
                        except queue.Empty:
                            break
                    raise RuntimeError(
                        f"server exited early with code {proc.returncode}:\n{''.join(lines)}"
                    )
                if not bound_url:
                    remaining = max(0.05, min(0.2, deadline - time.monotonic()))
                    try:
                        item = log_q.get(timeout=remaining)
                    except queue.Empty:
                        continue
                    if item is None:
                        continue
                    lines.append(item)
                    m = READY_RE.search(item)
                    if m:
                        bound_url = m.group(1)
                if bound_url:
                    try:
                        with urllib.request.urlopen(bound_url + "/health", timeout=1) as resp:
                            if resp.status == 200 and proc.poll() is None:
                                return proc, bound_url
                    except Exception:
                        time.sleep(0.05)
            raise RuntimeError(f"server failed to start within 15s:\n{''.join(lines)}")
        except Exception:
            stop(proc)
            reader.join(timeout=1.0)
            raise

    def rpc(base: str, fn: str, params=None, token=None, select: str = ""):
        body = {"$api": fn}
        if params:
            body.update(params)
        if select:
            body["$select"] = select
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(
            base + "/luvia",
            data=json.dumps(body).encode(),
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                obj = json.loads(resp.read().decode())
                return resp.status, obj.get("data", obj) if isinstance(obj, dict) else obj
        except urllib.error.HTTPError as err:
            raw = err.read().decode()
            try:
                return err.code, json.loads(raw)
            except Exception:
                return err.code, {"raw": raw}

    def check(num: int, name: str, cond: bool, detail: str = "") -> None:
        if not cond:
            print(f"FAIL [{num:02d}] {name}: {detail}", file=sys.stderr)
            sys.exit(1)
        print(f"PASS [{num:02d}] {name}" + (f" ({detail})" if detail else ""))

    try:
        # Phase 1: CRUD, nested ANY($1), cross-account isolation
        proc, base = start()
        try:
            with urllib.request.urlopen(base + "/", timeout=5) as resp:
                html = resp.read()
                check(1, "GET /", resp.status == 200 and len(html) > 1000, f"HTTP {resp.status}, {len(html)}B")

            st, res_a = rpc(base, "registerAccount", {"email": "alice@example.com", "password": "password123"}, select="token,account{id,email}")
            check(2, "registerAccount A", st == 200 and bool(res_a.get("account", {}).get("id")), f"HTTP {st}")
            tok_a = res_a["token"]

            st, res_b = rpc(base, "registerAccount", {"email": "bob@example.com", "password": "password456"}, select="token,account{id,email}")
            check(3, "registerAccount B", st == 200 and bool(res_b.get("account", {}).get("id")), f"HTTP {st}")
            tok_b = res_b["token"]

            st, sign_a = rpc(base, "signIn", {"email": "alice@example.com", "password": "password123"}, select="token,account{id,email}")
            check(4, "signIn A", st == 200 and bool(sign_a.get("token")), f"HTTP {st}")
            tok_a = sign_a["token"]

            st, me_a = rpc(base, "me", {}, tok_a, select="id,email")
            check(5, "me A", st == 200 and me_a.get("email") == "alice@example.com", f"HTTP {st}")

            st, nb1 = rpc(base, "createNotebook", {"name": "Work", "color": "#256448"}, tok_a, select="id,name,color")
            check(6, "createNotebook nb1", st == 200 and bool(nb1.get("id")), f"id={nb1.get('id')}")
            st, nb2 = rpc(base, "createNotebook", {"name": "Personal", "color": "#1d4ed8"}, tok_a, select="id,name,color")
            check(7, "createNotebook nb2", st == 200 and bool(nb2.get("id")), f"id={nb2.get('id')}")

            st, n1 = rpc(base, "createNote", {"notebookId": nb1["id"], "title": "Ship single binary", "body": "luxo + treedb", "pinned": False}, tok_a, select="id,notebookId,title,body,done,pinned")
            check(8, "createNote n1", st == 200 and bool(n1.get("id")), f"id={n1.get('id')}")
            st, n2 = rpc(base, "createNote", {"notebookId": nb1["id"], "title": "Temp note 2", "body": "", "pinned": False}, tok_a, select="id,notebookId,title")
            check(9, "createNote n2", st == 200 and bool(n2.get("id")), f"id={n2.get('id')}")
            st, n3 = rpc(base, "createNote", {"notebookId": nb2["id"], "title": "Temp note 3", "body": "", "pinned": False}, tok_a, select="id,notebookId,title")
            check(10, "createNote n3", st == 200 and bool(n3.get("id")), f"id={n3.get('id')}")

            st, nbs = rpc(base, "listNotebooks", {}, tok_a, select="id,name,color,notes{id,notebookId,title,body,done,pinned}")
            total_notes = sum(len(x.get("notes") or []) for x in nbs) if isinstance(nbs, list) else -1
            grouped_ok = False
            if isinstance(nbs, list) and len(nbs) == 2:
                by_nb = {x["id"]: (x.get("notes") or []) for x in nbs}
                nb1_notes = by_nb.get(nb1["id"], [])
                nb2_notes = by_nb.get(nb2["id"], [])
                grouped_ok = (
                    {nt["id"] for nt in nb1_notes} == {n1["id"], n2["id"]}
                    and all(nt.get("notebookId") == nb1["id"] for nt in nb1_notes)
                    and {nt["id"] for nt in nb2_notes} == {n3["id"]}
                    and all(nt.get("notebookId") == nb2["id"] for nt in nb2_notes)
                )
            check(11, "nested listNotebooks A (ANY($1))", st == 200 and grouped_ok and total_notes == 3, f"nbs={len(nbs) if isinstance(nbs, list) else nbs}, notes={total_notes}")

            st, tn = rpc(base, "toggleNote", {"noteId": n1["id"], "done": True}, tok_a, select="id,done")
            check(12, "toggleNote n1 done=true", st == 200 and tn.get("done") is True, f"done={tn.get('done')}")
            st, tp = rpc(base, "togglePin", {"noteId": n1["id"], "pinned": True}, tok_a, select="id,pinned")
            check(13, "togglePin n1 pinned=true", st == 200 and tp.get("pinned") is True, f"pinned={tp.get('pinned')}")

            st, nbs = rpc(base, "listNotebooks", {}, tok_a, select="id,name,notes{id,title,done,pinned}")
            found = [nt for nb in nbs for nt in (nb.get("notes") or []) if nt["id"] == n1["id"]]
            check(14, "toggle/pin persisted", len(found) == 1 and found[0]["done"] is True and found[0]["pinned"] is True)

            st, nbs_b = rpc(base, "listNotebooks", {}, tok_b, select="id,name,notes{id}")
            check(15, "B listNotebooks isolated", st == 200 and isinstance(nbs_b, list) and len(nbs_b) == 0)
            st, _ = rpc(base, "toggleNote", {"noteId": n1["id"], "done": False}, tok_b, select="id,done")
            check(16, "B toggleNote A -> 404", st == 404, f"HTTP {st}")
            st, _ = rpc(base, "deleteNote", {"noteId": n1["id"]}, tok_b)
            check(17, "B deleteNote A -> 404", st == 404, f"HTTP {st}")
            st, _ = rpc(base, "deleteNotebook", {"notebookId": nb1["id"]}, tok_b)
            check(18, "B deleteNotebook A -> 404", st == 404, f"HTTP {st}")

            st, _ = rpc(base, "deleteNote", {"noteId": n2["id"]}, tok_a)
            check(19, "deleteNote n2", st == 200, f"HTTP {st}")
            st, _ = rpc(base, "deleteNote", {"noteId": n3["id"]}, tok_a)
            check(20, "deleteNote n3", st == 200, f"HTTP {st}")
            st, _ = rpc(base, "deleteNotebook", {"notebookId": nb2["id"]}, tok_a)
            check(21, "deleteNotebook nb2", st == 200, f"HTTP {st}")
        finally:
            stop(proc, require_clean=True)

        # Phase 2: restart persistence
        proc, base = start()
        try:
            st, nbs = rpc(base, "listNotebooks", {}, tok_a, select="id,name,notes{id,title,done,pinned}")
            ok = (
                st == 200 and isinstance(nbs, list) and len(nbs) == 1
                and nbs[0]["name"] == "Work"
                and len(nbs[0].get("notes") or []) == 1
                and nbs[0]["notes"][0]["title"] == "Ship single binary"
                and nbs[0]["notes"][0]["done"] is True
                and nbs[0]["notes"][0]["pinned"] is True
            )
            check(22, "restart persistence (same DATA_DIR)", ok, f"HTTP {st}")
            st, me_a2 = rpc(base, "me", {}, tok_a, select="id,email")
            check(23, "restart auth me persisted", st == 200 and me_a2.get("email") == "alice@example.com", f"HTTP {st}")
        finally:
            stop(proc, require_clean=True)

        print("ALL 23/23 CHECKS PASSED")
    finally:
        if owns_data_dir:
            shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
