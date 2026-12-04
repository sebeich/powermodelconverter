"""Persistent Julia workers for the runner scripts.

Each call of a runner script through a fresh ``julia`` process spends most of
its time starting Julia and compiling the packages (about 12 s for a 4-bus
PowerModels power flow). With ``PMC_JULIA_SERVER=1`` the runners instead send
the request to one long-lived Julia process per (binary, project, depot), which
includes every script once and then answers requests over stdin/stdout
(``powermodelconverter/julia_server.jl``). The scripts and their results are
the same; only the process lifetime differs.

Each Python process has its own workers (a forked process starts new ones), so
the workers can be used from a process pool.
"""

from __future__ import annotations

import atexit
import json
import os
import subprocess
import tempfile
import threading
from pathlib import Path
from typing import Any

from powermodelconverter.core.exceptions import ValidationError

SERVER_SCRIPT = Path(__file__).resolve().parents[1] / "julia_server.jl"
SENTINEL = "@@PMC-JULIA-RESULT@@"
ENV_SWITCH = "PMC_JULIA_SERVER"


def enabled() -> bool:
    return os.environ.get(ENV_SWITCH, "0") == "1"


class JuliaServer:
    def __init__(self, julia_binary: str, project: Path, depot: Path) -> None:
        self.key = (str(julia_binary), str(project), str(depot))
        env = {**os.environ, "JULIA_DEPOT_PATH": str(depot), "JULIA_PROJECT": str(project)}
        self.log = tempfile.NamedTemporaryFile(prefix="pmc_julia_server_", suffix=".log", delete=False)
        self.process = subprocess.Popen(
            [str(julia_binary), str(SERVER_SCRIPT)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=self.log, text=True, bufsize=1, env=env)
        self.lock = threading.Lock()
        self._read_response("starting the Julia server")

    def _read_response(self, what: str) -> dict[str, Any]:
        assert self.process.stdout is not None
        for line in self.process.stdout:
            if line.startswith(SENTINEL):
                return json.loads(line[len(SENTINEL):])
        self.log.flush()
        tail = Path(self.log.name).read_text(errors="replace")[-2000:]
        raise ValidationError(f"Julia server exited while {what}: {tail}")

    def call(self, script: str | Path, args: list[str], backend_name: str) -> dict[str, Any]:
        with self.lock:
            if self.process.poll() is not None:
                raise ValidationError(f"{backend_name}: Julia server is not running")
            assert self.process.stdin is not None
            self.process.stdin.write(json.dumps({"script": str(script), "args": [str(a) for a in args]}) + "\n")
            self.process.stdin.flush()
            response = self._read_response(f"running {Path(script).name}")
        if not response.get("ok"):
            raise ValidationError(f"{backend_name} validation failed: {response.get('error', 'unknown Julia error')}")
        result = response.get("result")
        if not isinstance(result, dict):
            raise ValidationError(f"{backend_name} validation returned no JSON payload: {result!r}")
        return result

    def close(self) -> None:
        if self.process.poll() is None:
            try:
                assert self.process.stdin is not None
                self.process.stdin.close()
                self.process.wait(timeout=10)
            except Exception:  # noqa: BLE001
                self.process.kill()
        self.log.close()
        Path(self.log.name).unlink(missing_ok=True)


_SERVERS: dict[tuple[int, tuple[str, str, str]], JuliaServer] = {}
_REGISTRY_LOCK = threading.Lock()


def server_for(julia_binary: str, project: Path, depot: Path) -> JuliaServer:
    key = (os.getpid(), (str(julia_binary), str(project), str(depot)))
    with _REGISTRY_LOCK:
        server = _SERVERS.get(key)
        if server is None or server.process.poll() is not None:
            server = JuliaServer(julia_binary, project, depot)
            _SERVERS[key] = server
        return server


def call(script: str | Path, args: list[str], *, julia_binary: str, project: Path, depot: Path,
         backend_name: str) -> dict[str, Any]:
    return server_for(julia_binary, Path(project), Path(depot)).call(script, args, backend_name)


@atexit.register
def shutdown() -> None:
    for (pid, _), server in list(_SERVERS.items()):
        if pid == os.getpid():
            server.close()
    _SERVERS.clear()


__all__ = ["ENV_SWITCH", "JuliaServer", "call", "enabled", "server_for", "shutdown"]
