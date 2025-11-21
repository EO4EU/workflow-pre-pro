import shutil
import logging
import subprocess
from pathlib import Path
from eo4eu_base_utils.typing import Self
from eo4eu_comm_utils.comms import Dispatcher


class CmdRunner:
    def __init__(
        self,
        patch: Dispatcher,
        as_user: str|None = None,
        cwd: Path|str = Path.cwd(),
        env: dict[str,str]|None = None,
        **kwargs
    ):
        self.patch = patch
        self._prefix = []
        if as_user is not None:
            sudo_path = "sudo"
            try:
                sudo_path = shutil.which("sudo")
            except Exception as e:
                self.patch.local.warning(f"Unable to find sudo path: {e}")

            self._prefix = [sudo_path, "-u", as_user, "-E"]

        self._kwargs = {
            "cwd":   cwd,
            "env":   env,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.STDOUT,
            "encoding": "utf-8",
        } | kwargs

    def cd(self, cwd: Path) -> Self:
        self._kwargs["cwd"] = cwd
        return self

    def run(self, *args: str):
        proc = subprocess.Popen(
            self._prefix + [str(arg) for arg in args],
            **self._kwargs
        )

        for line in iter(proc.stdout.readline, ""):
            self.patch.local.info(line.rstrip())

        proc.wait()
        if proc.returncode != 0:
            raise OSError(f"Script finished with bad returncode: {proc.returncode}")
