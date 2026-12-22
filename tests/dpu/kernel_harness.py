"""Runs a DPA kernel on the host: the kernel's own source, between a test's
substitutes for the device SDK and the test's cases, in one C program."""

import os
import shlex
import subprocess
import tempfile
from pathlib import Path

TRANSPORT = Path(__file__).resolve().parents[2] / "src/transport"


def run_kernel_test(kernel, sdk, cases, headers=None):
    """kernel: a file of src/transport/device. headers: {name: text}, used
    instead of the transport's own headers of these names."""
    source = (TRANSPORT / "device" / kernel).read_text()
    source = "\n".join(line for line in source.splitlines() if not line.startswith("#include"))
    with tempfile.TemporaryDirectory() as directory:
        build = Path(directory)
        for name, text in (headers or {}).items():
            (build / name).write_text(text)
        (build / "test.c").write_text(sdk + source + cases)
        command = shlex.split(os.environ.get("CC", "cc")) + ["-std=c11", "-O2", "-Wall", "-Wextra"]
        command += [f"-I{path}" for path in (build, TRANSPORT / "common", TRANSPORT / "dpu")]
        subprocess.run(command + [build / "test.c", "-o", build / "test"], check=True)
        subprocess.run([build / "test"], check=True, timeout=10)
