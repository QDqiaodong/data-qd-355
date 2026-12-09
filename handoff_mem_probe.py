"""64 MiB address-space probe for the 120,000-revision offline handoff.

Two independent processes are exercised, each under ``ulimit -v 65536``:

* the sender builds 16 batches / 120,000 revisions and streams one package;
* the receiver admits the package next to an adjacent local calibration and
  replays it, confirming the boundary handling and idempotent receipt.

Run directly::

    python3 -B handoff_mem_probe.py
"""

import os
import subprocess
import sys
import tempfile
from pathlib import Path

PROJECT = Path(__file__).resolve().parent
N = 120_000
CHANNELS = 8

SENDER = r"""
import os, sys
sys.path.insert(0, %r)
from pathlib import Path
from calibration import CalibrationCatalog, Revision

N, CHANNELS = %d, %d

def vmsize(tag):
    for line in open(f"/proc/{os.getpid()}/status", encoding="ascii"):
        if line.startswith("VmPeak"):
            print(tag, line.strip(), flush=True)

catalog_dir, package_path = map(Path, sys.argv[1:3])
cat = CalibrationCatalog(catalog_dir)
per_batch = N // 16
for b in range(16):
    batch = []
    for j in range(per_batch):
        i = b * per_batch + j
        ch = f"src-{i %% CHANNELS}"
        base = i * 10
        batch.append(Revision("ins", ch, f"cal{i:08d}", base, base + 9,
                              (i %% 2000) - 1000))
    cat.publish(batch)
vmsize("sender-after-build")
view = cat.current_view()
with cat.open_handoff("heavy-tx-1", "ins", view=view, tick_ns=1000) as pkg, \
        open(package_path, "wb") as out:
    while True:
        chunk = pkg.read(1 << 16)
        if not chunk:
            break
        out.write(chunk)
vmsize("sender-after-package")
print("SENDER_VIEW", view, flush=True)
""" % (str(PROJECT), N, CHANNELS)

RECEIVER = r"""
import os, sys
sys.path.insert(0, %r)
from pathlib import Path
from calibration import CalibrationCatalog, Revision

CHANNELS = %d

class FileStream:
    def __init__(self, path, chunk=4096):
        self.handle = open(path, "rb")
        self.chunk = chunk

    def read(self, n):
        return self.handle.read(min(n, self.chunk))

def vmsize(tag):
    for line in open(f"/proc/{os.getpid()}/status", encoding="ascii"):
        if line.startswith("VmPeak"):
            print(tag, line.strip(), flush=True)

catalog_dir, package_path = map(Path, sys.argv[1:3])
receiver = CalibrationCatalog(catalog_dir)
# Imported first record is local [0,18); this [18,28) touches but does not
# overlap, exercising the half-open boundary rule at scale.
receiver.publish([Revision("ins", "loc-0", "nearby", 18, 28, 1)])
vmsize("receiver-after-local-publish")

routes = {f"src-{c}": (f"loc-{c}", 0, 10**12, 1000)
          for c in range(CHANNELS)}
status, sequence = receiver.accept_handoff(
    FileStream(package_path), "ins", tick_ns=500, routes=routes
)
vmsize("receiver-after-accept")
assert status == "accepted" and sequence == 2, (status, sequence)
assert receiver.handoff_receipt("heavy-tx-1") == 2

assert receiver.resolve("ins", "loc-0", 17).revision.calibration == "cal00000000"
assert receiver.resolve("ins", "loc-0", 18).revision.calibration == "nearby"
assert receiver.resolve("ins", "loc-0", 160).revision.calibration == "cal00000008"

status, sequence = receiver.accept_handoff(
    FileStream(package_path), "ins", tick_ns=500, routes=dict(routes)
)
assert (status, sequence) == ("accepted", 2)
assert receiver.current_view() == 2
vmsize("receiver-after-replay")
print("RECEIVER_OK", flush=True)
""" % (str(PROJECT), CHANNELS)


def main():
    with tempfile.TemporaryDirectory(prefix="handoff-probe-") as work:
        work = Path(work)
        sender_dir = work / "sender"
        receiver_dir = work / "receiver"
        package = work / "package.bin"
        sender_dir.mkdir()
        receiver_dir.mkdir()

        sender = subprocess.run(
            ["bash", "-c",
             f"ulimit -v 65536; {sys.executable} -B -I - "
             f"{sender_dir} {package}"],
            input=SENDER, capture_output=True, text=True, timeout=600,
        )
        assert sender.returncode == 0, sender.stdout + sender.stderr
        line_count = sum(1 for _ in open(package, "rb"))
        assert line_count == N + 2, line_count

        receiver = subprocess.run(
            ["bash", "-c",
             f"ulimit -v 65536; {sys.executable} -B -I - "
             f"{receiver_dir} {package}"],
            input=RECEIVER, capture_output=True, text=True, timeout=600,
        )
        assert receiver.returncode == 0, receiver.stdout + receiver.stderr
        print(sender.stdout)
        print(receiver.stdout)
        print("PROBE_OK")


if __name__ == "__main__":
    main()
