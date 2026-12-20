"""Verify the local release without installing any Python dependencies."""
from pathlib import Path
import os
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parent
MODULES = (
    "streamlab", "dataflow", "eventtime", "windows", "state_agg",
    "checkpoint_lab", "recovery", "fault_source", "joins", "finality",
    "flink_lab", "process_lab", "epoch_lab", "operations_lab", "capstone",
)

def main() -> int:
    if not sys.platform.startswith("linux"):
        print("This verification profile requires Linux for the SIGKILL lab.", file=sys.stderr)
        return 2
    os.chdir(ROOT)
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    for module in MODULES:
        result = subprocess.run([sys.executable, "-B", f"{module}.py"],
                                env=env, capture_output=True, timeout=60)
        expected = (ROOT / "expected" / f"{module}.txt").read_bytes()
        if result.returncode or result.stdout != expected or result.stderr:
            print(f"{module}: FAIL", file=sys.stderr)
            print(result.stdout.decode(errors="replace"), file=sys.stderr)
            print(result.stderr.decode(errors="replace"), file=sys.stderr)
            return 1
        print(f"{module}: exact output PASS", flush=True)
    suite = unittest.defaultTestLoader.discover(str(ROOT))
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    print(f"Local demos: {len(MODULES)}/{len(MODULES)}; native engine tests: OPEN")
    return 0 if result.wasSuccessful() and result.testsRun == 325 else 1

if __name__ == "__main__":
    raise SystemExit(main())
