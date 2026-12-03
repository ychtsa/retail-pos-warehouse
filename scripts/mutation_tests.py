"""Run each concurrency counterexample against a disposable copy of the code."""
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[1]
INSERT = 'conn.execute("INSERT INTO published_days (business_date) VALUES (%s) ON CONFLICT DO NOTHING", (day,))'
LOCKED_READ = '''revision, = conn.execute(
        "SELECT revision FROM published_days WHERE business_date=%s FOR UPDATE", (day,)).fetchone()'''
MUTANTS = [
    ("omit first control insert", INSERT, "pass", "test_concurrent_publish[first_insert]"),
    ("omit row lock", "WHERE business_date=%s FOR UPDATE", "WHERE business_date=%s", "test_existing_control_is_locked"),
    ("read revision before lock", LOCKED_READ,
     LOCKED_READ.replace(" FOR UPDATE", "") + '\n    conn.execute("SELECT revision FROM published_days WHERE business_date=%s FOR UPDATE", (day,))',
     "test_concurrent_publish[locked_revision_read]"),
]


def main():
    for label, old, new, test in MUTANTS:
        with tempfile.TemporaryDirectory() as temp:
            dest = Path(temp)
            for folder in ("tests", "retail"):
                shutil.copytree(ROOT / folder, dest / folder, ignore=shutil.ignore_patterns("__pycache__"))
            p = dest / "retail/pipeline.py"
            original = p.read_text()
            if original.count(old) != 1:
                raise RuntimeError(f"Mutation target changed: {label}")
            p.write_text(original.replace(old, new))
            report = dest / "result.xml"
            run = subprocess.run([sys.executable, "-m", "pytest", "-q", f"--junitxml={report}",
                                  f"tests/test_pipeline.py::{test}"], cwd=dest,
                                 env={**os.environ, "PYTHONPATH": str(dest)}, capture_output=True, text=True)
            if run.returncode != 1 or ElementTree.parse(report).find(".//testcase/failure") is None:
                raise RuntimeError(f"Counterexample did not fail as expected: {label}\n{run.stdout}")
            print(f"Detected: {label} ({test})", flush=True)


if __name__ == "__main__":
    main()
