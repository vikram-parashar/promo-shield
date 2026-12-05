"""Spins up a throwaway local Postgres (needs initdb on PATH or in /usr/lib/postgresql) and loads a small world."""
import glob
import io
import os
import shutil
import subprocess
import sys
import tempfile

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import features       # noqa: E402
import simulator      # noqa: E402

END = 1_790_000_000   # fixed end time, so runs are repeatable


def _bin(name):
    found = shutil.which(name) or next(iter(sorted(glob.glob(f"/usr/lib/postgresql/*/bin/{name}"), reverse=True)), None)
    if not found:
        pytest.skip("PostgreSQL server binaries not found")
    return found


class PG:
    def __init__(self):
        self.dir = tempfile.mkdtemp()
        self.pre = []
        if os.geteuid() == 0:                       # initdb refuses to run as root
            shutil.chown(self.dir, "postgres")
            self.pre = ["runuser", "-u", "postgres", "--"]
        data = f"{self.dir}/data"
        self._run([_bin("initdb"), "-D", data, "-A", "trust", "-U", "postgres"])
        self._run([_bin("pg_ctl"), "-D", data, "-o", f"-k {self.dir} -p 5499 -c listen_addresses=''",
                   "-l", f"{self.dir}/log", "-w", "start"])
        self.data = data

    def _run(self, cmd):
        subprocess.run(self.pre + cmd, check=True, stdout=subprocess.DEVNULL, cwd=self.dir)

    def psql(self, sql, stdin=None):
        cmd = ["psql", "-h", self.dir, "-p", "5499", "-U", "postgres", "-v", "ON_ERROR_STOP=1", "-qAt", "-F", "|"]
        cmd += ["-c", sql] if stdin is not None else ["-f", "-"]
        r = subprocess.run(cmd, input=stdin if stdin is not None else sql, capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError(r.stderr)
        return r.stdout.strip()

    def load(self, data):
        for table, df in data.items():
            buf = io.StringIO()
            df.to_csv(buf, index=False, header=False)
            self.psql(f"COPY {table} ({', '.join(df.columns)}) FROM STDIN WITH (FORMAT csv)", stdin=buf.getvalue())
        self.psql("ANALYZE")

    def stop(self):
        self._run([_bin("pg_ctl"), "-D", self.data, "-m", "immediate", "stop"])
        shutil.rmtree(self.dir, ignore_errors=True)


@pytest.fixture(scope="session")
def data():
    return simulator.generate_history(simulator.build_world(3000, 100, seed=1), days=45, target=30_000, seed=1, end=END)


@pytest.fixture(scope="session")
def pg(data):
    server = PG()
    server.psql(open(f"{ROOT}/lakebase.sql").read())
    server.psql(features.online_function_sql())
    server.load(data)
    yield server
    server.stop()
