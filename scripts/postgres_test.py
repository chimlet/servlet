"""Qualify managed pools against an isolated TLS PostgreSQL cluster; never skip."""
import os
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
import sys
from pathlib import Path
from integration_evidence import save_evidence
from tls_fixture import issue_localhost_tls

ROOT = Path(__file__).resolve().parent.parent


def pg_bin():
    explicit = os.environ.get("SERVLET_TEST_PG_BIN")
    candidates = [Path(explicit)] if explicit else []
    if shutil.which("pg_config"):
        candidates.append(Path(subprocess.check_output(["pg_config", "--bindir"], text=True).strip()))
    candidates += sorted(Path("/usr/lib/postgresql").glob("*/bin"), reverse=True)
    for candidate in candidates:
        if all((candidate / name).is_file() for name in ("initdb", "pg_ctl", "psql", "postgres")):
            return candidate
    raise RuntimeError("PostgreSQL server tools required; set SERVLET_TEST_PG_BIN explicitly")


def main():
    base = ROOT / "work/postgres"
    base.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="candidate-", dir=base))
    work.chmod(0o700)
    bins = pg_bin()
    env = dict(os.environ, TMPDIR=str(work))
    # The lab itself is explicit; separate subprocess tests exercise rejected PG inputs.
    env = {key: value for key, value in env.items() if not key.startswith("PG")}
    admin_password, app_password = secrets.token_hex(24), secrets.token_hex(24)
    password_file = work / "password"
    password_file.write_text(admin_password)
    password_file.chmod(0o600)
    data = work / "data"
    started = False
    report = {"passed": False, "version": subprocess.check_output([str(bins / "postgres"), "--version"], text=True).strip()}

    server_log = work / "server.log"
    logs = {server_log}

    def run(args, log, input_text=None, timeout=60):
        log = work / log
        logs.add(log)
        with log.open("ab") as output:
            result = subprocess.run([str(arg) for arg in args], input=input_text, text=True,
                                    stdout=output, stderr=subprocess.STDOUT, env=env,
                                    cwd=ROOT, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"PostgreSQL qualification command failed; inspect {log}")

    try:
        run([bins / "initdb", "-D", data, "-U", "servlet_admin", "--pwfile", password_file,
             "--auth-host=scram-sha-256", "--auth-local=scram-sha-256", "--encoding=UTF8", "--no-locale"], "init.log")
        openssl = shutil.which("openssl")
        if not openssl:
            raise RuntimeError("openssl is required for TLS database qualification")
        issue_localhost_tls(work, openssl, lambda args, _: run(args, "tls.log"),
                            ca_prefix="servlet", wrong_ca="wrong-ca",
                            subject_alt_name="DNS:localhost,IP:127.0.0.1")
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        with (data / "postgresql.conf").open("a") as config:
            config.write(f"\nlisten_addresses='127.0.0.1'\nport={port}\nunix_socket_directories=''\n"
                         f"ssl=on\nssl_cert_file='{work / 'server.crt'}'\nssl_key_file='{work / 'server.key'}'\n"
                         "max_connections=32\nshared_buffers='16MB'\nlogging_collector=off\n")
        started = True
        run([bins / "pg_ctl", "-D", data, "-l", server_log, "-w", "-t", "15", "start"], "control.log")
        admin_url = f"postgres://servlet_admin:{admin_password}@127.0.0.1:{port}/postgres"
        env["PGPASSWORD"] = admin_password
        run([bins / "psql", "-h", "127.0.0.1", "-p", str(port), "-U", "servlet_admin", "-d", "postgres", "-v", "ON_ERROR_STOP=1"],
            "bootstrap.log", f"CREATE ROLE servlet_app LOGIN PASSWORD '{app_password}';\nCREATE DATABASE servlet_test OWNER servlet_app;\n")
        del env["PGPASSWORD"]
        env.update(SERVLET_TEST_PG_URL=f"postgres://servlet_app:{app_password}@127.0.0.1:{port}/servlet_test",
                   SERVLET_TEST_PG_ADMIN_URL=admin_url, SERVLET_TEST_PG_ROOT=str(work / "ca.crt"),
                   SERVLET_TEST_PG_WRONG_ROOT=str(work / "wrong-ca.crt"))
        began = time.monotonic()
        run(["cargo", "test", "--locked", "-p", "servlet", "--all-features", "--test", "postgres",
             "--", "--ignored", "--test-threads=1"], "tests.log", timeout=240)
        run(["cargo", "test", "--locked", "-p", "servlet-jobs", "--test", "postgres",
             "--", "--ignored", "--test-threads=1"], "jobs-tests.log", timeout=240)
        report.update(passed=True, seconds=time.monotonic() - began)
    finally:
        stopped = not started
        try:
            if started:
                run([bins / "pg_ctl", "-D", data, "-w", "-t", "15", "stop", "-m", "immediate"], "control.log")
                stopped = True
        finally:
            report["passed"] = report["passed"] and stopped
            try:
                save_evidence(work, logs, report, redactions=(admin_password, app_password))
            finally:
                if stopped:
                    shutil.rmtree(data, ignore_errors=True)
                password_file.unlink(missing_ok=True)
                if stopped:
                    for key in work.glob("*.key"):
                        key.unlink()
                print(f"PostgreSQL evidence: {work}", flush=True)
    print(f"PostgreSQL qualification passed ({report['version']})", flush=True)


if __name__ == "__main__":
    if sys.argv[1:]:
        raise SystemExit("usage: postgres_test.py")
    main()
