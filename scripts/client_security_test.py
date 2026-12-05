"""Required real trust, environment, TLS timeout, and no-retry qualification."""
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from client_security_server import Server
from integration_evidence import save_evidence
from tls_fixture import issue_localhost_tls

ROOT = Path(__file__).resolve().parent.parent


def main():
    base = ROOT / "work/client-security"
    base.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="candidate-", dir=base))
    work.chmod(0o700)
    env = dict(os.environ, TMPDIR=str(work))
    env.pop("SSL_CERT_FILE", None)
    env.pop("SSL_CERT_DIR", None)
    openssl = shutil.which("openssl")
    if not openssl:
        raise RuntimeError("openssl is required for client trust qualification")
    report = {"passed": False, "cases": [], "openssl": subprocess.check_output([openssl, "version"], text=True).strip()}
    servers = []
    logs = set()

    def command(args, log, environment=env, timeout=60):
        log = work / log
        logs.add(log)
        with log.open("wb") as output:
            result = subprocess.run([str(a) for a in args], cwd=ROOT, env=environment, stdout=output,
                                    stderr=subprocess.STDOUT, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"client qualification command failed; inspect {log}")

    try:
        issue_localhost_tls(work, openssl, command, ca_prefix="servlet-client", wrong_ca="wrong",
                            subject_alt_name="DNS:localhost")
        command(["cargo", "test", "--locked", "-p", "servlet", "--features", "client", "--test", "client_security",
                 "--no-run", "--message-format=json"], "build.log", timeout=180)
        messages = [json.loads(line) for line in (work / "build.log").read_text().splitlines() if line.startswith("{")]
        binary = next(item["executable"] for item in messages if item.get("reason") == "compiler-artifact" and item.get("target", {}).get("name") == "client_security" and item.get("executable"))
        def owned(*args):
            server = Server(*args)
            servers.append(server)
            return server

        tls = owned("tls", work / "server.crt", work / "server.key")
        plain, proxy, reset, stall = owned("http"), owned("http"), owned("reset"), owned("stall")
        trusted = f"https://localhost:{tls.port}"

        def probe(name, mode, origin=trusted, root="ca.crt", extra=None):
            case_env = dict(env, SERVLET_CLIENT_CASE=mode, SERVLET_CLIENT_ORIGIN=origin, SERVLET_CLIENT_ROOT=str(work / root))
            case_env.update(extra or {})
            command([binary, "--ignored", "--exact", "security_probe", "--nocapture"], name + ".log", case_env, timeout=15)
            assert f"CLIENT_SECURITY_OK {mode}" in (work / (name + ".log")).read_text()
            report["cases"].append({"name": name, "passed": True})
            print(f"client security: {name} passed", flush=True)

        probe("verified-root-and-host", "trusted")
        probe("wrong-root", "wrong-root", root="wrong.crt")
        probe("wrong-host", "wrong-host", origin=f"https://127.0.0.1:{tls.port}")
        probe("platform-rejects-private-root", "platform")
        probe("webpki-rejects-ambient-private-root", "webpki-private-root",
              extra={"SSL_CERT_FILE": str(work / "ca.crt")})
        for variable in ("SSL_CERT_FILE", "SSL_CERT_DIR"):
            probe("reject-" + variable.lower(), "ambient", extra={variable: str(work / "wrong.crt")})
        probe("explicit-trust-over-ambient", "explicit-over-ambient", extra={"SSL_CERT_FILE": str(work / "wrong.crt"), "SSL_CERT_DIR": str(work)})
        proxy_url = f"http://127.0.0.1:{proxy.port}"
        proxy_env = {name: proxy_url for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")}
        proxy_env.update(NO_PROXY="", no_proxy="")
        probe("https-ignores-proxy", "proxy", extra=proxy_env)
        probe("http-ignores-proxy", "proxy", origin=f"http://127.0.0.1:{plain.port}", extra=proxy_env)
        probe("tls-handshake-timeout", "handshake-stall", origin=f"https://localhost:{stall.port}")
        probe("reset-write-never-retried", "reset", origin=f"http://127.0.0.1:{reset.port}")
        assert len(tls.snapshot()["requests"]) == 3, tls.snapshot()
        assert len(plain.snapshot()["requests"]) == 1, plain.snapshot()
        assert proxy.snapshot()["connections"] == 0, proxy.snapshot()
        assert reset.snapshot()["connections"] == 1, reset.snapshot()
        assert reset.snapshot()["requests"] == [{"line": "POST /write HTTP/1.1", "credential": True, "body_is_write": True}], reset.snapshot()
        assert all(request["credential"] for request in tls.snapshot()["requests"])
        report.update(passed=True, endpoints={name: server.snapshot() for name, server in zip(("tls", "http", "proxy", "reset", "stall"), servers)})
    finally:
        report["endpoints"] = {name: server.snapshot() for name, server in zip(("tls", "http", "proxy", "reset", "stall"), servers)}
        stopped = False
        try:
            for server in reversed(servers):
                server.close()
            for key in work.glob("*.key"):
                key.unlink()
            stopped = True
        finally:
            report["passed"] = report["passed"] and stopped
            save_evidence(work, logs, report, redactions=("private-client-token",))
            print(f"client security artifacts: {work}", flush=True)


if __name__ == "__main__":
    main()
