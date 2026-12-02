"""Issue a private test CA, an unrelated CA, and a localhost server certificate."""


def issue_localhost_tls(work, openssl, run, *, ca_prefix, wrong_ca, subject_alt_name):
    for name in ("ca", wrong_ca):
        run([openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
             "-subj", f"/CN={ca_prefix}-{name}", "-addext", "basicConstraints=critical,CA:TRUE",
             "-keyout", work / f"{name}.key", "-out", work / f"{name}.crt"], f"{name}.log")
    run([openssl, "req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
         "-keyout", work / "server.key", "-out", work / "server.csr"], "server-csr.log")
    extensions = work / "server.ext"
    extensions.write_text("basicConstraints=critical,CA:FALSE\n"
                          "keyUsage=critical,digitalSignature,keyEncipherment\n"
                          "extendedKeyUsage=serverAuth\n"
                          f"subjectAltName={subject_alt_name}\n")
    run([openssl, "x509", "-req", "-days", "1", "-in", work / "server.csr", "-CA", work / "ca.crt",
         "-CAkey", work / "ca.key", "-CAcreateserial", "-extfile", extensions,
         "-out", work / "server.crt"], "server-sign.log")
    for key in work.glob("*.key"):
        key.chmod(0o600)
