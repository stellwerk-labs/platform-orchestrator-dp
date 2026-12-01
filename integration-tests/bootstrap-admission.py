#!/usr/bin/env python3
"""Configure the disposable Compose stack's real IAM-authenticated Core route."""
import argparse
import base64
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
import urllib.error
import urllib.request


def request(url, method="GET", body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"From": "ffffffff-ffff-ffff-ffff-ffffffffffff",
                                          "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=20) as response:
        return json.load(response)


def token_is_valid(iam, principal):
    req = urllib.request.Request(iam + "/internal/authenticate", method="POST",
                                 headers={"Authorization": "Bearer " + principal["token"]})
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            return response.headers.get("From") == principal["id"]
    except urllib.error.HTTPError as error:
        if error.code == 401:
            return False
        raise


def wait_ready(port, path="/health", headers=None):
    deadline = time.monotonic() + 60
    while True:
        try:
            req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", headers=headers or {})
            with urllib.request.urlopen(req, timeout=2) as response:
                if response.status == 200:
                    return
        except OSError:
            pass
        if time.monotonic() >= deadline:
            raise RuntimeError(f"service on port {port} did not become healthy")
        time.sleep(0.5)


def pipeline_signing_key(root):
    """Give the Data Plane a signing key and the native agent its verification half."""
    private, public = root / "signing-key", root / "verification-key"
    if not private.exists():
        der = subprocess.check_output(["openssl", "genpkey", "-algorithm", "ed25519", "-outform", "DER"])
        # Both DER encodings end with the raw 32 bytes; Go's private key is seed followed by public key.
        verification = subprocess.run(["openssl", "pkey", "-inform", "DER", "-pubout", "-outform", "DER"],
                                      input=der, check=True, capture_output=True).stdout[-32:]
        private.write_bytes(base64.b64encode(der[-32:] + verification))
        public.write_bytes(base64.b64encode(verification))
    # The containing directory is private; the nonroot DP must read the mount.
    private.chmod(0o644)
    return private


def add_native_agent(services, root, config, gateway_port, postgres_port):
    """Add everything the pipeline path needs beyond admission."""
    databases = [service["image"] for service in config["services"].values() if "postgres" in service.get("image", "")]
    if not databases:
        raise RuntimeError("the Score PostgreSQL image is required")
    # These services exist only in the override, where `make clean` would leave the image's
    # data volumes behind. Memory in their place leaves nothing.
    memory = list(json.loads(subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{json .Config.Volumes}}", databases[0]])))
    credentials = root / "postgres-password"
    if not credentials.exists():
        credentials.write_text(secrets.token_hex(24))
    password = credentials.read_text()
    (root / "postgres-dsn").write_text(
        f"host=127.0.0.1 port={postgres_port} user=native password={password} dbname=native sslmode=disable")
    # Native storage refuses a primary without a mandatory synchronous standby. The
    # policy starts with the real server, after initialisation has committed alone.
    initialise = root / "require-standby.sh"
    initialise.write_text("""echo 'host replication all all scram-sha-256' >> "$PGDATA/pg_hba.conf"
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (standby)'"
""")
    # The image's postgres user sources this mount.
    initialise.chmod(0o644)
    # Over TCP only: the image's initialisation server already answers on its socket.
    ready = {"test": ["CMD", "pg_isready", "-h", "127.0.0.1", "-U", "native", "-d", "native"],
             "interval": "1s", "timeout": "2s", "retries": 60}
    data_plane = services["platform-orchestrator-dp-platform-orchestrator-dp"]
    data_plane["environment"]["PIPELINE_SIGNING_KEY_FILE"] = "/run/pipeline/signing-key"
    signing_key = pipeline_signing_key(root)
    data_plane["volumes"].append({"type": "bind", "source": str(signing_key.resolve()),
                                  "target": "/run/pipeline/signing-key", "read_only": True})
    # One Gateway serves the legacy Jobs and the native agent. That is the documented mixed profile:
    # it asks the Data Plane before serving a Deployment token. The agent runs on the host and
    # reaches the Gateway and its database through published ports.
    services["runner-gateway"] = {
        "environment": {"RUNNER_GATEWAY_DEPLOYMENT_AUTHORITY_DP_URL":
                        "http://platform-orchestrator-dp-platform-orchestrator-dp:8080"},
        "ports": [f"127.0.0.1:{gateway_port}:8080"]}
    services["native-agent-postgres"] = {
        "image": databases[0], "tmpfs": memory, "healthcheck": ready, "ports": [f"127.0.0.1:{postgres_port}:5432"],
        "environment": {"POSTGRES_USER": "native", "POSTGRES_DB": "native", "POSTGRES_PASSWORD": password},
        "volumes": [{"type": "bind", "source": str(initialise.resolve()),
                     "target": "/docker-entrypoint-initdb.d/require-standby.sh", "read_only": True}]}
    services["native-agent-postgres-standby"] = {
        "image": databases[0], "tmpfs": memory, "healthcheck": ready, "environment": {"PGPASSWORD": password},
        # Compose interpolates a single dollar itself. PostgreSQL only starts in a private directory it owns.
        "entrypoint": ["sh", "-ec", """chown postgres "$$PGDATA"; chmod 0700 "$$PGDATA"; exec gosu postgres sh -ec '
            pg_basebackup -D "$$PGDATA" -R -X stream --checkpoint=fast \\
                -d "host=native-agent-postgres user=native application_name=standby"
            exec postgres'"""],
        "depends_on": {"native-agent-postgres": {"condition": "service_healthy"}}}


def wait_synchronous_standby(compose):
    deadline = time.monotonic() + 60
    query = "SELECT count(*) FROM pg_stat_replication WHERE sync_state='sync'"
    while subprocess.check_output(compose + ["exec", "-T", "native-agent-postgres", "psql", "-X", "-tA", "-U", "native",
                                             "-d", "native", "-c", query], text=True).strip() != "1":
        if time.monotonic() >= deadline:
            raise RuntimeError("the native agent database has no synchronous standby")
        time.sleep(0.5)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--iam-port", type=int, default=8083)
    parser.add_argument("--provider-retirement", action="store_true", help="Activate retirement only on the fully upgraded disposable fixture")
    parser.add_argument("--native-agent", action="store_true", help="Add pipeline dispatch and the services a native agent needs")
    parser.add_argument("--native-gateway-port", type=int, default=8084)
    parser.add_argument("--native-postgres-port", type=int, default=5433)
    args = parser.parse_args()
    os.umask(0o077)
    root = Path(".score-compose/admission")
    root.mkdir(parents=True, exist_ok=True)
    iam = f"http://127.0.0.1:{args.iam_port}"
    credential = root / "principal.json"
    principal = None
    if credential.exists():
        saved = json.loads(credential.read_text())
        try:
            request(iam + "/platform-principals/" + saved["id"])
            if token_is_valid(iam, saved):
                principal = saved
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
    if principal is None:
        principal = request(iam + "/platform-principals", "POST", {
            "display_name": "Disposable integration Data Plane", "expiry_in_days": 1,
        })
        credential.write_text(json.dumps(principal))
    token = root / "token"
    token.write_text(principal["token"])
    # The containing directory is private; the nonroot DP must read the mount.
    token.chmod(0o644)
    nginx = root / "nginx.conf"
    nginx.write_text("""events {}
http {
  resolver 127.0.0.11 valid=1s;
  server {
    listen 8080;
    location = /_authenticate {
      internal;
      set $iam http://platform-orchestrator-iam-platform-orchestrator-iam:8080;
      proxy_pass $iam/internal/authenticate;
      proxy_method POST;
      proxy_pass_request_body off;
      proxy_set_header Content-Length "";
      proxy_set_header Authorization $http_authorization;
      proxy_set_header From "";
    }
    location / {
      auth_request /_authenticate;
      auth_request_set $principal $upstream_http_from;
      proxy_set_header From $principal;
      set $core http://platform-orchestrator-cp-platform-orchestrator-cp:8080;
      proxy_pass $core$request_uri;
    }
  }
}
""")
    config = json.loads(subprocess.check_output(["docker", "compose", "config", "--format", "json"]))
    routers = [(name, service) for name, service in config["services"].items()
               if "nginx" in service.get("image", "") and service.get("ports")]
    if len(routers) != 1:
        raise RuntimeError("exactly one public Score router is required")
    router_name, router = routers[0]
    override = {"services": {
        "platform-orchestrator-cp-platform-orchestrator-cp": {
            "environment": {"DEPLOYMENT_ADMISSION_IDENTITY": principal["id"]}},
        "platform-orchestrator-dp-platform-orchestrator-dp": {
            "environment": {
                "DEPLOYMENT_ADMISSION_CORE_GATEWAY_URL": "http://admission-gateway:8080",
                "DEPLOYMENT_ADMISSION_CORE_BEARER_TOKEN_FILE": "/run/admission/token"},
            "volumes": [{"type": "bind", "source": str(token.resolve()),
                         "target": "/run/admission/token", "read_only": True}]},
        "admission-gateway": {
            "image": router["image"],
            "volumes": [{"type": "bind", "source": str(nginx.resolve()),
                         "target": "/etc/nginx/nginx.conf", "read_only": True}],
            "depends_on": ["platform-orchestrator-cp-platform-orchestrator-cp",
                           "platform-orchestrator-iam-platform-orchestrator-iam"]},
    }}
    if args.provider_retirement:
        override["services"]["platform-orchestrator-cp-platform-orchestrator-cp"]["environment"]["PROVIDER_RETIREMENT_ENABLED"] = "true"
    started = ["admission-gateway", "platform-orchestrator-dp-platform-orchestrator-dp"]
    if args.native_agent:
        native = Path(".score-compose/native-agent")
        native.mkdir(exist_ok=True)
        add_native_agent(override["services"], native, config, args.native_gateway_port, args.native_postgres_port)
        started += ["runner-gateway", "native-agent-postgres-standby"]
    override_file = root / "compose.json"
    override_file.write_text(json.dumps(override))
    compose = ["docker", "compose", "-f", "compose.yaml", "-f", str(override_file)]
    subprocess.run(compose + ["up", "--no-build", "-d", "--wait"] + started, check=True)
    if args.native_agent:
        wait_synchronous_standby(compose)
    for name in ["platform-orchestrator-cp-platform-orchestrator-cp",
                 "platform-orchestrator-dp-platform-orchestrator-dp"]:
        wait_ready(config["services"][name]["ports"][0]["published"])
    # The generated proxy resolves upstream addresses when its configuration loads.
    subprocess.run(compose + ["exec", "-T", router_name, "nginx", "-s", "reload"], check=True)
    host = subprocess.check_output(["score-compose", "resources", "get-outputs",
                                    "dns.default#api-dns", "-f", "{{ .host }}"], text=True).strip()
    wait_ready(router["ports"][0]["published"], "/orgs/routing-readiness-probe/projects",
               {"Host": host, "From": "ffffffff-ffff-ffff-ffff-ffffffffffff"})
    print("Configured real IAM platform-principal admission and material catalogue")


if __name__ == "__main__":
    main()
