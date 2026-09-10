#!/usr/bin/env python3
"""REQ-RX-011..014: isolated packaged-process observations, not runtime remediation."""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import secrets
import socket
import ssl
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import zipfile


def sha(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def save(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    temporary.replace(path)


class Baseline:
    def __init__(self, args):
        self.args = args
        self.root = args.root.resolve()
        parent = self.root / "target/rx00-runtime-resources"
        parent.mkdir(parents=True, exist_ok=True)
        self.directory = Path(tempfile.mkdtemp(prefix=args.mode + "-", dir=parent))
        self.nodes = []
        self.sockets = []
        self.command_number = 0
        self.report = {
            "schema_version": 1, "mode": args.mode, "profile": args.profile,
            "directory": str(self.directory), "runtime_validated": False,
            "native_residuals_approved": False, "rx01_authorized": False,
            "application_modified": False, "nodes": [],
            "observation_scope": "selected resources and one failure path; not universal drain",
        }
        self.env = {key: value for key, value in os.environ.items()
                    if not key.startswith(("AWS_", "SPRING_", "MAGRATHEA_", "S3_", "STORAGE_"))
                    and key not in {"JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS", "CLASSPATH"}}

    def command(self, args, *, env=None, timeout=120):
        name = f"command-{self.command_number:02d}"
        self.command_number += 1
        with (self.directory / (name + ".stdout")).open("wb") as out, (self.directory / (name + ".stderr")).open("wb") as err:
            result = subprocess.run([str(arg) for arg in args], stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                                    cwd=self.directory, env=env or self.env, timeout=timeout)
        save(self.directory / (name + ".json"), {"arguments": [str(arg) for arg in args], "exit": result.returncode})
        if result.returncode:
            raise RuntimeError(f"command failed: {name}, exit {result.returncode}")
        return (self.directory / (name + ".stdout")).read_text()

    def prepare(self):
        jar = self.args.jar.resolve()
        provenance = json.loads(self.args.provenance.read_text())
        if sha(jar) != provenance["jar_sha256"]:
            raise ValueError("packaged artifact digest mismatch")
        image = provenance["builder_image_id"]
        inspected = self.command(["docker", "image", "inspect", image, "--format", "{{.Id}}"])
        if inspected.strip() != image:
            raise ValueError("Docker builder identity mismatch")
        self.report["packaging"] = provenance
        probe_sources = [self.root / "scripts/reactive-inventory" / name
                         for name in ["RuntimeResources.java", "RatisExecutorOwnership.java"]]
        self.report["probe_sha256"] = sha(probe_sources[0])
        self.report["probe_sources_sha256"] = {str(path.relative_to(self.root)): sha(path) for path in probe_sources}
        extracted = self.directory / "packaged"
        libraries = {}
        with zipfile.ZipFile(jar) as archive:
            for entry in archive.infolist():
                name = PurePosixPath(entry.filename)
                if not (entry.filename.startswith("BOOT-INF/classes/") or entry.filename.startswith("BOOT-INF/lib/")):
                    continue
                if name.is_absolute() or ".." in name.parts:
                    raise ValueError("unsafe packaged entry")
                destination = extracted.joinpath(*name.parts)
                if entry.is_dir():
                    destination.mkdir(parents=True, exist_ok=True)
                    continue
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes(archive.read(entry))
                if entry.filename.startswith("BOOT-INF/lib/"):
                    libraries[name.name] = sha(destination)
        if not libraries or any(name.startswith(("junit-", "cucumber-", "mockito-")) for name in libraries):
            raise ValueError("missing production libraries or contaminated test classpath")
        self.report["packaged_libraries"] = libraries
        self.classes = self.directory / "observer"
        self.classpath = os.pathsep.join([str(self.classes), str(extracted / "BOOT-INF/classes"), str(extracted / "BOOT-INF/lib/*")])
        if self.args.mode == "plain":
            self.report["classpath_roles"] = ["ordinary packaged java -jar"]
        else:
            self.classes.mkdir()
            self.command(["javac", "--release", "21", "-cp", self.classpath, "-d", self.classes, *probe_sources])
            self.report["classpath_roles"] = ["diagnostic class", "packaged BOOT-INF/classes", "packaged BOOT-INF/lib/*"]
        self.secrets = self.directory / "private"
        if self.args.mode == "ratis-ownership":
            # Stronger temporary fixture for Python's strict verifier; do not weaken client verification
            # or change the deployment generator. It reuses this CA when issuing the node certificates.
            ca = self.secrets / "pki/ca"
            ca.mkdir(parents=True, mode=0o700)
            self.command(["openssl", "req", "-x509", "-newkey", "rsa:3072", "-sha256", "-nodes", "-days", "2",
                          "-subj", "/CN=Magrathea RX-00 ownership diagnostic CA",
                          "-addext", "basicConstraints=critical,CA:TRUE",
                          "-addext", "keyUsage=critical,keyCertSign,cRLSign",
                          "-keyout", ca / "ca.key", "-out", ca / "ca.crt"])
            (ca / "ca.key").chmod(0o600)
        self.command(["bash", self.root / "deploy/ha3/generate-runtime-secrets.sh", self.secrets])
        self.access = "RX00" + secrets.token_hex(8).upper()
        self.secret = secrets.token_urlsafe(32)
        self.aws_env = self.env | {
            "AWS_ACCESS_KEY_ID": self.access, "AWS_SECRET_ACCESS_KEY": self.secret,
            "AWS_DEFAULT_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_MAX_ATTEMPTS": "1", "AWS_PAGER": "", "AWS_CONFIG_FILE": str(self.directory / "aws-config"),
            "AWS_SHARED_CREDENTIALS_FILE": str(self.directory / "no-shared-credentials"),
            "AWS_REQUEST_CHECKSUM_CALCULATION": "when_required", "AWS_RESPONSE_CHECKSUM_VALIDATION": "when_required",
        }
        (self.directory / "aws-config").write_text("[default]\nregion = us-east-1\ns3 =\n    addressing_style = path\n")
        self.report["aws_cli_version"] = self.command(["aws", "--version"], env=self.aws_env).strip()
        self.report["diagnostic_overrides"] = {
            "active_processors": 2, "open_module": None if self.args.mode == "plain" else "java.base/java.util.concurrent=ALL-UNNAMED",
            "health_enabled": True, "health_cron": "0 0 0 1 1 *", "health_zone": "UTC", "health_jitter": "0s",
            "s3_security": "temporary SigV4 credential with file audit and local key file",
            "admin_security": False, "client_attempts": 1,
            "ratis_ownership": self.args.mode == "ratis-ownership",
        }
        catalog = self.root / "storage-engine-reactive-infrastructure/src/main/resources"
        self.report["catalog_sha256"] = {str(path.relative_to(catalog)): sha(path)
                                           for directory in ["storage-policies", "storage-devices", "disk-sets"]
                                           for path in sorted((catalog / directory).glob("*.yaml"))}
        catalog_jars = list((extracted / "BOOT-INF/lib").glob("storage-engine-reactive-infrastructure-*.jar"))
        if len(catalog_jars) != 1:
            raise ValueError("packaged catalog owner missing or ambiguous")
        with zipfile.ZipFile(catalog_jars[0]) as bundled:
            for name, digest in self.report["catalog_sha256"].items():
                if hashlib.sha256(bundled.read(name)).hexdigest() != digest:
                    raise ValueError("external YAML differs from the packaged catalog: " + name)
        count = 3 if self.args.profile == "storage-engine,cluster" else 1
        self.ports = [{name: self.reserve_port() for name in ["s3", "admin", "control", "data"]} for _ in range(count)]
        self.catalog = catalog

    def reserve_port(self):
        held = socket.socket()
        held.bind(("127.0.0.1", 0))
        self.sockets.append(held)
        return held.getsockname()[1]

    def start(self):
        occupied = self.ports[0]["admin"] if self.args.mode == "bind-failure" else None
        for held in self.sockets:
            if held.getsockname()[1] == occupied:
                held.listen(1)
            else:
                held.close()
        for index, ports in enumerate(self.ports):
            name = "ABC"[index]
            directory = self.directory / name
            directory.mkdir()
            roots = {kind: str(directory / kind) for kind in ["filesystem", "identity", "ratis", "objects", "temporary", "runtime"]}
            for path in roots.values():
                Path(path).mkdir()
            observation = directory / "observation"
            observation.mkdir()
            config = {
                "spring.profiles.active": self.args.profile, "magrathea.object-store.backend": "storage-engine",
                "server.address": "127.0.0.1", "server.port": ports["s3"], "admin.server.port": ports["admin"],
                "admin.security.enabled": "false", "storage.engine.filesystem.root": roots["filesystem"],
                "storage.engine.policies.dir": self.catalog / "storage-policies",
                "storage.engine.devices.dir": self.catalog / "storage-devices",
                "storage.engine.disksets.dir": self.catalog / "disk-sets",
                "storage.health.cron": "0 0 0 1 1 *", "storage.health.zone": "UTC", "storage.health.jitter": "0s",
                "s3.security.enabled": "true", "s3.security.region": "us-east-1",
                "s3.security.credentials[0].access-key": self.access,
                "s3.security.credentials[0].secret-key": self.secret,
                "s3.security.credentials[0].principal": "rx00-observer",
                "s3.security.allow-rules[0].principal": "rx00-observer",
                "s3.security.allow-rules[0].action": "*", "s3.security.allow-rules[0].bucket": "*",
                "s3.security.allow-rules[0].key-prefix": "",
                "s3.security.key-file": self.secrets / "security/s3-master.key",
                "s3.security.audit-file": Path(roots["runtime"]) / "s3-security-audit.jsonl",
            }
            if len(self.ports) == 3:
                config["magrathea.cluster.node-id"] = name
                for kind in ["identity", "ratis", "objects", "temporary", "runtime"]:
                    config["magrathea.cluster.roots." + kind] = roots[kind]
                for peer, peer_ports in enumerate(self.ports):
                    # Spring replaces indexed lists across property sources; declare every peer field.
                    digit = str(peer + 1)
                    config[f"magrathea.cluster.peers[{peer}].name"] = "ABC"[peer]
                    config[f"magrathea.cluster.peers[{peer}].id"] = digit * 8 + "-" + digit * 4 + "-4" + digit * 3 + "-8" + digit * 3 + "-" + digit * 12
                    config[f"magrathea.cluster.peers[{peer}].failure-domain"] = "rack-" + "abc"[peer]
                    config[f"magrathea.cluster.peers[{peer}].control-address"] = f"127.0.0.1:{peer_ports['control']}"
                    config[f"magrathea.cluster.peers[{peer}].data-address"] = f"127.0.0.1:{peer_ports['data']}"
                for plane in ["control", "data"]:
                    config[f"magrathea.cluster.tls.{plane}.certificate"] = self.secrets / f"pki/nodes/{name}/{plane}.crt"
                    config[f"magrathea.cluster.tls.{plane}.private-key"] = self.secrets / f"pki/nodes/{name}/{plane}.key"
                    config[f"magrathea.cluster.tls.{plane}.trust-certificate"] = self.secrets / "pki/ca/ca.crt"
            properties = directory / "private-application.properties"
            properties.write_text("".join(f"{key}={value}\n" for key, value in config.items()))
            properties.chmod(0o600)
            command = ["java", "-XX:ActiveProcessorCount=2", "-Djava.io.tmpdir=" + roots["temporary"]]
            if self.args.mode == "ratis-ownership":
                command += ["-Drx00.ratisOwnership=true"]
            if self.args.mode == "plain":
                command += ["-jar", str(self.args.jar.resolve())]
            else:
                command += ["--add-opens=java.base/java.util.concurrent=ALL-UNNAMED", "-cp", self.classpath,
                            "RuntimeResources", str(observation)]
            command += ["--spring.config.additional-location=" + properties.as_uri()]
            log = (directory / "application.log").open("wb")
            process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=log,
                                       stderr=subprocess.STDOUT, cwd=directory, env=self.env)
            log.close()
            row = {"name": name, "pid": process.pid, "ports": ports, "roots": roots,
                   "primary_sources": ["com.example.magrathea.bootstrap.MagratheaApplication"],
                   "java_command": command, "forced_cleanup": False}
            self.report["nodes"].append(row)
            self.nodes.append((process, observation, row))

    def await_file(self, process, path, seconds=90):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if path.is_file():
                return json.loads(path.read_text())
            if path.name != "failed.json" and (path.parent / "failed.json").is_file():
                raise RuntimeError("unexpected application startup failure; inspect failed.json")
            if process.poll() is not None:
                raise RuntimeError(f"observer exited before {path.name}: {process.returncode}")
            time.sleep(0.1)
        raise TimeoutError(f"observer did not produce {path.name}")

    def aws(self, node, *arguments):
        return self.command(["aws", "--endpoint-url", f"http://127.0.0.1:{node['ports']['s3']}",
                             "--no-cli-pager", "s3api", *arguments], env=self.aws_env, timeout=45)

    def workload(self):
        for process, observation, row in self.nodes:
            if self.args.mode == "plain":
                deadline = time.monotonic() + 90
                while True:
                    if process.poll() is not None:
                        raise RuntimeError("ordinary launcher exited during startup; inspect application.log")
                    try:
                        self.admin_health(row)
                        row["listener_ready"] = True
                        break
                    except (urllib.error.URLError, TimeoutError):
                        if time.monotonic() >= deadline:
                            raise TimeoutError("ordinary launcher did not serve Admin health")
                        time.sleep(0.1)
            else:
                row["ready"] = self.await_file(process, observation / "ready.json")
        bucket = "rx00-resource-baseline"
        key = "fixtures/resources-8k.bin"
        fixture = self.directory / "resources-8k.bin"
        fixture.write_bytes(bytes((offset * 31 + 17) & 255 for offset in range(8192)))
        # Startup election is observed through a bounded client-readiness wait, not changed consensus policy.
        deadline = time.monotonic() + 30
        while True:
            try:
                self.aws(self.report["nodes"][0], "list-buckets")
                break
            except RuntimeError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(1)
        self.aws(self.report["nodes"][0], "create-bucket", "--bucket", bucket)
        put = json.loads(self.aws(self.report["nodes"][0], "put-object", "--bucket", bucket, "--key", key,
                                  "--body", fixture, "--content-type", "application/octet-stream"))
        self.report["workload"] = {"bucket": bucket, "key": key, "bytes": fixture.stat().st_size,
                                   "sha256": sha(fixture), "put": put, "reads": []}
        for process, observation, row in self.nodes:
            destination = self.directory / (row["name"] + "-download.bin")
            metadata = json.loads(self.aws(row, "get-object", "--bucket", bucket, "--key", key, destination))
            self.report["workload"]["reads"].append({"node": row["name"], "bytes": destination.stat().st_size,
                                                         "sha256": sha(destination), "metadata": metadata})
            self.admin_health(row)
            if self.args.mode != "plain":
                (observation / "sample").touch()
                row["workload"] = self.await_file(process, observation / "workload.json", 15)
        if self.args.mode == "ratis-ownership":
            self.ratis_ownership_sessions(bucket, key)
        if self.args.mode == "plain":
            for process, _, row in self.nodes:
                row["requested_shutdown_signal"] = "SIGTERM"
                process.terminate()
            for process, _, row in self.nodes:
                row["requested_shutdown_exit"] = process.wait(timeout=60)
            return
        for _, observation, _ in self.nodes:
            (observation / "stop").touch()
        for process, observation, row in self.nodes:
            try:
                row["closed"] = self.await_file(process, observation / "closed.json", 60)
            except (RuntimeError, TimeoutError) as failure:
                row["close_observation_failure"] = type(failure).__name__
                if (observation / "closing.json").exists():
                    row["closing"] = json.loads((observation / "closing.json").read_text())

    def stable_ownership(self, node, transport_count=None):
        process, observation, _ = node
        deadline = time.monotonic() + 10
        previous = None
        attempts = []
        while time.monotonic() < deadline and len(attempts) < 40:
            output = observation / "ownership-sample.json"
            output.unlink(missing_ok=True)
            (observation / "ownership-sample").touch()
            sample = self.await_file(process, output, 5)
            if not sample.get("available"):
                raise RuntimeError("Ratis ownership unavailable: " + sample.get("error_type", "unknown"))
            signature = (sample["executor_identity"], sample["reference_count"], sample["transport_count"])
            attempts.append({"sequence": sample["sequence"], "references": sample["reference_count"],
                             "transports": sample["transport_count"]})
            if signature == previous and (transport_count is None or signature[2] == transport_count):
                sample["stability_samples"] = attempts
                return sample
            previous = signature
            time.sleep(0.15)
        raise TimeoutError("Ratis ownership did not stabilize at the expected transport count")

    def ratis_ownership_sessions(self, bucket, key):
        target = self.nodes[0]
        port = target[2]["ports"]["control"]
        context = ssl.create_default_context(cafile=str(self.secrets / "pki/ca/ca.crt"))
        context.load_cert_chain(str(self.secrets / "pki/nodes/B/control.crt"),
                                str(self.secrets / "pki/nodes/B/control.key"))
        context.set_alpn_protocols(["h2"])
        result = {"target_node": "A", "certificate_peer": "B", "target_control_port": port,
                  "client_verification": {"mode": context.verify_mode.name, "check_hostname": context.check_hostname,
                                          "strict_x509": bool(context.verify_flags & ssl.VERIFY_X509_STRICT)},
                  "sessions": [], "reads_after_sessions": []}
        self.report["ratis_ownership"] = result
        for number in range(1, 5):
            row = {"number": number, "ratis_commands_sent": 0}
            result["sessions"].append(row)
            row["before"] = self.stable_ownership(target)
            if sum(server["port"] == port for server in row["before"]["servers"]) != 1:
                raise RuntimeError("diagnostic target is not exactly one observed Ratis service listener")
            with socket.create_connection(("127.0.0.1", port), timeout=5) as raw:
                with context.wrap_socket(raw, server_hostname="127.0.0.1") as session:
                    row["handshake_completed"] = True
                    row["alpn"] = session.selected_alpn_protocol()
                    row["tls_version"] = session.version()
                    row["connected"] = self.stable_ownership(target, row["before"]["transport_count"] + 1)
            row["client_socket_closed"] = session.fileno() == -1
            row["disconnected"] = self.stable_ownership(target, row["before"]["transport_count"])
        for _, _, node in self.nodes:
            destination = self.directory / (node["name"] + "-after-ownership.bin")
            metadata = json.loads(self.aws(node, "get-object", "--bucket", bucket, "--key", key, destination))
            result["reads_after_sessions"].append({"node": node["name"], "bytes": destination.stat().st_size,
                                                   "sha256": sha(destination), "metadata": metadata})
            self.admin_health(node)

    def admin_health(self, row):
        url = f"http://127.0.0.1:{row['ports']['admin']}/admin/health"
        with urllib.request.urlopen(url, timeout=10) as response:
            body = response.read(1024 * 1024)
            row["admin_health"] = {"url": url, "status": response.status, "body": json.loads(body)}

    def failed_start(self):
        process, observation, row = self.nodes[0]
        row["failed"] = self.await_file(process, observation / "failed.json")
        row["admin_port_held_by_harness"] = True

    def finish(self):
        for process, observation, row in self.nodes:
            try:
                row["exit_code"] = process.wait(timeout=15)
                row["exit_without_forced_cleanup"] = True
            except subprocess.TimeoutExpired:
                row["exit_without_forced_cleanup"] = False
                row["forced_cleanup"] = True
                row["cleanup_signal"] = "SIGTERM"
                process.terminate()
                try:
                    row["exit_code"] = process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    row["cleanup_signal"] = "SIGKILL"
                    process.kill()
                    row["exit_code"] = process.wait(timeout=5)
            row["process_alive_after_cleanup"] = process.poll() is None
            for phase in ["ready", "workload", "failed", "closing", "closed"]:
                sample = observation / (phase + ".json")
                if sample.is_file() and phase not in row:
                    row[phase] = json.loads(sample.read_text())
        for held in self.sockets:
            held.close()
        save(self.args.output, self.report)

    def run(self):
        try:
            self.prepare()
            self.start()
            if self.args.mode in {"normal", "plain", "ratis-ownership"}:
                self.workload()
            else:
                self.failed_start()
        except BaseException as failure:
            self.report["harness_failure"] = {"class": type(failure).__name__, "detail": str(failure)}
            raise
        finally:
            self.finish()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--provenance", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--profile", choices=["storage-engine", "storage-engine,cluster"], required=True)
    parser.add_argument("--mode", choices=["normal", "plain", "bind-failure", "ratis-ownership"], required=True)
    args = parser.parse_args()
    if args.mode == "bind-failure" and args.profile != "storage-engine":
        parser.error("bind-failure selects storage-engine only")
    if args.mode == "ratis-ownership" and args.profile != "storage-engine,cluster":
        parser.error("ratis-ownership selects the real three-node cluster only")
    Baseline(args).run()


if __name__ == "__main__":
    main()
