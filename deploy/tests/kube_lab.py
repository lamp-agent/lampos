"""One owned kind node. Never read a workstation's Docker, Helm or Kubernetes credentials."""
import base64
import contextlib
import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import shutil
import ssl
import subprocess
import tarfile
import tempfile
import time
from urllib.parse import urlsplit

import yaml


ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "deploy/helm/lampos"
NODE = "kindest/node:v1.32.8@sha256:abd489f042d2b644e2d033f5c2d900bc707798d075e8186cb65e3f1367a9d5a1"
METRICS = "registry.k8s.io/metrics-server/metrics-server:v0.8.0@sha256:89258156d0e9af60403eafd44da9676fd66f600c7934d468ccc17e42b199aee2"
MANIFEST_SHA = "ff64d1a13b9ac3b0635f0dd985815fb44c23eed4706c04e5db1daadf6bc0a83b"
# Manifest and image configuration digests identify the Linux amd64 child
# of each release, including daemons that report the configuration ID.
DIGESTS = {
    NODE: ("284cc1c33c7170ea6cbfda225ad20484157c9781691c74451c4aaddf88d34114",
           "05f8e4e76c1781f0fead5ae6f24800b99418756d8fe61112e5c58569ee3c1cd6"),
    METRICS: ("5dd31abb8093690d9624a53277a00d2257e7e57e6766be3f9f54cf9f54cddbc1",
              "b9e1e3849e07022817ebc1612858382f0c0b91d00e4dcd2996adc1df6ced26e9"),
}
LABEL = "io.lampos.delivery-test"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def checked_metrics(path):
    data = path.read_bytes()
    require(hashlib.sha256(data).hexdigest() == MANIFEST_SHA, "Expected the v0.8.0 components.yaml release asset")
    return list(yaml.safe_load_all(data))


def check_context(path, name, port):
    require(path.is_file() and not path.is_symlink(), "Missing private kubeconfig")
    cfg = yaml.safe_load(path.read_bytes())
    cluster, = cfg["clusters"]
    context, = cfg["contexts"]
    user, = cfg["users"]
    identity = "kind-" + name
    require({cfg["current-context"], cluster["name"], context["name"], user["name"],
             context["context"]["cluster"], context["context"]["user"]} == {identity}, "Unexpected cluster identity")
    require(set(user["user"]) == {"client-certificate-data", "client-key-data"}, "Unexpected login method")
    require(set(cluster["cluster"]) == {"server", "certificate-authority-data"}, "Unexpected API configuration")
    server = urlsplit(cluster["cluster"]["server"])
    require(server.geturl() == f"https://127.0.0.1:{port}", "API server does not match the new node")
    return cluster["cluster"], user["user"]


def probe_tls(directory, cluster, user):
    # Use only the disposable cluster's CA and short-lived client identity.
    # The temporary PEMs are private and unlinked before the first request.
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cadata=base64.b64decode(cluster["certificate-authority-data"]).decode("ascii"))
    with tempfile.NamedTemporaryFile(dir=directory) as cert, tempfile.NamedTemporaryFile(dir=directory) as key:
        for target, field in ((cert, "client-certificate-data"), (key, "client-key-data")):
            target.write(base64.b64decode(user[field]))
            target.flush()
        context.load_cert_chain(cert.name, key.name)
    return context


# kind has no node memory flag. Restrict the one docker run at creation time,
# before systemd starts, and reject unplanned networks and published ports.
DOCKER_GUARD = """#!/usr/bin/env python3
import os
import re
import subprocess
import sys
docker = os.environ['LAB_DOCKER']
name = os.environ['LAB_NAME']
args = sys.argv[1:]
if args[0] == 'run':
    ports = [a for a in args if a.startswith('--publish=')]
    if (args[1:3] != ['--name', name + '-control-plane']
        or '--net' not in args or args[args.index('--net')+1] != name
        or len(ports) != 1 or not re.fullmatch('--publish=127[.]0[.]0[.]1:[1-9][0-9]{0,4}:6443/(tcp|TCP)',ports[0])
        or args[-1] != os.environ['LAB_NODE']):
        sys.exit('Refusing an unexpected node configuration')
    args[1:1] = ['--cpus=2.5', '--memory=2560m', '--memory-swap=2560m', '--pull=never',
                 '--label=io.lampos.delivery-test=' + name]
    # A canceled kind process can leave docker run still creating its node.
    marker = os.environ['LAB_LAUNCH']
    with open(marker, 'x'):
        pass
    try:
        sys.exit(subprocess.run([docker, *args]).returncode)
    finally:
        os.unlink(marker)
elif args[0] in ('pull', 'rm') or args[:2] in (['network','rm'], ['network','create']):
    sys.exit('Refusing changes outside the preallocated lab')
os.execv(docker, [docker, *args])
"""


class Lab:
    def __init__(self, directory, cleanup, samples=None):
        self.dir = directory
        self.cleanup = cleanup
        self.samples = samples
        self.name = "lamp-" + secrets.token_hex(6)
        self.node = self.name + "-control-plane"
        self.prefix = f"local.invalid/{self.name}"
        self.config = directory / "config"
        self.home = directory / "home"
        self.home.mkdir()
        self.env = {
            "HOME": str(self.home), "PATH": os.environ["PATH"], "GOMAXPROCS": "2",
            "DOCKER_HOST": "unix:///var/run/docker.sock", "DOCKER_CONFIG": str(self.home / "docker"),
            "KUBECONFIG": str(self.config), "KIND_EXPERIMENTAL_PROVIDER": "docker",
            "KIND_EXPERIMENTAL_DOCKER_NETWORK": self.name, "XDG_CONFIG_HOME": str(self.home / ".config"),
        }
        self.verified = False

    def report(self, text):
        # Only explicit stage labels, counts and classified outcomes go to CI.
        # Subprocess output and exceptions stay separate from this stream.
        print(text, file=self.samples, flush=True)

    def cmd(self, *args, data=None, timeout=60, env=None, quiet=False, check=True):
        tool = args[0] if args[0] in ("docker", "kubectl", "helm", "go", "kind") else "local process"
        try:
            result = subprocess.run(args, input=data, cwd=ROOT, text=True, capture_output=True,
                                    timeout=timeout, env=env or self.env)
        except subprocess.TimeoutExpired:
            self.report(f"{tool} timed out")
            raise
        if check and result.returncode:
            self.report(f"{tool} exited with status {result.returncode}")
            detail = "" if quiet else ": " + result.stderr[-1200:]
            raise RuntimeError(f"{args[0]} {args[1]} failed{detail}")
        return result.stdout.strip()

    def image(self, source, alias):
        self.reserve(alias)
        expected = {source.rsplit("@", 1)[1], *("sha256:" + d for d in DIGESTS[source])}
        for candidate in (source, *sorted(expected)):
            raw = self.cmd("docker", "image", "inspect", candidate, check=False)
            if raw and raw != "[]":
                image, = json.loads(raw)
                require(image["Id"] in expected and image["Architecture"] == "amd64"
                        and image["Os"] == "linux", "Unexpected image identity")
                self.cmd("docker", "tag", image["Id"], alias)
                self.cleanup.callback(self.cmd, "docker", "image", "rm", alias)
                return
        raise RuntimeError("Preload the pinned Linux amd64 image " + source)

    def reserve(self, alias):
        matches = self.cmd("docker", "image", "ls", "--quiet", "--filter", "reference=" + alias)
        require(not matches, "Refusing to replace a pre-existing tag")

    def build(self):
        # Build from this checkout only. No Docker build context, registry,
        # source tree, local account files or private keys enter an image.
        require(Path("/var/run/docker.sock").is_socket(), "A local Linux Docker daemon is required")
        require(self.cmd("kind", "version").startswith("kind v0.30.0 "), "Use kind v0.30.0")
        for ref, tag in ((NODE, self.prefix + "/node:v1.32.8"), (METRICS, self.prefix + "/metrics:v0.8.0")):
            self.image(ref, tag)
        cache = json.loads(self.cmd("go", "env", "-json", "GOCACHE", "GOMODCACHE", env={
            "PATH": self.env["PATH"], "HOME": os.environ["HOME"], "GOENV": "off", "GOTOOLCHAIN": "local",
        }))
        build = dict(self.env, **cache, CGO_ENABLED="0", GOPROXY="off", GOTOOLCHAIN="local", GOMEMLIMIT="900MiB")
        for path, image in (("./deploy/identity", None), ("./cmd/lampd", "lampos"), ("./cmd/lamp-app", "lampos-app")):
            binary = self.dir / "service"
            self.cmd("go", "build", "-p=1", "-mod=readonly", "-buildvcs=false", "-ldflags=-s -w",
                     "-o", binary, path, env=build, timeout=420)
            if image is None:
                self.cmd(binary, "-out", self.dir / "keys")
                continue
            archive = self.dir / "image.tar"
            with tarfile.open(archive, "w") as tar:
                info = tar.gettarinfo(str(binary), arcname="app/service")
                info.mode = 0o755
                with binary.open("rb") as executable:
                    tar.addfile(info, executable)
            alias = self.prefix + "/" + image + ":lab"
            self.reserve(alias)
            self.cmd("docker", "image", "import", "-c", 'ENTRYPOINT ["/app/service"]', "-c", "WORKDIR /app",
                     "-c", "USER 10001:10001", archive, alias)
            self.cleanup.callback(self.cmd, "docker", "image", "rm", alias)

    def remove_node(self):
        # A first empty docker ps during SIGTERM can precede registration.
        # Leave the bridge and tags in place until the launcher has settled.
        deadline = time.monotonic() + 120
        while (self.dir / "launching").exists():
            require(time.monotonic() < deadline, "Node creation still pending for " + self.name)
            time.sleep(.25)
        ids = self.cmd("docker", "ps", "-aq", "--no-trunc", "--filter", f"label={LABEL}={self.name}").split()
        for node_id in ids:
            item, = json.loads(self.cmd("docker", "inspect", node_id))
            require(item["Name"] == "/" + self.node and item["Config"]["Labels"].get(
                "io.x-k8s.kind.cluster") == self.name, "Refusing to remove a different container")
            self.cmd("docker", "rm", "-fv", node_id)

    def start(self):
        require(not self.config.exists(), "Refusing to replace a kubeconfig")
        require(not self.cmd("docker", "ps", "-aq", "--filter", f"label=io.x-k8s.kind.cluster={self.name}"),
                "Refusing to join a pre-existing cluster")
        # Docker --internal omits the default route that kind needs during
        # bootstrap. Use a dedicated bridge with no outbound masquerade and
        # pin all host bindings, including the API, to loopback.
        network = self.cmd("docker", "network", "create", "--driver", "bridge",
                           "--opt", "com.docker.network.bridge.enable_ip_masquerade=false",
                           "--opt", "com.docker.network.bridge.host_binding_ipv4=127.0.0.1",
                           "--label", f"{LABEL}={self.name}", self.name)
        self.cleanup.callback(self.cmd, "docker", "network", "rm", network)
        self.cleanup.callback(self.remove_node)
        node_image = self.prefix + "/node:v1.32.8"
        settings = {"kind": "Cluster", "apiVersion": "kind.x-k8s.io/v1alpha4",
                    "networking": {"apiServerAddress": "127.0.0.1"},
                    "nodes": [{"role": "control-plane", "image": node_image}]}
        tools = self.dir / "tools"
        tools.mkdir()
        guard = tools / "docker"
        guard.write_text(DOCKER_GUARD, encoding="utf-8")
        guard.chmod(0o700)
        env = dict(self.env, LAB_NAME=self.name, LAB_DOCKER=shutil.which("docker"), LAB_NODE=node_image,
                   LAB_LAUNCH=str(self.dir / "launching"),
                   PATH=str(tools) + os.pathsep + self.env["PATH"])
        self.cmd("kind", "create", "cluster", "--name", self.name, "--kubeconfig", self.config,
                 "--config", "-", "--retain", "--wait", "120s", data=json.dumps(settings), timeout=240, env=env)
        info, = json.loads(self.cmd("docker", "inspect", self.node))
        host, net = info["HostConfig"], info["NetworkSettings"]
        require(info["Config"]["Labels"].get(LABEL) == self.name and host["NanoCpus"] == 2500000000
                and host["Memory"] == host["MemorySwap"] == (2560 << 20), "Missing ownership or resource limits")
        bridge, = json.loads(self.cmd("docker", "network", "inspect", network))
        require(set(net["Networks"]) == {self.name} and net["Networks"][self.name]["NetworkID"] == network
                and set(bridge["Containers"]) == {info["Id"]} and bridge["Labels"][LABEL] == self.name,
                "Unexpected Docker network or peer")
        require(set(host["PortBindings"]) == {"6443/tcp"}, "Unexpected published ports")
        binding, = net["Ports"]["6443/tcp"]
        require(binding["HostIp"] == "127.0.0.1", "API not on loopback")
        self.port = int(binding["HostPort"])
        self.tls = probe_tls(self.dir, *check_context(self.config, self.name, self.port))
        self.verified = True
        node, = self.get("nodes")["items"]
        require(node["metadata"]["name"] == self.node, "Unexpected Kubernetes node")
        self.cmd("kind", "load", "docker-image", "--name", self.name, self.prefix + "/metrics:v0.8.0",
                 self.prefix + "/lampos:lab", self.prefix + "/lampos-app:lab", timeout=240)

    def kube(self, *args, **kwargs):
        require(self.verified, "No verified local node")
        return self.cmd("kubectl", "--kubeconfig", self.config, "--context", "kind-" + self.name,
                        "--namespace", self.name, *args, **kwargs)

    def api_connection(self):
        require(self.verified, "No verified local node")
        return http.client.HTTPSConnection("127.0.0.1", self.port, timeout=8, context=self.tls)

    def probe(self, route):
        with contextlib.closing(self.api_connection()) as conn:
            conn.request("GET", route)
            response = conn.getresponse()
            return response.status, response.read(65536)

    def get(self, *objects):
        return json.loads(self.kube("get", *objects, "-o", "json"))

    def helm(self, command, *args, **kwargs):
        require(self.verified, "No verified local node")
        return self.cmd("helm", command, "--kubeconfig", self.config, "--kube-context", "kind-" + self.name,
                        "--namespace", self.name, *args, timeout=200, **kwargs)


@contextlib.contextmanager
def cluster(samples=None):
    with tempfile.TemporaryDirectory(prefix="lampos-kind-") as base, contextlib.ExitStack() as cleanup:
        lab = Lab(Path(base), cleanup, samples)
        lab.report("Build the Gateway and App images" if samples else "Building local images for " + lab.name)
        lab.build()
        lab.report("Start the private node and import local images")
        lab.start()
        yield lab
