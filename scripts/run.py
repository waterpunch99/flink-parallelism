"""Run one isolated benchmark and save its raw measurements."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import time
from urllib.parse import urlencode
from urllib.request import urlopen

import environment as env_probe

ROOT = Path(__file__).resolve().parents[1]
SERVICES = ("jm", "tm", "kafka", "client")
SAMPLE = 5
SHORT_TIMEOUT = 300
DRAIN = 90
JAVA = ["java", "-XX:ActiveProcessorCount=2", "-Xmx384m", "-cp", "/app/benchmark.jar"]
LOCK_ROOT = ROOT / "runs"
PREFLIGHT_EXPERIMENT = "preflight"
VERIFICATION_EXPERIMENT = "verification"
# Map labels in archived commands and manifests to their current names.
ARCHIVED_EXPERIMENTS = {"M1": PREFLIGHT_EXPERIMENT, "M6": VERIFICATION_EXPERIMENT}
RESOURCE_START_FAILURE = "Startup resource thresholds failed for VM memory, Windows memory or disk"
METRIC_SUFFIXES = (
    "busyTimeMsPerSecond", "idleTimeMsPerSecond", "backPressuredTimeMsPerSecond", "numRecordsIn",
    "numRecordsOut", "numBytesInLocal", "numBytesInRemote", "rawApplied", "deferredApplied", "lateDropped",
    "activeKeyWindows", "currentInputWatermark", "currentOutputWatermark", "pendingRecords",
    "commitsSucceeded", "commitsFailed", "record-error-total", "record-retry-total", "metricSnapshotMs"
)


class Abort(RuntimeError):
    pass


class Invalid(RuntimeError):
    pass


def now_ms():
    return time.time_ns() // 1_000_000


def sha(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def save(path, value):
    with path.open("x") as out:
        json.dump(value, out, indent=2, allow_nan=False)
        out.write("\n")


def signal_file(path, value):
    temporary = path.with_suffix(".tmp")
    with temporary.open("x") as out:
        out.write(value)
    temporary.rename(path)


def command(args, *, timeout=15, env=None):
    return subprocess.run(args, cwd=ROOT, env=env, check=True,
                          capture_output=True, text=True, timeout=timeout).stdout


def code_hash():
    files = [ROOT / "pom.xml", ROOT / "compose.yaml"]
    for folder, pattern in (("scripts", "*.py"), ("scripts", "*.sh"), ("src", "*.java")):
        files.extend((ROOT / folder).rglob(pattern))
    return {str(path.relative_to(ROOT)): sha(path) for path in sorted(files)}


def checked_sample(function):
    try:
        return function()
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        return {"error": str(error)}


class Run:
    def __init__(self, args):
        self.args = args
        self.id = datetime.now(timezone.utc).strftime("%Y%m%dt%H%M%Sz").lower() + "-" + secrets.token_hex(3)
        self.directory = LOCK_ROOT / args.phase / self.id
        self.project = "flink-bench-" + self.id
        self.raw = self.directory / "raw"
        self.raw.mkdir(parents=True, exist_ok=False)
        self.raw.chmod(0o777)
        checkpoints = self.directory / "checkpoints"
        checkpoints.mkdir()
        checkpoints.chmod(0o777)
        self.environment = os.environ | dict(BENCH_DIR=str(self.directory), TM_CPU=str(args.cpu),
                                             BENCH_UID=str(os.getuid()), BENCH_GID=str(os.getgid()))
        self.lifecycle = time.monotonic()
        self.deadline = self.lifecycle + (600 if args.phase == "confirmation" else SHORT_TIMEOUT) - 25
        self.manifest = dict(run_id=self.id, project=self.project, config=vars(args),
                             benchmark_state="ABORTED", started_ms=now_ms(), command=list(os.sys.argv),
                             count=args.rate * (args.warm + args.measure + args.tail),
                             sample_interval_seconds=SAMPLE, files={"raw": "raw", "derived": "derived"})
        self.log_path = self.raw / "runner.log"
        self.started_stack = False
        self.client = None
        self.job_id = None
        self.catalogs = {}
        self.subtasks = {}
        self.clock_candidates = []
        self.clock_endpoint = None
        self.resource_warnings = 0

    def log(self, message):
        with self.log_path.open("a") as out:
            print(now_ms(), message, file=out)
        print(f"{self.id} {message}", flush=True)

    def compose(self, *args, timeout=15):
        return command(["docker", "compose", "-p", self.project, *args],
                       timeout=timeout, env=self.environment)

    def exec_args(self, service, *args):
        return ["docker", "compose", "-p", self.project, "exec", "-T", service, *args]

    def in_service(self, service, *args, timeout=15):
        return command(self.exec_args(service, *args), timeout=timeout, env=self.environment)

    def rest(self, path):
        with urlopen(self.url + path, timeout=3) as response:
            return json.load(response)

    def waiting(self, function, timeout, label):
        deadline = min(self.deadline, time.monotonic() + timeout)
        while time.monotonic() < deadline:
            try:
                value = function()
                if value:
                    return value
            except OSError:
                pass
            time.sleep(.25)
        raise Abort(f"Timed out waiting for {label}")

    def preflight(self):
        vm = env_probe.vm(ROOT)
        windows = env_probe.windows()
        engine = json.loads(command(["docker", "info", "--format", "{{json .}}"]))
        if (engine["Architecture"] != "x86_64" or engine["CgroupVersion"] != "2"
                or engine["MemTotal"] != vm["memory"]["MemTotal"] or engine["NCPU"] < 12):
            raise Abort("Docker environment differs from the benchmark host configuration")
        if (vm["memory"]["MemAvailable"] < 7.75 * env_probe.GIB or windows["available"] < 4 * env_probe.GIB
                or min(vm["disk_free"], windows["disk_free"]) < 30 * env_probe.GIB):
            raise Abort(RESOURCE_START_FAILURE)
        expected_disk = self.manifest["count"] * (self.args.payload + 96) * 2 + 256 * 1024 ** 2
        if expected_disk >= 3 * env_probe.GIB:
            raise Abort("Conservative Kafka input/output estimate exceeds 3 GiB")
        project_kib = int(command(["du", "-sk", "--exclude=.git", str(ROOT)]).split()[0])
        if project_kib * 1024 + expected_disk >= 18 * env_probe.GIB:
            raise Abort("Project storage threshold exceeded")
        jars = ROOT / "target"
        if not (jars / "benchmark.jar").is_file():
            raise Abort("Build target/benchmark.jar first")
        self.manifest.update(
            code_commit=command(["git", "rev-parse", "HEAD"]).strip(),
            git_status=command(["git", "status", "--porcelain"]).splitlines(),
            source_sha256=code_hash(), jar_sha256=sha(jars / "benchmark.jar"),
            preflight=dict(vm=vm, windows=windows, estimated_kafka_bytes=expected_disk,
                           project_kib=project_kib, engine={key: engine[key] for key in
                           ("ServerVersion", "NCPU", "MemTotal", "Architecture", "CgroupVersion", "Driver")},
                           other_containers=command(["docker", "ps", "--format", "{{.Names}} {{.Image}}"]).splitlines()))
        self.save_text("dependencies.txt", (jars / "dependencies.txt").read_text())

    def save_text(self, name, value):
        with (self.raw / name).open("x") as out:
            out.write(value)

    def start_stack(self):
        rendered = self.compose("config")
        self.save_text("compose.yaml", rendered)
        self.manifest["compose_sha256"] = sha(self.raw / "compose.yaml")
        self.started_stack = True
        self.compose("up", "-d", "--pull", "never", timeout=35)
        ids = self.compose("ps", "-q").split()
        inspect = json.loads(command(["docker", "inspect", *ids]))
        containers = {}
        for item in inspect:
            name = item["Config"]["Labels"]["com.docker.compose.service"]
            limits = item["HostConfig"]
            containers[name] = dict(id=item["Id"], image_id=item["Image"], image=item["Config"]["Image"],
                                    nano_cpus=limits["NanoCpus"], memory=limits["Memory"],
                                    memory_swap=limits["MemorySwap"], pids=limits["PidsLimit"])
        if set(containers) != set(SERVICES):
            raise Abort("Expected four running services")
        self.manifest["containers"] = containers
        port = self.compose("port", "jm", "8081").strip()
        self.url = "http://" + port
        self.waiting(self.ready_overview, 35, "JM and eight slots")
        with ThreadPoolExecutor(max_workers=4) as pool:
            versions = zip(SERVICES, pool.map(self.version, SERVICES))
            self.save_text("java-versions.txt", "".join(service + "\n" + version for service, version in versions))
        self.save_text("initial-offsets.txt", self.in_service("client", *JAVA, "bench.Driver", "prepare",
                                                             self.id, timeout=32))
        self.log("Docker services and empty Kafka topics ready")

    def ready_overview(self):
        overview = self.rest("/overview")
        if overview["taskmanagers"] == 1 and overview["slots-total"] == 8:
            save(self.raw / "overview.json", overview)
            return overview
        return None

    def version(self, service):
        result = subprocess.run(self.exec_args(service, "java", "-version"), cwd=ROOT, env=self.environment,
                                check=True, capture_output=True, text=True, timeout=8)
        return result.stdout + result.stderr

    def start_job(self, executor):
        args = self.args
        if args.mode == "producer":
            return
        submit_args = [self.id, args.mode, self.manifest["count"], args.source_p,
                       args.keyed_p, args.sink_p, args.rounds, args.latency_sample]
        if args.key_audit or args.variant:
            submit_args.append(args.keys if args.key_audit else 0)
        if args.variant:
            submit_args.append(args.variant)
        if getattr(self, "fixture_stops", None):
            submit_args.append(",".join(map(str, self.fixture_stops)))
        result = self.in_service("jm", "/opt/flink/bin/flink", "run", "-d", "-c", "bench.Job",
                                 "/app/benchmark.jar", *map(str, submit_args), timeout=35)
        self.save_text("submission.log", result)
        self.job_id = re.search(r"JobID ([0-9a-f]{32})", result)[1]
        self.manifest["job_id"] = self.job_id

        def ready():
            job = self.rest("/jobs/" + self.job_id)
            if job["state"] in ("FAILED", "CANCELED"):
                raise Invalid(f"Flink job entered {job['state']} before input")
            return job if job["state"] == "RUNNING" and all(
                vertex["status"] == "RUNNING" for vertex in job["vertices"]) else None

        job = self.waiting(ready, 25, "all job vertices")
        save(self.raw / "job.json", job)
        save(self.raw / "job-config.json", self.rest(f"/jobs/{self.job_id}/config"))
        save(self.raw / "checkpoint-config.json", self.rest(f"/jobs/{self.job_id}/checkpoints/config"))
        tms = self.rest("/taskmanagers")["taskmanagers"]
        self.tm_id = tms[0]["id"]
        save(self.raw / "taskmanagers.json", tms)
        futures = {v["id"]: executor.submit(self.rest, f"/jobs/{self.job_id}/vertices/{v['id']}")
                   for v in job["vertices"]}
        save(self.raw / "placement.json", [future.result() for future in futures.values()])
        for vertex in job["vertices"]:
            name = vertex["name"]
            for subtask in range(vertex["parallelism"]):
                path = f"/jobs/{self.job_id}/vertices/{vertex['id']}/subtasks/{subtask}/metrics"
                self.subtasks[path] = dict(vertex=name, vertex_id=vertex["id"], subtask=subtask)
                if name in ("keyed-window", "relay", "salted-partial", "local-partial"):
                    self.clock_candidates.append(path + "?" + urlencode({"get": name + ".metricSnapshotMs"}))
        self.log(f"Flink job {self.job_id} running")

    def start_client(self):
        args = self.args
        client_args = [self.id, args.mode, args.rate, args.warm, args.measure, args.tail,
                       args.seed, args.keys, args.hot, args.payload]
        if args.key_audit:
            client_args.append("true")
        with (self.raw / "client.log").open("x") as out:
            self.client = subprocess.Popen(self.exec_args("client", *JAVA, "bench.Driver", "run",
                                           *map(str, client_args)), cwd=ROOT, env=self.environment,
                                           stdout=out, stderr=subprocess.STDOUT)

        def ready():
            if self.client.poll() is not None:
                raise Invalid(f"Kafka driver exited before READY ({self.client.returncode})")
            return (self.directory / "client.ready").exists()

        self.waiting(ready, 15, "Kafka driver")

    def metric_read(self, endpoint):
        scope = self.subtasks.get(endpoint, {})
        wanted = self.catalogs.get(endpoint)
        catalog = None
        if wanted is None or (scope.get("vertex") == "kafka-source" and
                              not any("currentOffset" in key for key in wanted)):
            catalog = [item["id"] for item in self.rest(endpoint)]
            wanted = [key for key in catalog if key.endswith(METRIC_SUFFIXES) or
                      any(word in key for word in ("currentOffset", "committedOffset", "Status.JVM"))]
            self.catalogs[endpoint] = wanted
        values = {}
        if wanted:
            path = endpoint + "?" + urlencode({"get": ",".join(wanted)})
            values = {item["id"]: item["value"] for item in self.rest(path)}
        return scope | dict(values=values, wall_ms=now_ms(), catalog=catalog)

    def cgroup(self, service):
        return env_probe.cgroup(self.in_service(service, "sh", "-ec", env_probe.CGROUP, timeout=6))

    def refresh_metrics(self, wall):
        cutoff = time.monotonic() + 2.4
        while time.monotonic() < cutoff:
            try:
                for endpoint in (self.clock_endpoint,) if self.clock_endpoint else self.clock_candidates:
                    values = self.rest(endpoint)
                    if values:
                        self.clock_endpoint = endpoint
                        if int(values[0]["value"]) >= wall - 950:
                            return int(values[0]["value"])
                        break
            except OSError:
                return None
            time.sleep(.09)
        return None

    def collect(self, executor, sample_file):
        sample = dict(wall_ms=now_ms(), mono_ns=time.monotonic_ns())
        operations = {"windows": env_probe.windows} | {
            service: (lambda name=service: self.cgroup(name)) for service in SERVICES}
        futures = {key: executor.submit(checked_sample, function) for key, function in operations.items()}
        if self.job_id:
            base = "/jobs/" + self.job_id
            futures["job"] = executor.submit(checked_sample, lambda: self.rest(base))
            futures["checkpoints"] = executor.submit(checked_sample, lambda: self.rest(base + "/checkpoints"))
            sample["metric_snapshot_ms"] = self.refresh_metrics(sample["wall_ms"])
            for endpoint in [*self.subtasks, f"/taskmanagers/{self.tm_id}/metrics"]:
                futures[endpoint] = executor.submit(checked_sample, lambda path=endpoint: self.metric_read(path))
        sample.update({key: future.result() for key, future in futures.items()})
        sample["vm"] = env_probe.vm(ROOT)
        sample["end_wall_ms"] = now_ms()
        sample_file.write(json.dumps(sample) + "\n")
        sample_file.flush()
        self.safety(sample)
        return sample

    def safety(self, sample):
        vm, windows, kafka = sample["vm"], sample["windows"], sample["kafka"]
        memory = vm["memory"]["MemAvailable"] >= env_probe.GIB
        windows_ok = windows.get("available", 0) >= 2 * env_probe.GIB
        previous_swap = getattr(self, "swap_out", vm["swap_out_pages"])
        self.swap_out = vm["swap_out_pages"]
        self.resource_warnings = self.resource_warnings + 1 if (
            not memory or not windows_ok or self.swap_out > previous_swap) else 0
        if self.resource_warnings >= 3:
            raise Abort("15 s of VM/Windows pressure, failed Windows observation or swap-out")
        for service in SERVICES:
            group = sample[service]
            if "memory.events" in group and env_probe.fields(group["memory.events"])["oom_kill"]:
                raise Abort(f"Detected OOM kill in {service}")
        sizes = [vm["disk_free"], windows.get("disk_free", vm["disk_free"]),
                 int(kafka.get("disk_kib_free", vm["disk_free"] // 1024)) * 1024]
        if min(sizes) < 15 * env_probe.GIB or int(kafka.get("kafka_disk_kib", "0")) * 1024 >= 3 * env_probe.GIB:
            raise Abort("Disk safety limit")

    def measure(self, executor):
        startup = {key: future.result() for key, future in {
            service: executor.submit(self.cgroup, service) for service in SERVICES}.items()}
        startup["windows"] = env_probe.windows()
        startup["vm"] = env_probe.vm(ROOT)
        self.safety(startup)
        tm = startup["tm"]
        quota, period = map(int, tm["cpu.max"].rstrip(";").split())
        if quota != self.args.cpu * period or int(tm["memory.max"].rstrip(";")) != 3 * env_probe.GIB:
            raise Invalid("TM cgroup limits differ from the requested CPU/memory")
        if int(startup["kafka"]["disk_kib_free"]) * 1024 < 30 * env_probe.GIB:
            raise Abort("Docker filesystem failed start threshold")
        save(self.raw / "startup-resources.json", startup)
        start = now_ms() + 2200
        args = self.args
        warm_until = start + args.warm * 1000
        measure_until = warm_until + args.measure * 1000
        tail_until = measure_until + args.tail * 1000
        self.manifest["phases_ms"] = dict(start=start, warm_until=warm_until, measure_until=measure_until,
                                          tail_until=tail_until, epoch=start // 5000 * 5000)
        if (tail_until - now_ms()) / 1000 >= self.deadline - time.monotonic():
            raise Abort("Publication would exceed run deadline")
        signal_file(self.directory / "start", str(start) + "\n")
        self.log(f"Publication scheduled at {start}, rate={args.rate} events/s")
        first = start
        next_sample = first
        boundaries = sorted({warm_until, measure_until, tail_until})
        with (self.raw / "samples.jsonl").open("x") as samples:
            while time.monotonic() < self.deadline:
                current = now_ms()
                if current >= min(next_sample, boundaries[0] if boundaries else next_sample):
                    sample = self.collect(executor, samples)
                    if current >= next_sample:
                        next_sample = first + (max(0, current - first) // (SAMPLE * 1000) + 1) * SAMPLE * 1000
                    while boundaries and boundaries[0] <= current:
                        boundaries.pop(0)
                    state = sample.get("job", {}).get("state")
                    if state in ("FAILED", "CANCELED"):
                        self.manifest["job_failed_ms"] = current
                        raise Invalid(f"Flink job entered {state} after start; see job exceptions")
                    if state == "FINISHED":
                        if current < tail_until - 1000:
                            raise Invalid("Flink completed before publication ended")
                        if not (self.directory / "finish").exists():
                            signal_file(self.directory / "finish", "finish\n")
                code = self.client.poll()
                if code is not None:
                    if code:
                        raise Invalid(f"Kafka driver exited {code}")
                    if self.job_id:
                        self.save_final_rest()
                    self.log("ACK offsets, terminal drain and observer completed")
                    return
                if current >= tail_until + DRAIN * 1000:
                    raise Abort("Exceeded 90 s drain limit")
                time.sleep(.15)
        raise Abort("Exceeded run timeout")

    def save_final_rest(self):
        base = "/jobs/" + self.job_id
        for name, path in (("final-job.json", base), ("final-checkpoints.json", base + "/checkpoints"),
                           ("final-exceptions.json", base + "/exceptions")):
            save(self.raw / name, self.rest(path))
        checkpoint = json.loads((self.raw / "final-checkpoints.json").read_text())
        latest = checkpoint.get("latest", {}).get("completed")
        if latest:
            save(self.raw / "checkpoint-latest-detail.json", self.rest(f"{base}/checkpoints/details/{latest['id']}"))

    def verify(self):
        args = self.args
        if args.mode == "aggregate":
            oracle_args = [self.manifest["count"], args.seed, self.manifest["phases_ms"]["epoch"],
                           args.rate, args.keys, args.hot, args.rounds]
            expected = self.in_service("client", *JAVA, "bench.Reference", *map(str, oracle_args), timeout=18)
            self.save_text("expected.csv", expected)

    def finish(self):
        cleanup = {}
        if self.started_stack:
            if self.client is not None and self.client.poll() is None:
                if not (self.directory / "abort").exists():
                    signal_file(self.directory / "abort", "abort\n")
                try:
                    self.client.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    self.client.terminate()
            if self.job_id and not (self.raw / "final-job.json").exists():
                base = "/jobs/" + self.job_id
                for name, path in (("failure-job.json", base), ("failure-exceptions.json", base + "/exceptions"),
                                   ("failure-checkpoints.json", base + "/checkpoints")):
                    try:
                        save(self.raw / name, self.rest(path))
                    except OSError as error:
                        cleanup[name] = str(error)
                try:
                    self.save_text("cancel.log", self.in_service("jm", "/opt/flink/bin/flink", "cancel",
                                                                  self.job_id, timeout=6))
                except subprocess.SubprocessError as error:
                    cleanup["cancel"] = str(error)
            try:
                self.save_text("compose.log", self.compose("logs", "--no-color", timeout=6))
            except subprocess.SubprocessError as error:
                cleanup["logs"] = str(error)
            try:
                self.save_text("checkpoint-cleanup.log", self.in_service(
                    "jm", "find", "/bench/checkpoints", "-mindepth", "1", "-delete", timeout=6))
            except subprocess.SubprocessError as error:
                if any((self.directory / "checkpoints").iterdir()):
                    cleanup["checkpoints"] = str(error)
            try:
                self.save_text("down.log", self.compose("down", "--volumes", "--timeout", "2", timeout=15))
                remaining = command(["docker", "ps", "-aq", "--filter",
                                     f"label=com.docker.compose.project={self.project}"]).strip()
                if remaining:
                    cleanup["remaining_containers"] = remaining
                volumes = command(["docker", "volume", "ls", "-q", "--filter",
                                   f"label=com.docker.compose.project={self.project}"]).strip()
                if volumes:
                    cleanup["remaining_volumes"] = volumes
                networks = command(["docker", "network", "ls", "-q", "--filter",
                                    f"label=com.docker.compose.project={self.project}"]).strip()
                if networks:
                    cleanup["remaining_networks"] = networks
            except subprocess.SubprocessError as error:
                cleanup["down"] = str(error)
        self.manifest["cleanup"] = cleanup
        self.manifest["ended_ms"] = now_ms()
        self.manifest["elapsed_s"] = round(time.monotonic() - self.lifecycle, 2)
        self.manifest["raw_sha256"] = {path.name: sha(path) for path in sorted(self.raw.iterdir()) if path.is_file()}
        save(self.directory / "manifest.json", self.manifest)

    def execute(self):
        from analyze import analyze
        self.log(f"begin phase={self.args.phase} scenario={self.args.scenario}")
        try:
            self.preflight()
            self.start_stack()
            with ThreadPoolExecutor(max_workers=10) as executor:
                self.start_job(executor)
                self.start_client()
                self.measure(executor)
            self.verify()
            summary = analyze(self.directory, self.manifest)
            self.manifest["benchmark_state"] = summary["status"]
            self.manifest["reasons"] = summary["reasons"]
            self.log(f"analysis {summary['status']} {summary['reasons']}")
        except Exception as error:
            self.manifest["benchmark_state"] = "INVALID" if isinstance(error, Invalid) else "ABORTED"
            self.manifest["reasons"] = [f"{type(error).__name__}: {error}"]
            if isinstance(error, subprocess.CalledProcessError):
                self.save_text("command-error.log", (error.stdout or "") + (error.stderr or ""))
            self.log(f"{self.manifest['benchmark_state']} {error}")
        finally:
            self.finish()
        return int(not self.manifest["benchmark_state"].startswith("VALID") or bool(self.manifest["cleanup"]))


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--phase", choices=["smoke", "pilot", "exploration", "confirmation"], required=True)
    parser.add_argument("--scenario", required=True)
    parser.add_argument("--experiment", default=PREFLIGHT_EXPERIMENT)
    parser.add_argument("--mode", choices=["aggregate", "relay", "producer"], default="aggregate")
    parser.add_argument("--key-audit", action="store_true", help="Record producer ACK and keyed input histograms")
    parser.add_argument("--variant", choices=list("ABCD"))
    parser.add_argument("--cpu", type=int, choices=[1, 2, 4], default=2)
    for field in ("source-p", "keyed-p", "sink-p"):
        parser.add_argument("--" + field, type=int, choices=range(1, 9), default=4)
    for field, default in dict(rate=500, warm=30, measure=90, tail=5, seed=41, keys=1024,
                               hot=0, payload=128, rounds=65536, latency_sample=1024).items():
        parser.add_argument("--" + field.replace("_", "-"), type=int, default=default)
    args = parser.parse_args()
    args.experiment = ARCHIVED_EXPERIMENTS.get(args.experiment, args.experiment)
    sample = args.latency_sample
    if args.key_audit and args.mode != "aggregate":
        parser.error("Key auditing requires aggregate mode")
    if (not 1 <= args.rate <= 100_000 or args.warm < 5 or args.measure < 10 or args.tail < 3
            or not 2 <= args.keys <= 16384
            or not 0 <= args.hot <= 1_000_000 or not 41 <= args.payload <= 4096
            or not 0 <= args.rounds <= 262144 or sample < 1 or sample & (sample - 1)):
        parser.error("Input, duration, workload or sampling configuration outside supported limits")
    if args.phase == "confirmation":
        if args.experiment == PREFLIGHT_EXPERIMENT or (args.warm, args.measure, args.tail) != (90, 300, 10):
            parser.error("Confirmation requires an experiment label and 90/300/10 s phases")
    elif args.warm + args.measure + args.tail > 155:
        parser.error("Short run publication exceeds 155 s")
    return args


def main():
    args = arguments()
    LOCK_ROOT.mkdir(exist_ok=True)
    signal.signal(signal.SIGTERM, lambda *_: raise_abort())
    signal.signal(signal.SIGINT, lambda *_: raise_abort())
    with (LOCK_ROOT / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        runs = list(LOCK_ROOT.glob("smoke/*/raw/samples.jsonl")) + list(LOCK_ROOT.glob("pilot/*/raw/samples.jsonl"))
        if args.phase in ("smoke", "pilot") and len(runs) >= 10:
            raise SystemExit("The limit of ten smoke and pilot runs has been reached")
        return Run(args).execute()


def raise_abort():
    raise Abort("Received termination signal")


if __name__ == "__main__":
    raise SystemExit(main())
