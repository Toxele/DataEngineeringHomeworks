import argparse
import csv
import json
import shutil
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent


class Laboratory:
    def __init__(self):
        for directory in ("artifacts", "logs", "results"):
            (ROOT / directory).mkdir(exist_ok=True)

    def compose(self, *arguments, check=True):
        command = [
            "docker",
            "compose",
            "--env-file",
            str(ROOT / ".env"),
            "-f",
            str(ROOT / "compose.yaml"),
            *arguments,
        ]
        result = subprocess.run(
            command, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace"
        )
        record = {
            "time": datetime.now(timezone.utc).isoformat(),
            "command": command,
            "returncode": result.returncode,
            "stdout": result.stdout,
            "stderr": result.stderr,
        }

        with (ROOT / "artifacts/commands.jsonl").open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=False) + "\n")

        if check and result.returncode:
            raise RuntimeError(f"Command failed: {arguments}\n{result.stderr[-2000:]}")

        return result

    def tools(self, service):
        return self.compose("run", "--rm", "tools", service)

    @staticmethod
    def wait(predicate, timeout=180):
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            result = predicate()

            if result:
                return result

            time.sleep(1)

        raise TimeoutError("Expected pipeline state was not reached")

    def progress(self):
        path = ROOT / "artifacts/progress.json"

        if not path.exists():
            return {}

        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, PermissionError):
            return {}

    def group(self, label):
        result = self.compose(
            "exec",
            "-T",
            "kafka",
            "kafka-consumer-groups",
            "--bootstrap-server",
            "kafka:9092",
            "--describe",
            "--group",
            "hw7-decision",
        )
        text = result.stdout + result.stderr
        (ROOT / "artifacts" / f"group-{label}.txt").write_text(text, encoding="utf-8")
        path = ROOT / "results/group-lag.csv"
        exists = path.exists()
        committed = None

        with path.open("a", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(
                stream,
                fieldnames=["stage", "group", "topic", "partition", "committed", "log_end", "lag"],
            )

            if not exists:
                writer.writeheader()

            for line in result.stdout.splitlines():
                fields = line.split()

                if len(fields) >= 6 and fields[0] == "hw7-decision":
                    writer.writerow(dict(zip(writer.fieldnames, [label, *fields[:6]], strict=True)))
                    committed = int(fields[3])

        if committed is None:
            raise RuntimeError("Kafka group offset was not present in the CLI output")

        return committed

    def prepare(self):
        storage = ROOT / "artifacts/storage"

        if not storage.exists():
            backups = list((ROOT / "artifacts/s3-seed").glob("pvc-*"))

            if len(backups) != 1:
                raise FileNotFoundError("The HW6 RustFS data copy is missing in artifacts/storage")

            shutil.copytree(backups[0], storage)

        source = ROOT.parent / "hw-6/.env"
        environment = dict(
            line.split("=", 1)
            for line in source.read_text(encoding="utf-8").splitlines()
            if "=" in line
        )
        environment["S3_ENDPOINT"] = "http://storage:9000"
        (ROOT / ".env").write_text(
            "\n".join(f"{key}={value}" for key, value in environment.items()) + "\n",
            encoding="utf-8",
        )
        self.compose("build", "tools")
        self.compose(
            "run",
            "--rm",
            "--user",
            "0:0",
            "--entrypoint",
            "chown",
            "storage",
            "-R",
            "10001:10001",
            "/data",
        )
        self.compose("up", "-d", "storage", "kafka", "backend")
        self.wait(
            lambda: (
                '"Health":"healthy"'
                in self.compose("ps", "--format", "json", "kafka").stdout.replace(" ", "")
            ),
            timeout=180,
        )
        self.tools("topics")
        self.tools("prepare")

    def experiment(self):
        self.compose("run", "--rm", "producer")
        self.compose("up", "-d", "sink", "monitor", "decision")
        self.wait(lambda: self.progress().get("decision_committed", 0) >= 75, timeout=300)
        self.compose("kill", "-s", "SIGKILL", "decision")
        stopped_at = time.monotonic()
        stop_wall_time = datetime.now(timezone.utc).isoformat()
        committed = self.group("stopped")
        before = self.wait(
            lambda: (
                self.progress() if self.progress().get("decision_committed") == committed else None
            ),
            timeout=30,
        )
        pause = {"before": before, "stop_wall_time": stop_wall_time}
        deadline = stopped_at + 120

        while time.monotonic() < deadline:
            time.sleep(min(5, deadline - time.monotonic()))

        after = self.progress()
        assert after["decision_committed"] == before["decision_committed"]
        self.group("paused")
        self.compose("up", "-d", "decision")
        pause["stopped_seconds"] = time.monotonic() - stopped_at
        pause["after_pause"] = after
        (ROOT / "artifacts/restart.json").write_text(json.dumps(pause, indent=2), encoding="utf-8")
        self.wait(
            lambda: (
                self.progress().get("iceberg_rows") == 150 and self.progress().get("kafka_lag") == 0
            ),
            timeout=300,
        )
        self.group("finished")
        self.tools("verify")
        self.compose("stop", "decision", "backend")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "stage",
        choices=["prepare", "experiment", "verify", "tests", "all"],
        default="all",
        nargs="?",
    )
    arguments = parser.parse_args()
    laboratory = Laboratory()

    if arguments.stage in ("all", "prepare"):
        laboratory.prepare()

    if arguments.stage in ("all", "experiment"):
        laboratory.experiment()

    if arguments.stage == "verify":
        laboratory.tools("verify")

    if arguments.stage == "tests":
        result = laboratory.compose(
            "run",
            "--rm",
            "--entrypoint",
            "python",
            "tools",
            "-m",
            "unittest",
            "discover",
            "-s",
            "/tests",
            "-v",
        )
        (ROOT / "artifacts/tests.txt").write_text(result.stdout + result.stderr, encoding="utf-8")


if __name__ == "__main__":
    main()
