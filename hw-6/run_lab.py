import argparse
import base64
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent


class Laboratory:
    def command(self, arguments):
        return subprocess.run(
            arguments, check=True, capture_output=True, text=True, encoding="utf-8"
        )

    def run(self, stage):
        (ROOT / "artifacts/state").mkdir(parents=True, exist_ok=True)
        (ROOT / "artifacts/logs").mkdir(parents=True, exist_ok=True)
        (ROOT / "logs").mkdir(exist_ok=True)
        kubectl = ["kubectl", "--context", "docker-desktop", "-n", "hw5"]
        secret = json.loads(
            self.command(kubectl + ["get", "secret", "s3-credentials", "-o", "json"]).stdout
        )["data"]
        service = json.loads(self.command(kubectl + ["get", "service", "s3", "-o", "json"]).stdout)
        environment = {
            "S3_ENDPOINT": f"http://{service['spec']['clusterIP']}:9000",
            **{name: base64.b64decode(value).decode() for name, value in secret.items()},
        }
        (ROOT / ".env").write_text(
            "\n".join(f"{name}={value}" for name, value in environment.items()) + "\n",
            encoding="utf-8",
        )
        command = ["docker", "compose", "-f", str(ROOT / "compose.yaml"), "run", "--rm", "--build"]

        if stage in ("inspect", "tests"):
            command += ["--entrypoint", "python", "lakehouse"]
            command += (
                ["-m", "lakehouse.inspection"]
                if stage == "inspect"
                else ["-m", "unittest", "discover", "-s", "/tests", "-v"]
            )
        else:
            command += ["lakehouse", stage]

        with (ROOT / "artifacts/logs" / f"{stage}-console.txt").open(
            "a", encoding="utf-8"
        ) as console:
            result = subprocess.run(command, cwd=ROOT, stdout=console, stderr=subprocess.STDOUT)

        if result.returncode:
            raise RuntimeError(f"Lakehouse failed, see artifacts/logs/{stage}-console.txt")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "stage",
        choices=["all", "bronze", "transform", "inspect", "tests"],
        default="all",
        nargs="?",
    )
    arguments = parser.parse_args()
    Laboratory().run(arguments.stage)


if __name__ == "__main__":
    main()
