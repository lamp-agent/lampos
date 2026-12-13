"""Check a clean database initialized by deploy/docker-compose.infra.yml."""
import os
from pathlib import Path
import secrets
import subprocess
import tempfile


def main():
    root = Path(__file__).resolve().parents[2]
    versions = sorted((root / "deploy/postgres/migrations").glob("*.up.sql"))
    expected = int(versions[-1].name[:4])
    project = "lamp-schema-" + secrets.token_hex(6)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("LAMP_", "COMPOSE_"))}
    env.update(LAMP_POSTGRES_PASSWORD=secrets.token_hex(16), LAMP_POSTGRES_PORT="0",
               LAMP_MINIO_USER="lamp_fixture", LAMP_MINIO_PASSWORD=secrets.token_hex(16))
    with tempfile.TemporaryDirectory() as temp:
        empty = Path(temp) / "empty.env"
        empty.touch()

        def compose(*args):
            return subprocess.check_output(
                ["docker", "compose", "--env-file", str(empty), "-f", "deploy/docker-compose.infra.yml",
                 "-p", project, *args], cwd=root, env=env, text=True,
            ).strip()

        try:
            compose("up", "-d", "--wait", "--wait-timeout", "90", "postgres")
            current = compose("exec", "-T", "postgres", "psql", "-X", "-U", "lamp", "-d", "lamp",
                              "-Atc", "SELECT version FROM lamp_schema_version WHERE id=1")
            assert int(current) == expected, (current, expected)
            print(f"PostgreSQL infrastructure profile initialized through migration {expected}.")
        except Exception:
            print(compose("logs", "--tail", "25", "postgres"))
            raise
        finally:
            compose("down", "-v")


if __name__ == "__main__":
    main()
