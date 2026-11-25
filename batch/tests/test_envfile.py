"""smbatch.envfile — nạp .env cho CLI (cấu hình lake R2/MinIO, Postgres)."""

from __future__ import annotations

from pathlib import Path

import pytest

from smbatch.envfile import find_env_file, load_env_file, minio_endpoint, parse_env
from smbatch.ingest.bronze import storage_options_from_env


def test_parse_env_formats() -> None:
    text = "\n".join(
        [
            "# chu thich",
            "",
            "MINIO_ENDPOINT=https://acct.r2.cloudflarestorage.com   # endpoint R2",
            "export AWS_REGION=auto",
            'MINIO_ROOT_USER="key with space"',
            "MINIO_ROOT_PASSWORD='s#cret'",
            "EMPTY=",
            "not a line",
            "1BAD=x",
        ]
    )
    assert parse_env(text) == {
        "MINIO_ENDPOINT": "https://acct.r2.cloudflarestorage.com",
        "AWS_REGION": "auto",
        "MINIO_ROOT_USER": "key with space",
        "MINIO_ROOT_PASSWORD": "s#cret",
        "EMPTY": "",
    }


def test_load_does_not_override_existing(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("MINIO_ENDPOINT=https://r2\nMINIO_ALLOW_HTTP=false\n", encoding="utf-8")
    environ = {"MINIO_ENDPOINT": "http://localhost:9000"}
    assert load_env_file(env_file, environ) == env_file
    assert environ == {"MINIO_ENDPOINT": "http://localhost:9000", "MINIO_ALLOW_HTTP": "false"}


def test_find_walks_up(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("A=1\n", encoding="utf-8")
    nested = tmp_path / "batch" / "src"
    nested.mkdir(parents=True)
    assert find_env_file(nested) == tmp_path / ".env"


def test_env_file_override_and_disable(tmp_path: Path) -> None:
    other = tmp_path / "r2.env"
    other.write_text("AWS_REGION=auto\n", encoding="utf-8")
    environ = {"SMBATCH_ENV_FILE": str(other)}
    assert load_env_file(environ=environ) == other
    assert environ["AWS_REGION"] == "auto"

    disabled = {"SMBATCH_ENV_FILE": ""}
    assert load_env_file(environ=disabled) is None
    assert disabled == {"SMBATCH_ENV_FILE": ""}


def test_r2_env_gives_https_delta_options(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "MINIO_ENDPOINT=https://acct.r2.cloudflarestorage.com\n"
        "MINIO_ROOT_USER=k\nMINIO_ROOT_PASSWORD=s\nMINIO_ALLOW_HTTP=false\nAWS_REGION=auto\n",
        encoding="utf-8",
    )
    environ: dict[str, str] = {}
    load_env_file(env_file, environ)
    options = storage_options_from_env(environ)
    assert options is not None
    assert options["AWS_ENDPOINT"] == "https://acct.r2.cloudflarestorage.com"
    assert options["AWS_ALLOW_HTTP"] == "false"
    assert options["AWS_REGION"] == "auto"
    assert options["AWS_ACCESS_KEY_ID"] == "k"


@pytest.mark.parametrize(
    ("endpoint", "alias", "expected"),
    [
        (None, "minio:9000", None),
        ("http://localhost:9000", None, "http://localhost:9000"),  # host: giữ nguyên
        ("http://localhost:9000", "minio:9000", "http://minio:9000"),  # container
        ("http://127.0.0.1:9000/", "minio:9000", "http://minio:9000"),
        ("localhost:9000", "minio:9000", "minio:9000"),
        (
            "https://acct.r2.cloudflarestorage.com",
            "minio:9000",
            "https://acct.r2.cloudflarestorage.com",
        ),
    ],
)
def test_minio_endpoint_localhost_alias(
    endpoint: str | None, alias: str | None, expected: str | None
) -> None:
    environ = {
        k: v for k, v in {"MINIO_ENDPOINT": endpoint, "MINIO_LOCALHOST_ALIAS": alias}.items() if v
    }
    assert minio_endpoint(environ) == expected
