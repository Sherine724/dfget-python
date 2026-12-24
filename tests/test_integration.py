"""Integration tests against a real dfdaemon.

These tests only run on a machine where dfdaemon is running and its download
socket exists (Linux). Override the socket path with DFGET_ENDPOINT if needed.

Run with:
    pytest tests/test_integration.py -v
"""

import os

import pytest

from dfget import DfgetClient

pytestmark = pytest.mark.skipif(
    not os.path.exists("/var/run/dragonfly/dfdaemon.sock")
    and "DFGET_ENDPOINT" not in os.environ,
    reason="dfdaemon socket not found; set DFGET_ENDPOINT or start dfdaemon",
)


@pytest.fixture
def client():
    with DfgetClient() as c:
        yield c


def test_http_download(client, tmp_path):
    output = tmp_path / "index.html"
    result = client.download(
        "https://example.com/", str(output), timeout=120, overwrite=True
    )
    assert output.exists()
    assert output.stat().st_size > 0
    assert result.task_id


def test_huggingface_single_file(client, tmp_path):
    output = tmp_path / "config.json"
    result = client.download_huggingface(
        "Qwen/Qwen2.5-0.5B-Instruct",
        filename="config.json",
        output=str(output),
        timeout=300,
        overwrite=True,
    )
    assert output.exists()
    assert result.content_length > 0


def test_modelscope_single_file(client, tmp_path):
    output = tmp_path / "config.json"
    result = client.download_modelscope(
        "Qwen/Qwen2.5-0.5B-Instruct",
        filename="config.json",
        output=str(output),
        timeout=300,
        overwrite=True,
    )
    assert output.exists()
    assert result.content_length > 0
