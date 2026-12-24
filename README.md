# dfget-python

Python SDK for [Dragonfly](https://d7y.io) dfget — P2P-accelerated downloads for AI developers.

Tracking issue: [dragonflyoss/dragonfly#4421](https://github.com/dragonflyoss/dragonfly/issues/4421).

Instead of shelling out to the `dfget` command line, AI developers can call this
library directly from Python to download HTTP files and HuggingFace / ModelScope
models through the Dragonfly P2P network.

## How it works

The SDK does **not** re-implement P2P downloading. Just like the `dfget` CLI
([reference implementation](https://github.com/dragonflyoss/client/blob/main/dragonfly-client/src/bin/dfget/main.rs)),
it is a gRPC client of the local **dfdaemon**:

```
your Python code  ->  dfget-python SDK  ->  dfdaemon (gRPC over Unix socket)  ->  P2P network / source
```

The SDK builds a `DownloadTaskRequest`, streams `DownloadTaskResponse` messages
(started / piece-finished) and reports progress. dfdaemon downloads the file and
hard links (or copies) it to your output path.

## Features

- HTTP/HTTPS single file download (headers, digest verification, tags,
  piece length, scheduling policy, ...).
- HuggingFace Hub: single file or whole repository (`hf://` URLs), with
  `revision`, `token` and `base_url` (mirror) support.
- ModelScope Hub: single file or whole repository (`modelscope://` URLs).
- Repository downloads: recursive entry listing, `include_files` glob
  filtering, `max_files` limit and concurrent downloads.
- Progress callbacks and structured exceptions.

Object storage (S3/GCS/OSS/...), HDFS and OpenCSG are on the roadmap.

## Prerequisites

A running **dfdaemon** on the same machine, listening on
`unix:///var/run/dragonfly/dfdaemon.sock` (the default, configurable via
`download.server.socketPath` in dfdaemon's config). See the
[Dragonfly documentation](https://d7y.io/docs/next/getting-started/installation/)
for deployment options (Docker, Kubernetes, ...).

Note: dfdaemon runs on Linux. Develop and test this SDK on Linux (or WSL2);
a mocked unit test suite is provided so the package can also be developed
on other platforms.

## Installation

```bash
pip install dfget-python
```

Or from source:

```bash
git clone <this-repository>
cd dfget-python
pip install -e ".[dev]"
```

## Quick start

### HTTP single file

```python
from dfget import DfgetClient

with DfgetClient() as client:
    result = client.download(
        "https://example.com/file.tar.gz",
        "/tmp/file.tar.gz",
        overwrite=True,
        on_progress=lambda p: print(f"{p.downloaded}/{p.total} bytes"),
    )
    print(result.task_id, result.output)
```

### HuggingFace

```python
with DfgetClient() as client:
    # Single file.
    client.download_huggingface(
        "Qwen/Qwen2.5-0.5B-Instruct",
        filename="config.json",
        output="/tmp/config.json",
    )

    # Whole repository.
    client.download_huggingface(
        "Qwen/Qwen2.5-0.5B-Instruct",
        output="/tmp/qwen/",
        recursive=True,
        revision="main",
        # token="hf_xxx",              # For gated/private repositories.
        # base_url="https://hf-mirror.com",
        include_files=["*.json", "*.safetensors"],
    )
```

### ModelScope

```python
with DfgetClient() as client:
    client.download_modelscope(
        "Qwen/Qwen2.5-0.5B-Instruct",
        filename="config.json",
        output="/tmp/config.json",
        revision="master",
    )
```

More runnable scripts are in [examples/](examples/).

## API overview

| Method | Description |
| ------ | ----------- |
| `DfgetClient(endpoint=None, timeout=7200)` | Connect to dfdaemon. `endpoint` defaults to `DFGET_ENDPOINT` env var, then `unix:///var/run/dragonfly/dfdaemon.sock`. |
| `download(url, output, ...)` | Download a single file. Returns `DownloadResult`. |
| `download_huggingface(repo_id, output, filename=None, ...)` | HuggingFace single file (`filename` set) or repository (`recursive=True`). |
| `download_modelscope(repo_id, output, filename=None, ...)` | ModelScope single file or repository. |
| `list_task_entries(url, ...)` | List entries of a directory-like URL. |
| `close()` | Close the gRPC channel (or use the client as a context manager). |

Exceptions: `DfgetError` (base), `DownloadError` (dfdaemon/gRPC failure, with
optional backend status code), `OutputExistsError`, `InvalidArgumentError`.

## Development

```bash
# Regenerate gRPC code after updating the protos in proto/
# (protos are fetched from https://github.com/dragonflyoss/api).
python scripts/generate_proto.py

# Run unit tests (no dfdaemon required, gRPC stub is mocked).
pytest

# Integration test against a real dfdaemon (Linux only):
# 1. Start dfdaemon, e.g. via the official Docker Compose setup.
# 2. Run an example:
python examples/http_download.py https://example.com/ /tmp/example.html
```

## Roadmap

- [x] HTTP/HTTPS single file download
- [x] HuggingFace single file & repository download
- [x] ModelScope single file & repository download
- [ ] Integration tests with a real dfdaemon in CI
- [ ] OpenCSG support
- [ ] Object storage (S3, GCS, OSS, OBS, COS, ABS) support
- [ ] HDFS support
- [ ] Async API (`asyncio`)

## License

Apache License 2.0, same as Dragonfly. See [LICENSE](LICENSE).
