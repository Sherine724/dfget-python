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
export DFGET_HF_BASE_URL=https://hf-mirror.com   # optional mirror
pytest tests/test_integration.py -v

# Or run an example:
python examples/http_download.py https://example.com/ /tmp/example.html
```

## Integration verification

The SDK has been verified end-to-end against a **real Dragonfly P2P cluster**,
not just mocked stubs (2026-12-24).

| Component | Version |
| --- | --- |
| OS | Ubuntu 24.04 (VMware VM, Linux 6.17) |
| Python / grpcio | 3.12.3 / 1.86.1 |
| dfdaemon / dfget | dragonflyoss/client v1.5.16 |
| scheduler | dragonflyoss/dragonfly v2.5.5 |

**Minimal cluster**: `dfdaemon` refuses to start unless a healthy scheduler is
discoverable, so a scheduler is required even for back-to-source downloads.
Both were installed from official release tarballs and run as systemd units:

```bash
# /etc/dragonfly/dynconfig.yaml (dfdaemon's scheduler discovery)
scheduler:
  addr: '127.0.0.1:8002'
  addrs: ['127.0.0.1:8002']

# scheduler.yaml: server.port: 8002, job.enable: false, metrics.enable: false
scheduler --config /etc/dragonfly/scheduler.yaml --dynconfig /etc/dragonfly/scheduler-dynconfig.yaml
dfdaemon   # listens on /var/run/dragonfly/dfdaemon.sock
```

**Results**: 17 unit tests + 5 integration tests passing. Real downloads
completed for an HTTP file (`https://example.com/`, 577 bytes), a HuggingFace
single file and repository, and a ModelScope single file and repository
(`config.json` etc. from `Qwen/Qwen2.5-0.5B-Instruct`, verified as valid JSON).
The scheduler log confirmed the dfdaemon host registration, and a second
download of the same task hit the local cache (`from_cache=True`, 0.0s).
Progress callbacks fired for every streamed response.

**Two real bugs were found and fixed during this integration**:

1. `grpcio` derives an invalid percent-encoded HTTP/2 `:authority` from a
   `unix:///` socket path; `tonic` (dfdaemon) rejects it with
   `RST_STREAM(PROTOCOL_ERROR)` before `DownloadTask` reaches the handler.
   The SDK now sets `grpc.default_authority=localhost` for unix endpoints.
2. On a cache hit, dfdaemon still emits piece-finished messages, which used to
   double-count `on_progress` values. Cached tasks now report a stable
   `downloaded == total`.

**Known limitation**: piece downloads require the source/mirror to honour HTTP
Range requests with `206 Partial Content`. Some mirrors return `200 OK` for
ranged requests on files larger than the piece length (e.g. `tokenizer.json`),
which makes dfdaemon fail that piece. Small files and proper mirrors work fine;
use `include_files` to skip affected files if needed.

## Roadmap

- [x] HTTP/HTTPS single file download
- [x] HuggingFace single file & repository download
- [x] ModelScope single file & repository download
- [ ] Integration tests with a real dfdaemon in CI (manually verified, see above)
- [ ] OpenCSG support
- [ ] Object storage (S3, GCS, OSS, OBS, COS, ABS) support
- [ ] HDFS support
- [ ] Async API (`asyncio`)

## License

Apache License 2.0, same as Dragonfly. See [LICENSE](LICENSE).
