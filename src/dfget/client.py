"""Python SDK for Dragonfly dfget.

The SDK talks to a local dfdaemon through gRPC over a Unix domain socket,
exactly like the dfget command line tool does. The P2P download itself is
performed by dfdaemon; this library only builds requests and consumes the
streaming responses.

Supported in this version:
  - Single file download over HTTP/HTTPS.
  - HuggingFace Hub: single file or a whole repository.
  - ModelScope Hub: single file or a whole repository.
"""

from __future__ import annotations

import fnmatch
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Sequence

import grpc
from google.protobuf import duration_pb2

from ._proto import common_pb2, dfdaemon_pb2, dfdaemon_pb2_grpc, errordetails_pb2
from .errors import (
    DfgetError,
    DownloadError,
    InvalidArgumentError,
    OutputExistsError,
)

DEFAULT_SOCKET_PATH = "/var/run/dragonfly/dfdaemon.sock"
DEFAULT_ENDPOINT = f"unix://{DEFAULT_SOCKET_PATH}"

DEFAULT_TIMEOUT = 2 * 60 * 60  # 2 hours, same as dfget.
DEFAULT_PRIORITY = 6  # Priority.LEVEL6, same as dfget.
MIN_PIECE_LENGTH = 4 * 1024 * 1024  # 4 MiB.

SchedulingPolicy = {
    "auto": common_pb2.AUTO,
    "always": common_pb2.ALWAYS,
}


@dataclass
class DownloadProgress:
    """Progress of a single download task, passed to ``on_progress``."""

    task_id: str
    downloaded: int = 0
    total: int = 0
    finished_pieces: int = 0
    total_pieces: int = 0


@dataclass
class DownloadResult:
    """Result of a finished download."""

    task_id: str
    output: str
    content_length: int = 0
    from_cache: bool = False


@dataclass
class Entry:
    """A file or directory entry returned by ``list_task_entries``."""

    url: str
    content_length: int = 0
    is_dir: bool = False


@dataclass
class RepositoryResult:
    """Result of downloading a whole HuggingFace/ModelScope repository."""

    output: str
    files: List[DownloadResult] = field(default_factory=list)


def _duration(seconds: float) -> duration_pb2.Duration:
    d = duration_pb2.Duration()
    d.FromSeconds(int(seconds))
    d.nanos = int((seconds - int(seconds)) * 1e9)
    return d


class DfgetClient:
    """Client for the dfdaemon download service.

    Args:
        endpoint: gRPC target of dfdaemon's download server. Defaults to
            ``unix:///var/run/dragonfly/dfdaemon.sock``. Override with the
            ``DFGET_ENDPOINT`` environment variable or an explicit value,
            e.g. ``unix:///run/dragonfly/dfdaemon.sock``.
        timeout: Default download timeout in seconds, applied to every
            request unless overridden per call. Defaults to 2 hours.
    """

    def __init__(
        self,
        endpoint: Optional[str] = None,
        timeout: float = DEFAULT_TIMEOUT,
    ) -> None:
        self._endpoint = (
            endpoint or os.environ.get("DFGET_ENDPOINT") or DEFAULT_ENDPOINT
        )
        self._timeout = timeout
        options = []
        if self._endpoint.startswith("unix:"):
            # grpcio derives the HTTP/2 :authority from the socket path for
            # unix targets (e.g. "var%2Frun%2Fdragonfly%2Fdfdaemon.sock").
            # tonic, used by dfdaemon, rejects that authority with an HTTP/2
            # PROTOCOL_ERROR (RST_STREAM code 1) before the request reaches
            # the handler, so override it with a valid value.
            options.append(("grpc.default_authority", "localhost"))
        self._channel = grpc.insecure_channel(self._endpoint, options=options)
        self._stub = dfdaemon_pb2_grpc.DfdaemonDownloadStub(self._channel)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def close(self) -> None:
        """Close the underlying gRPC channel."""
        self._channel.close()

    def __enter__(self) -> "DfgetClient":
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    # ------------------------------------------------------------------
    # Single file download
    # ------------------------------------------------------------------

    def download(
        self,
        url: str,
        output: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None,
        digest: Optional[str] = None,
        tag: Optional[str] = None,
        application: Optional[str] = None,
        priority: int = DEFAULT_PRIORITY,
        piece_length: Optional[int] = None,
        filtered_query_params: Optional[Sequence[str]] = None,
        disable_back_to_source: bool = False,
        scheduling_policy: str = "auto",
        overwrite: bool = False,
        hugging_face: Optional[common_pb2.HuggingFace] = None,
        model_scope: Optional[common_pb2.ModelScope] = None,
        on_progress: Optional[Callable[[DownloadProgress], None]] = None,
    ) -> DownloadResult:
        """Download a single file through dfdaemon.

        Args:
            url: URL of the file, e.g. ``https://example.com/file.txt``.
            output: Absolute output path. dfdaemon hard links (or copies)
                the downloaded file to this path.
            headers: Extra HTTP request headers sent to the source.
            timeout: Download timeout in seconds for this request.
            digest: Verify integrity, format ``sha256:xxx`` / ``sha512:xxx``
                / ``crc32:xxx``.
            tag: Different tags for the same URL create different tasks.
            application: Different applications for the same URL create
                different tasks.
            priority: Scheduling priority, 0-6. Defaults to 6 (LEVEL6).
            piece_length: Piece length in bytes, must be >= 4 MiB.
            filtered_query_params: Query params ignored when calculating
                the task id.
            disable_back_to_source: Forbid dfdaemon from downloading from
                the source.
            scheduling_policy: ``"auto"`` or ``"always"``.
            overwrite: Overwrite the output file if it already exists.
            on_progress: Optional callback receiving :class:`DownloadProgress`.

        Returns:
            :class:`DownloadResult` with the task id and output path.

        Raises:
            OutputExistsError: Output exists and ``overwrite`` is False.
            DownloadError: dfdaemon returned an error.
        """
        if not url:
            raise InvalidArgumentError("url must not be empty")
        if not output:
            raise InvalidArgumentError("output must not be empty")
        if not overwrite and os.path.exists(output):
            raise OutputExistsError(
                f"output file {output!r} already exists, "
                "pass overwrite=True to overwrite it"
            )
        if scheduling_policy not in SchedulingPolicy:
            raise InvalidArgumentError(
                f"scheduling_policy must be one of {sorted(SchedulingPolicy)}"
            )
        if piece_length is not None and piece_length < MIN_PIECE_LENGTH:
            raise InvalidArgumentError("piece_length must be >= 4194304 (4 MiB)")

        download = common_pb2.Download(
            url=url,
            type=common_pb2.STANDARD,
            output_path=os.path.abspath(output),
            priority=priority,
            disable_back_to_source=disable_back_to_source,
            scheduling_policy=SchedulingPolicy[scheduling_policy],
            overwrite=overwrite,
        )
        download.timeout.CopyFrom(_duration(timeout or self._timeout))
        if headers:
            download.request_header.update(headers)
        if digest:
            download.digest = digest
        if tag:
            download.tag = tag
        if application:
            download.application = application
        if piece_length is not None:
            download.piece_length = piece_length
        if filtered_query_params:
            download.filtered_query_params.extend(filtered_query_params)
        if hugging_face is not None:
            download.hugging_face.CopyFrom(hugging_face)
        if model_scope is not None:
            download.model_scope.CopyFrom(model_scope)

        request = dfdaemon_pb2.DownloadTaskRequest(download=download)
        return self._run_download(request, output, on_progress)

    # ------------------------------------------------------------------
    # HuggingFace / ModelScope
    # ------------------------------------------------------------------

    def download_huggingface(
        self,
        repo_id: str,
        output: str,
        filename: Optional[str] = None,
        *,
        revision: str = "main",
        token: Optional[str] = None,
        base_url: Optional[str] = None,
        recursive: bool = False,
        include_files: Optional[Sequence[str]] = None,
        max_files: int = 100,
        max_concurrent_requests: int = 5,
        on_progress: Optional[Callable[[DownloadProgress], None]] = None,
        **kwargs,
    ):
        """Download from HuggingFace Hub.

        Single file::

            client.download_huggingface(
                "Qwen/Qwen2.5-0.5B-Instruct",
                filename="config.json",
                output="/tmp/config.json",
            )

        Whole repository::

            client.download_huggingface(
                "Qwen/Qwen2.5-0.5B-Instruct",
                output="/tmp/qwen/",
                recursive=True,
            )
        """
        hf = common_pb2.HuggingFace(revision=revision)
        if token:
            hf.token = token
        if base_url:
            hf.base_url = base_url
        if recursive or filename is None:
            return self._download_repository(
                f"hf://{repo_id}/",
                output,
                hugging_face=hf,
                include_files=include_files,
                max_files=max_files,
                max_concurrent_requests=max_concurrent_requests,
                on_progress=on_progress,
                **kwargs,
            )
        return self.download(
            f"hf://{repo_id}/{filename.lstrip('/')}",
            output,
            hugging_face=hf,
            on_progress=on_progress,
            **kwargs,
        )

    def download_modelscope(
        self,
        repo_id: str,
        output: str,
        filename: Optional[str] = None,
        *,
        revision: str = "master",
        token: Optional[str] = None,
        base_url: Optional[str] = None,
        recursive: bool = False,
        include_files: Optional[Sequence[str]] = None,
        max_files: int = 100,
        max_concurrent_requests: int = 5,
        on_progress: Optional[Callable[[DownloadProgress], None]] = None,
        **kwargs,
    ):
        """Download from ModelScope Hub.

        Same usage as :meth:`download_huggingface`, but URLs use the
        ``modelscope://`` scheme and the default revision is ``master``.
        """
        ms = common_pb2.ModelScope(revision=revision)
        if token:
            ms.token = token
        if base_url:
            ms.base_url = base_url
        if recursive or filename is None:
            return self._download_repository(
                f"modelscope://{repo_id}/",
                output,
                model_scope=ms,
                include_files=include_files,
                max_files=max_files,
                max_concurrent_requests=max_concurrent_requests,
                on_progress=on_progress,
                **kwargs,
            )
        return self.download(
            f"modelscope://{repo_id}/{filename.lstrip('/')}",
            output,
            model_scope=ms,
            on_progress=on_progress,
            **kwargs,
        )

    # ------------------------------------------------------------------
    # List entries (used for repository downloads)
    # ------------------------------------------------------------------

    def list_task_entries(
        self,
        url: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None,
        hugging_face: Optional[common_pb2.HuggingFace] = None,
        model_scope: Optional[common_pb2.ModelScope] = None,
    ) -> List[Entry]:
        """List entries of a directory-like URL (e.g. a hub repository)."""
        request = dfdaemon_pb2.ListTaskEntriesRequest(url=url)
        request.timeout.CopyFrom(_duration(timeout or self._timeout))
        if headers:
            request.request_header.update(headers)
        if hugging_face is not None:
            request.hugging_face.CopyFrom(hugging_face)
        if model_scope is not None:
            request.model_scope.CopyFrom(model_scope)
        try:
            response = self._stub.ListTaskEntries(request)
        except grpc.RpcError as exc:
            raise self._convert_rpc_error(exc) from exc
        return [
            Entry(url=e.url, content_length=e.content_length, is_dir=e.is_dir)
            for e in response.entries
        ]

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _run_download(
        self,
        request: dfdaemon_pb2.DownloadTaskRequest,
        output: str,
        on_progress: Optional[Callable[[DownloadProgress], None]],
    ) -> DownloadResult:
        progress = DownloadProgress(task_id="")
        result = DownloadResult(task_id="", output=output)
        from_cache = False
        try:
            for response in self._stub.DownloadTask(request):
                result.task_id = response.task_id
                progress.task_id = response.task_id
                kind = response.WhichOneof("response")
                if kind == "download_task_started_response":
                    started = response.download_task_started_response
                    progress.total = started.content_length
                    progress.total_pieces = len(started.pieces)
                    result.content_length = started.content_length
                    result.from_cache = started.is_finished
                    if started.is_finished:
                        # The task is already fully available locally. dfdaemon
                        # may still emit piece-finished messages for it; do not
                        # count them twice in the progress callback.
                        from_cache = True
                        progress.downloaded = started.content_length
                        progress.finished_pieces = progress.total_pieces
                elif kind == "download_piece_finished_response" and not from_cache:
                    piece = response.download_piece_finished_response.piece
                    progress.downloaded += piece.length
                    progress.finished_pieces += 1
                if on_progress is not None:
                    on_progress(progress)
        except grpc.RpcError as exc:
            raise self._convert_rpc_error(exc) from exc
        return result

    def _download_repository(
        self,
        root_url: str,
        output_dir: str,
        *,
        hugging_face: Optional[common_pb2.HuggingFace] = None,
        model_scope: Optional[common_pb2.ModelScope] = None,
        include_files: Optional[Sequence[str]] = None,
        max_files: int = 100,
        max_concurrent_requests: int = 5,
        on_progress: Optional[Callable[[DownloadProgress], None]] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None,
        **kwargs,
    ) -> RepositoryResult:
        entries = self._list_entries_recursive(
            root_url,
            headers=headers,
            timeout=timeout,
            hugging_face=hugging_face,
            model_scope=model_scope,
        )
        files = [e for e in entries if not e.is_dir]
        if include_files:
            files = [
                e
                for e in files
                if any(
                    fnmatch.fnmatch(self._relative_path(root_url, e.url), p)
                    for p in include_files
                )
            ]
        if not files:
            raise DfgetError(f"no files found under {root_url!r}")
        if len(files) > max_files:
            raise InvalidArgumentError(
                f"{len(files)} files to download exceeds max_files={max_files}"
            )

        result = RepositoryResult(output=output_dir)
        lock = threading.Lock()

        def _download_one(entry: Entry) -> DownloadResult:
            rel = self._relative_path(root_url, entry.url)
            output_path = os.path.join(output_dir, *rel.split("/"))
            os.makedirs(os.path.dirname(output_path), exist_ok=True)
            download_result = self.download(
                entry.url,
                output_path,
                headers=headers,
                timeout=timeout,
                hugging_face=hugging_face,
                model_scope=model_scope,
                on_progress=on_progress,
                **kwargs,
            )
            with lock:
                result.files.append(download_result)
            return download_result

        with ThreadPoolExecutor(max_workers=max_concurrent_requests) as pool:
            list(pool.map(_download_one, files))
        return result

    def _list_entries_recursive(
        self,
        root_url: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        timeout: Optional[float] = None,
        hugging_face: Optional[common_pb2.HuggingFace] = None,
        model_scope: Optional[common_pb2.ModelScope] = None,
    ) -> List[Entry]:
        entries: List[Entry] = []
        visited = set()
        queue = [root_url]
        while queue:
            current = queue.pop(0)
            if current in visited:
                continue
            visited.add(current)
            for entry in self.list_task_entries(
                current,
                headers=headers,
                timeout=timeout,
                hugging_face=hugging_face,
                model_scope=model_scope,
            ):
                entries.append(entry)
                if entry.is_dir:
                    queue.append(entry.url)
        return entries

    @staticmethod
    def _relative_path(root_url: str, entry_url: str) -> str:
        if entry_url.startswith(root_url):
            return entry_url[len(root_url):].lstrip("/")
        return entry_url.rstrip("/").rsplit("/", 1)[-1]

    @staticmethod
    def _convert_rpc_error(exc: grpc.RpcError) -> DownloadError:
        code = exc.code().name if hasattr(exc, "code") and exc.code() else None
        details = exc.details() if hasattr(exc, "details") else str(exc)
        error = DownloadError(details, code=code)
        # Best effort: extract errordetails.v2.Backend from the gRPC status
        # details. Requires the optional grpcio-status package.
        try:
            from grpc_status import rpc_status

            status = rpc_status.from_call(exc)
        except Exception:
            return error
        if status is None:
            return error
        for detail in status.details:
            if detail.Is(errordetails_pb2.Backend.DESCRIPTOR):
                backend = errordetails_pb2.Backend()
                if detail.Unpack(backend):
                    error.backend_message = backend.message or None
                    if backend.HasField("status_code"):
                        error.backend_status_code = backend.status_code
        return error
