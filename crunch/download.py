import logging
import os
import re
import shutil
import subprocess
import threading
import time
import zipfile
from concurrent.futures import FIRST_EXCEPTION, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager
from tempfile import TemporaryDirectory, mkstemp
from typing import TYPE_CHECKING, Callable, NoReturn, TypeVar
from urllib.parse import parse_qsl, urlsplit

import click

from crunch.constants import DEFAULT_DOWNLOAD_CONNECTIONS, MACOS_HIDDEN_FILES
from crunch.external.humanfriendly import format_size

if TYPE_CHECKING:
    import requests
    from tqdm import tqdm

    from crunch.api import DataFile, DataFiles

__all__ = [
    "NotEnoughSpaceError",
    "cut_url",
    "download_file",
    "download_files",
    "download_data_files",
]

_T = TypeVar("_T")

# Hidden, so that the files being downloaded are not mistaken for the data
_PARTS_DIRECTORY_NAME = ".parts"

# The server only gives the size of the archives
_ESTIMATED_UNCOMPRESSED_RATIO = 2.5

_CHUNK_SIZE = 1024 * 1024

# A larger file is split into pieces of this size, which the free connections take in order: small enough for the connections to share the end of a file, large enough for a request to be worth it
_PIECE_SIZE = 64 * 1024 * 1024

_TIMEOUT = 30

_MAX_RETRY_DELAY = 30


class _StoppedError(Exception):
    """Raised by a download stopped because another one failed, or because of an interruption."""


class _IncompletePieceError(Exception):
    """Raised when the server ends a piece early, which would otherwise leave zeros in the file."""


class NotEnoughSpaceError(Exception):

    def __init__(
        self,
        required: int,
        available: int,
    ):
        super().__init__(f"{format_size(required)} required, {format_size(available)} available")

        self.required = required
        self.available = available


def cut_url(url: str):
    """Without the query, which holds the signature, and with `://` replaced by `:` so that notebooks do not make it a link."""

    try:
        url = url[:url.index("?")]
    except ValueError:
        pass

    return url.replace("://", ":", 1)


def download_file(
    url: str,
    path: str,
    *,
    logger: logging.Logger,
    verbose: bool = False,
    progress_bar: bool = True,
    max_retry: int = 10,
    session: "requests.Session | None" = None,
    connections: int = 1,
):
    """With `connections` above 1, a large file is split into pieces downloaded by several connections at once, when the server allows it."""

    _Downloader(
        [_FileDownload(url, path)],
        connections=connections,
        logger=logger,
        verbose=verbose,
        progress_bar=progress_bar,
        max_retry=max_retry,
        session=session,
    ).run()


class _FileDownload:

    def __init__(
        self,
        url: str,
        path: str,
        *,
        size: int | None = None,
        parts_root_path: str | None = None,
        on_downloaded: Callable[[], None] | None = None,
    ):
        """
        A file announced with a `size` that fits in one piece is downloaded without asking the server for its size first.
        Until it is complete, the file is written to `<parts_root_path>/<sub-directories>/<name>.part-<random>`, by default in a `.parts` directory next to it.
        """

        self.url = url
        self.path = path
        self.size = size
        self.on_downloaded = on_downloaded

        directory_path = os.path.dirname(path) or "."
        self.parts_root_path = os.path.normpath(parts_root_path or os.path.join(directory_path, _PARTS_DIRECTORY_NAME))
        self.parts_directory_path = os.path.normpath(os.path.join(
            self.parts_root_path,
            os.path.relpath(directory_path, os.path.dirname(self.parts_root_path)),
        ))

        # Byte ranges, end excluded, or a single piece without an end for the whole file.
        self.pieces: list[tuple[int, int | None]] = [(0, None)]

        self.temporary_file_path: str | None = None
        self.progress: "tqdm[NoReturn] | None" = None
        self.finished = False


class _Downloader:
    """
    Downloads files one after another, so that a single progress bar is shown at a time.
    When the server allows it, a large file is split into pieces, which a pool of connections downloads at once.
    """

    def __init__(
        self,
        files: list[_FileDownload],
        *,
        connections: int,
        logger: logging.Logger,
        verbose: bool,
        progress_bar: bool,
        max_retry: int = 10,
        session: "requests.Session | None" = None,
    ):
        self._files = files
        self._connections = connections
        self._logger = logger
        self._verbose = verbose
        self._progress_bar = progress_bar
        self._max_retry = max_retry
        self._session = session

        from crunch import store
        self._debug = store.debug

        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._local = threading.local()

    def run(self):
        executor = ThreadPoolExecutor(max_workers=self._connections, thread_name_prefix="crunch-download")

        try:
            for file in self._files:
                self._download(executor, file)
        except BaseException:
            self._stop.set()
            raise
        finally:
            executor.shutdown(cancel_futures=True)
            self._clean_up()

    def _wait_all(self, futures: "list[Future[None]]"):
        """Raises the first error. Waits with a timeout, so that an interruption is not delayed until the end of the downloads."""

        pending = set(futures)
        while pending:
            done, pending = wait(pending, timeout=0.5, return_when=FIRST_EXCEPTION)

            for future in done:
                error = future.exception()
                if error is not None:
                    raise error

    def _print_debug(self, file: _FileDownload, message: str):
        """Above the progress bar."""

        if not self._debug:
            return

        from tqdm.auto import tqdm

        tqdm.write(f"debug: {os.path.basename(file.path)}: [{threading.current_thread().name}] {message}")

    def _get_session(self) -> "requests.Session":
        """A `requests` session is not thread safe, so each connection has its own. The given one is only used when there is a single connection."""

        session = getattr(self._local, "session", None)
        if session is None:
            session = self._local.session = _with_identity_encoding(self._session if self._connections == 1 else None)

        return session

    def _download(
        self,
        executor: ThreadPoolExecutor,
        file: _FileDownload,
    ):
        started_at = time.monotonic()

        self._plan(file)

        self._wait_all([
            executor.submit(self._download_piece, file, start, end)
            for start, end in file.pieces
        ])

        assert file.progress is not None and file.temporary_file_path is not None

        file.progress.close()

        self._print_debug(file, f"downloaded {_format_speed(os.path.getsize(file.temporary_file_path), time.monotonic() - started_at)}, {len(file.pieces)} piece(s), {self._connections} connection(s)")

        try:
            if os.path.exists(file.path):
                os.unlink(file.path)

            shutil.move(file.temporary_file_path, file.path)
        finally:
            self._remove_temporary_file(file)

        file.finished = True

        if file.on_downloaded is not None:
            file.on_downloaded()

    def _plan(self, file: _FileDownload):
        if self._connections == 1 or _is_range_signed(file.url) or (file.size is not None and file.size <= _PIECE_SIZE):
            self._print_debug(file, f"not split: {self._connections} connection(s), range signed: {_is_range_signed(file.url)}, announced size: {file.size}")
            return

        size = self._with_retries(file, None, lambda: self._ask_size(file))
        if size is None or size <= _PIECE_SIZE:
            self._print_debug(file, f"not split: size from the server: {size}")
            return

        file.size = size
        file.pieces = [
            (start, min(start + _PIECE_SIZE, size))
            for start in range(0, size, _PIECE_SIZE)
        ]

    def _ask_size(self, file: _FileDownload) -> int | None:
        """Returns the size of the file if the server sends it by ranges, from a request for its first byte."""

        requested_at = time.monotonic()

        with self._get_session().get(file.url, stream=True, headers={"Range": "bytes=0-0"}, timeout=_TIMEOUT) as response:
            self._print_debug(file, f"size asked: {_describe_response(response, requested_at)}")

            # An empty file has no first byte.
            if response.status_code == 416:
                return None

            _safely_raise_for_status(response)

            if response.status_code != 206:
                return None

            match = re.fullmatch(r"bytes 0-0/(\d+)", response.headers.get("Content-Range", ""))
            return int(match.group(1)) if match is not None else None

    def _download_piece(
        self,
        file: _FileDownload,
        start: int,
        end: int | None,
    ):
        import requests

        session = self._get_session()
        written = 0

        def download():
            nonlocal written

            headers = {"Range": f"bytes={start}-{end - 1}"} if end is not None else None
            description = headers["Range"] if headers is not None else "whole file"

            requested_at = time.monotonic()
            with session.get(file.url, stream=True, headers=headers, timeout=_TIMEOUT) as response:
                self._print_debug(file, f"{description}: {_describe_response(response, requested_at)}")

                opening_at = time.monotonic()
                self._open(file, response if end is None else None)
                opening_duration = time.monotonic() - opening_at
                writing_duration = 0.0

                progress, temporary_file_path = file.progress, file.temporary_file_path
                assert progress is not None and temporary_file_path is not None

                # A retry rewrites the piece from its start, rather than trusting what was written before the error.
                with self._lock:
                    progress.update(-written)

                written = 0

                _safely_raise_for_status(response)

                if end is not None and response.status_code != 206:
                    raise requests.HTTPError(f"{response.status_code} instead of 206 Partial Content for a range", response=response)

                with open(temporary_file_path, "r+b") as fd:
                    fd.seek(start)

                    for chunk in response.iter_content(chunk_size=_CHUNK_SIZE):
                        if self._stop.is_set():
                            raise _StoppedError()

                        writing_at = time.monotonic()
                        fd.write(chunk)
                        writing_duration += time.monotonic() - writing_at

                        written += len(chunk)

                        with self._lock:
                            progress.update(len(chunk))

            self._print_debug(file, f"{description}: received {_format_speed(written, time.monotonic() - requested_at)}, of which {opening_duration:.1f}s waiting for the temporary file and {writing_duration:.1f}s writing to the disk")

            if end is not None and written != end - start:
                raise _IncompletePieceError(f"{written} bytes received instead of {end - start}")

        self._with_retries(file, f"bytes {start}-{end - 1}" if end is not None else None, download)

    def _open(
        self,
        file: _FileDownload,
        whole_file_response: "requests.Response | None",
    ):
        """
        The first piece of a file to get a response creates its temporary file, at its full size when split, and its progress bar.
        A file of unknown size, downloaded whole, takes the size of the response.
        """

        from tqdm.auto import tqdm

        # Under the lock, so that the other pieces wait for it.
        with self._lock:
            if file.temporary_file_path is not None:
                return

            if file.size is None and whole_file_response is not None and whole_file_response.ok:
                length = whole_file_response.headers.get("Content-Length")
                file.size = int(length) if length is not None else None

            if self._verbose:
                self._logger.info(f"{file.path}: download from {cut_url(file.url)} ({format_size(file.size) if file.size is not None else 'unknown size'})")

            file_name = os.path.basename(file.path)

            os.makedirs(os.path.dirname(file.path) or ".", exist_ok=True)
            os.makedirs(file.parts_directory_path, exist_ok=True)
            descriptor, file.temporary_file_path = mkstemp(prefix=f"{file_name}.part-", dir=file.parts_directory_path)

            with open(descriptor, "wb") as fd:
                if len(file.pieces) > 1:
                    truncating_at = time.monotonic()
                    fd.truncate(file.size)
                    self._print_debug(file, f"temporary file set to {format_size(file.size or 0)} in {time.monotonic() - truncating_at:.2f}s, using {getattr(os.stat(file.temporary_file_path), 'st_blocks', -1) * 512} bytes on the disk")

            file.progress = tqdm(
                total=file.size,
                unit="B",
                unit_scale=True,
                leave=False,
                disable=None if self._progress_bar else True,
            )

    def _with_retries(
        self,
        file: _FileDownload,
        description: str | None,
        action: Callable[[], _T],
    ) -> _T:
        """Retries what a new request may fix: a lost connection, or a server rate limiting or unavailable, waiting longer each time."""

        retry = 0
        while True:
            try:
                return action()
            except Exception as error:
                if retry == self._max_retry or not _is_retryable(error):
                    raise

                retry += 1
                self._logger.warning(f"{file.path}: {f'{description}: ' if description else ''}retrying {retry}/{self._max_retry} because of {error.__class__.__name__}: {str(error) or '(no message)'}")

                if self._stop.wait(min(2 ** (retry - 1), _MAX_RETRY_DELAY)):
                    raise _StoppedError() from error

    def _clean_up(self):
        """Removes what the downloads that did not finish left behind."""

        for file in self._files:
            if file.finished or file.temporary_file_path is None:
                continue

            if file.progress is not None:
                file.progress.close()

            self._remove_temporary_file(file)

    def _remove_temporary_file(self, file: _FileDownload):
        """Also removes the parts directories left empty, up to the root one."""

        if file.temporary_file_path is not None and os.path.exists(file.temporary_file_path):
            os.unlink(file.temporary_file_path)

        directory_path = file.parts_directory_path
        while directory_path.startswith(file.parts_root_path):
            try:
                os.rmdir(directory_path)
            except OSError:
                break

            directory_path = os.path.dirname(directory_path)


def _describe_response(response: "requests.Response", requested_at: float):
    headers = ", ".join(
        f"{name}={response.headers[name]}"
        for name in ("Content-Length", "Content-Range", "Content-Encoding", "Content-Type", "Accept-Ranges", "Server", "CF-Cache-Status", "Age", "CF-Ray", "Via")
        if name in response.headers
    )

    return f"{response.status_code} after {(time.monotonic() - requested_at) * 1000:.0f} ms from {urlsplit(response.url).hostname} ({headers})"


def _format_speed(size: int, duration: float):
    return f"{format_size(size)} in {duration:.1f}s ({size / max(duration, 1e-9) / 1e6:.1f} MB/s)"


def _is_retryable(error: Exception):
    import requests

    if isinstance(error, requests.HTTPError):
        return error.response is not None and (error.response.status_code == 429 or error.response.status_code >= 500)

    return isinstance(error, (requests.ConnectionError, requests.exceptions.ChunkedEncodingError, requests.Timeout, _IncompletePieceError))


def _with_identity_encoding(session: "requests.Session | None"):
    import requests

    if session is None:
        session = requests.Session()

    # With an encoded response, like GitHub's gzip, the length and the range count the encoded bytes while the progress counts the decoded ones
    session.headers["Accept-Encoding"] = "identity"

    return session


def _is_range_signed(url: str):
    """A signed `Range` header must be sent as signed, so the file cannot be split into other ranges."""

    for name, value in parse_qsl(urlsplit(url).query):
        if name.lower().endswith("-signedheaders") and "range" in value.lower().split(";"):
            return True

    return False


def download_files(
    urls: dict[str, str],
    *,
    logger: logging.Logger,
    verbose: bool = False,
    progress_bar: bool = True,
):
    """Downloads each url of `urls`, which are by path."""

    for path, url in urls.items():
        download_file(
            url,
            path,
            logger=logger,
            verbose=verbose,
            progress_bar=progress_bar,
        )


def download_data_files(
    data_directory_path: str,
    data_files: "DataFiles",
    *,
    force: bool,
    logger: logging.Logger,
    verbose: bool = False,
    progress_bar: bool = True,
    delete_other_uncompressed_markers: bool = False,
    check_space: bool = False,
    connections: int = DEFAULT_DOWNLOAD_CONNECTIONS,
) -> dict[str, str]:
    """
    Downloads the data files that are not up to date, and uncompresses the compressed ones.
    Returns the paths of the files given by the server, by key.

    Downloads the files one after another, each large one by pieces, with `connections` connections at once.

    With `check_space`, raises a `NotEnoughSpaceError` before downloading anything if the files are not expected to fit.
    """

    paths = {
        key: os.path.join(data_directory_path, data_file.name)
        for key, data_file in data_files.items()
    }

    if check_space:
        required = _estimate_required_space(data_files, paths, force=force)
        available = shutil.disk_usage(data_directory_path).free

        if required > available:
            raise NotEnoughSpaceError(required, available)

    if delete_other_uncompressed_markers:
        _delete_other_uncompressed_markers(
            data_directory_path,
            expected_marker_paths={
                _to_uncompressed_marker_path(path)
                for path in paths.values()
            },
        )

    downloads: list[_FileDownload] = []
    for key, data_file in data_files.items():
        download = _prepare_data_file(
            data_file,
            paths[key],
            force=force,
            logger=logger,
            verbose=verbose,
            parts_root_path=os.path.join(data_directory_path, _PARTS_DIRECTORY_NAME),
        )

        if download is not None:
            downloads.append(download)

    with _redirect_logging_above_progress_bars(logger, enabled=progress_bar):
        _Downloader(
            downloads,
            connections=connections,
            logger=logger,
            verbose=verbose,
            progress_bar=progress_bar,
        ).run()

    available_paths = {
        key: path
        for key, path in paths.items()
        if data_files[key].size != -1
    }

    downloaded_count = len(downloads)
    up_to_date_count = len(available_paths) - downloaded_count

    if downloaded_count and up_to_date_count:
        summary = f"{downloaded_count} file(s) downloaded, {up_to_date_count} already up to date"
    elif up_to_date_count:
        summary = f"{up_to_date_count} file(s) already up to date"
    else:
        summary = f"{downloaded_count} file(s) downloaded"

    logger.info(f"{data_directory_path}: {summary}")

    return available_paths


def _estimate_required_space(
    data_files: "DataFiles",
    paths: dict[str, str],
    *,
    force: bool,
) -> int:
    """Returns the most space used at any time, since an archive is only deleted once uncompressed, and a previous file once replaced."""

    used = 0
    required = 0

    for key, data_file in data_files.items():
        if data_file.size == -1:
            continue

        path = paths[key]
        marker_path = _to_uncompressed_marker_path(path)

        previous_size = _read_size(path, marker_path)
        ratio = _ESTIMATED_UNCOMPRESSED_RATIO if data_file.compressed else 1

        downloaded = force or previous_size != data_file.size
        if downloaded:
            used += data_file.size
            required = max(required, used)

        if data_file.compressed and (downloaded or not os.path.exists(marker_path)):
            used += int(data_file.size * ratio)
            required = max(required, used)

            used -= data_file.size

        if downloaded and previous_size is not None:
            used -= int(previous_size * ratio)

    return required


def _prepare_data_file(
    data_file: "DataFile",
    path: str,
    *,
    force: bool,
    logger: logging.Logger,
    verbose: bool,
    parts_root_path: str | None = None,
) -> _FileDownload | None:
    """Returns the download to do, if the file is not up to date. Uncompresses an archive that is up to date but was not uncompressed yet."""

    if data_file.size == -1:
        if verbose:
            logger.info(f"{path}: skip, not given by the server")

        return None

    marker_path = _to_uncompressed_marker_path(path)

    def uncompress():
        if os.path.exists(marker_path):
            os.unlink(marker_path)

        if verbose:
            logger.info(f"{path}: uncompress")

        _uncompress_in_place(path, marker_path, data_file.size)

    if force or _read_size(path, marker_path) != data_file.size:
        if not data_file.signed:
            logger.error(f"{path}: signature missing, cannot download the file without being authenticated")
            raise click.Abort()

        return _FileDownload(
            data_file.url,
            path,
            size=data_file.size,
            parts_root_path=parts_root_path,
            on_downloaded=uncompress if data_file.compressed else None,
        )

    if verbose:
        logger.info(f"{path}: already up to date")

    if data_file.compressed and not os.path.exists(marker_path):
        uncompress()

    return None


@contextmanager
def _redirect_logging_above_progress_bars(
    logger: logging.Logger,
    *,
    enabled: bool,
):
    """Otherwise, a message printed during a download, like a retry, is written on the line of its progress bar."""

    if not enabled:
        yield
        return

    from tqdm.auto import tqdm
    from tqdm.contrib.logging import logging_redirect_tqdm

    with logging_redirect_tqdm(loggers=[logger], tqdm_class=tqdm):
        yield


def _to_uncompressed_marker_path(path: str):
    return os.path.join(
        os.path.dirname(path),
        f".{os.path.basename(path)}.uncompressed"
    )


def _delete_other_uncompressed_markers(
    data_directory_path: str,
    *,
    expected_marker_paths: set[str],
):
    for root, _, files in os.walk(data_directory_path, topdown=False):
        for file in files:
            if not (file.startswith(".") and file.endswith(".uncompressed")):
                continue

            path = os.path.join(root, file)
            if path not in expected_marker_paths:
                os.unlink(path)


def _read_size(
    file_path: str,
    marker_file_path: str,
):
    try:
        with open(marker_file_path, "r") as fd:
            content = fd.read()

        return int(content)
    except (FileNotFoundError, ValueError):
        pass

    try:
        return os.stat(file_path).st_size
    except FileNotFoundError:
        pass

    return None


def _uncompress_in_place(
    path: str,
    marker_path: str,
    size: int,
):
    parent_directory_path = os.path.dirname(path)

    with TemporaryDirectory(
        prefix=f"{os.path.basename(path)}.",
        dir=parent_directory_path,
    ) as temporary_directory_path:
        _uncompress(path, temporary_directory_path)

        for name in os.listdir(temporary_directory_path):
            if name in MACOS_HIDDEN_FILES:
                continue

            source_path = os.path.join(temporary_directory_path, name)
            destination_path = os.path.join(parent_directory_path, name)

            if os.path.exists(destination_path):
                if os.path.isdir(destination_path):
                    shutil.rmtree(destination_path)
                else:
                    os.unlink(destination_path)

            shutil.move(source_path, parent_directory_path)

    with open(marker_path, "w") as fd:
        # TODO Should include name of unzipped files as well for later cleanup
        fd.write(str(size))

    os.unlink(path)


def _uncompress(
    zip_file_path: str,
    output_directory_path: str,
):
    unzip = shutil.which("unzip")

    if unzip:
        return_code = subprocess.call([
            unzip,
            "-q",
            "-d", output_directory_path,
            zip_file_path
        ])

        if return_code != 0:
            raise zipfile.BadZipFile(f"unzip failed with code: {return_code}")
    else:
        with zipfile.ZipFile(zip_file_path, "r") as zipfd:
            zipfd.extractall(output_directory_path)


# copied from requests.models.Response.raise_for_status
def _safely_raise_for_status(self: "requests.Response"):
    """Raises :class:`HTTPError`, if one occurred."""

    import requests

    http_error_msg = ""
    if isinstance(self.reason, bytes):
        # We attempt to decode utf-8 first because some servers
        # choose to localize their reason strings. If the string
        # isn't utf-8, we fall back to iso-8859-1 for all other
        # encodings. (See PR #3538)
        try:
            reason = self.reason.decode("utf-8")
        except UnicodeDecodeError:
            reason = self.reason.decode("iso-8859-1")
    else:
        reason = self.reason

    url = self.url
    url = re.sub(r"(X-(Amz|Goog)-[A-Za-z]+=)[^&]*", r"\1(hidden)", url)

    if 400 <= self.status_code < 500:
        http_error_msg = (
            f"{self.status_code} Client Error: {reason} for url: {url}"
        )

    elif 500 <= self.status_code < 600:
        http_error_msg = (
            f"{self.status_code} Server Error: {reason} for url: {url}"
        )

    if http_error_msg:
        raise requests.HTTPError(http_error_msg, response=self)
