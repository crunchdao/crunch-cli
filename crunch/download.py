import logging
import os
import re
import shutil
import subprocess
import time
import zipfile
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Literal, overload
from urllib.parse import unquote, urlsplit

import click

from crunch.constants import MACOS_HIDDEN_FILES
from crunch.external.humanfriendly import format_size
from crunch.utils import Missing, MissingType

if TYPE_CHECKING:
    import requests

    from crunch.api import DataFile, DataFiles

__all__ = [
    "NotEnoughSpaceError",
    "cut_url",
    "download_file",
    "download_files",
    "download_data_files",
]

# The server only gives the size of the archives
_ESTIMATED_UNCOMPRESSED_RATIO = 2.5

_Outcome = Literal["downloaded", "linked", "kept"]


class NotEnoughSpaceError(Exception):

    def __init__(
        self,
        required: int,
        available: int,
        minimum_free_space: int = 0,
    ):
        message = f"{format_size(required)} required, {format_size(available)} available"
        if minimum_free_space:
            message += f", {format_size(minimum_free_space)} to keep free"

        super().__init__(message)

        self.required = required
        self.available = available
        self.minimum_free_space = minimum_free_space


def cut_url(url: str):
    """Without the query, which holds the signature, and with `://` replaced by `:` so that notebooks do not make it a link."""

    try:
        url = url[:url.index("?")]
    except ValueError:
        pass

    return url.replace("://", ":", 1)


def hide_signature(text: str):
    return re.sub(r"(X-(Amz|Goog)-[A-Za-z]+=)[^&\s]*", r"\1(hidden)", text)


def describe_connection_error(error: BaseException) -> str:
    message = hide_signature(str(error))

    return f"{error.__class__.__name__}: {message or '(no message)'}"


def download_file(
    url: str,
    path: str,
    *,
    logger: logging.Logger,
    verbose: bool = False,
    progress_bar: bool = True,
    max_retry: int = 10,
    session: "requests.Session | None" = None,
):
    import requests
    from tqdm.auto import tqdm

    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)

    if session is None:
        session = requests.Session()

    # With an encoded response, like GitHub's gzip, the length and the range count the encoded bytes while the progress counts the decoded ones
    session.headers["Accept-Encoding"] = "identity"

    response = session.get(url, stream=True)

    try:
        _safely_raise_for_status(response)
    except BaseException:
        response.close()

        if verbose:
            logger.info(f"{path}: download from {cut_url(url)}")

        raise

    file_length = response.headers.get("Content-Length")
    file_length = int(file_length) if file_length is not None else None

    if verbose:
        logger.info(f"{path}: download from {cut_url(url)} ({format_size(file_length) if file_length is not None else 'unknown size'})")

    if response.headers.get("Accept-Ranges") != "bytes":
        max_retry = 0

    total_read = 0
    file_name = os.path.basename(path)

    with TemporaryDirectory(
        prefix=f"{file_name}.",
        dir=os.path.dirname(path) or ".",
    ) as temporary_directory_path:
        temporary_file_path = os.path.join(temporary_directory_path, file_name)

        with open(temporary_file_path, "wb") as fd:
            for retry in range(max_retry + 1):
                last = retry == max_retry

                try:
                    response = response or session.get(
                        url,
                        stream=True,
                        headers={
                            # Already for a retry.
                            "Range": f"bytes={total_read}-",
                        },
                        timeout=30,
                    )

                    _safely_raise_for_status(response)

                    with tqdm(
                        initial=total_read,
                        total=file_length,
                        unit="B",
                        unit_scale=True,
                        leave=False,
                        disable=None if progress_bar else True,
                    ) as progress:
                        for chunk in response.iter_content(chunk_size=1024 * 16):
                            chunk_size = len(chunk)
                            total_read += chunk_size

                            progress.update(chunk_size)
                            fd.write(chunk)

                    break
                except requests.exceptions.ConnectionError as error:
                    if last:
                        raise

                    logger.warning(f"{path}: retrying {retry + 1}/{max_retry} at {total_read} bytes because of {describe_connection_error(error)}")
                    time.sleep(1)
                finally:
                    if response is not None:
                        response.close()

                    response = None

        if os.path.exists(path):
            os.unlink(path)

        shutil.move(temporary_file_path, path)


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


@overload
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
    minimum_free_space: int = 0,
) -> dict[str, str]: ...


@overload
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
    minimum_free_space: int = 0,
    data_cache_directory_path: str | None,
) -> tuple[dict[str, str], bool]: ...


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
    minimum_free_space: int = 0,
    data_cache_directory_path: str | None | MissingType = Missing,
) -> dict[str, str] | tuple[dict[str, str], bool]:
    """
    Downloads the data files that are not up to date, and uncompresses the compressed ones.
    Returns the paths of the files given by the server, by key.

    With `data_cache_directory_path`, a file found there at `<domain>/<path>` of its url, with the same size, is linked instead of downloaded.
    When this argument is given, even as `None`, also returns whether a file was taken from the data cache.
    An archive taken from it still counts once uncompressed: its link is deleted, but the archive stays readable in the cache.

    With `check_space`, raises a `NotEnoughSpaceError` before downloading anything if the files are not expected to fit while leaving `minimum_free_space` bytes free.
    Nothing is checked when every file is up to date.
    """

    data_cache_given = data_cache_directory_path is not Missing
    if not data_cache_given:
        data_cache_directory_path = None

    paths = {
        key: os.path.join(data_directory_path, data_file.name)
        for key, data_file in data_files.items()
    }

    if check_space:
        required = _estimate_required_space(data_files, paths, force=force, data_cache_directory_path=data_cache_directory_path)
        available = shutil.disk_usage(data_directory_path).free

        if required and required + minimum_free_space > available:
            raise NotEnoughSpaceError(required, available, minimum_free_space)

    if delete_other_uncompressed_markers:
        _delete_other_uncompressed_markers(
            data_directory_path,
            expected_marker_paths={
                _to_uncompressed_marker_path(path)
                for path in paths.values()
            },
        )

    downloaded_count = 0
    linked_count = 0
    for key, data_file in data_files.items():
        outcome = _download_data_file(
            data_file,
            paths[key],
            force=force,
            logger=logger,
            verbose=verbose,
            progress_bar=progress_bar,
            data_cache_directory_path=data_cache_directory_path,
        )

        if outcome == "downloaded":
            downloaded_count += 1
        elif outcome == "linked":
            linked_count += 1

    available_paths = {
        key: path
        for key, path in paths.items()
        if data_files[key].size != -1
    }

    up_to_date_count = len(available_paths) - downloaded_count - linked_count

    counts = [
        (count, label)
        for count, label in [
            (downloaded_count, "downloaded"),
            (linked_count, "linked from the data cache"),
            (up_to_date_count, "already up to date"),
        ]
        if count
    ] or [(0, "downloaded")]

    (first_count, first_label), *other_counts = counts
    summary = ", ".join([f"{first_count} file(s) {first_label}"] + [f"{count} {label}" for count, label in other_counts])

    logger.info(f"{data_directory_path}: {summary}")

    if not data_cache_given:
        return available_paths

    return available_paths, linked_count > 0


def _estimate_required_space(
    data_files: "DataFiles",
    paths: dict[str, str],
    *,
    force: bool,
    data_cache_directory_path: str | None,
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

        changed = force or previous_size != data_file.size
        linked = changed and _find_cached_path(data_file, data_cache_directory_path, logger=None) is not None
        downloaded = changed and not linked

        if downloaded:
            used += data_file.size
            required = max(required, used)

        if data_file.compressed and (changed or not os.path.exists(marker_path)):
            used += int(data_file.size * ratio)
            required = max(required, used)

            # a linked archive takes no space
            if not linked:
                used -= data_file.size

        if changed and previous_size is not None:
            used -= int(previous_size * ratio)

    return required


def _download_data_file(
    data_file: "DataFile",
    path: str,
    *,
    force: bool,
    logger: logging.Logger,
    verbose: bool,
    progress_bar: bool,
    data_cache_directory_path: str | None = None,
) -> _Outcome:
    if data_file.size == -1:
        if verbose:
            logger.info(f"{path}: skip, not given by the server")

        return "kept"

    marker_path = _to_uncompressed_marker_path(path)

    outcome: _Outcome = "kept"

    changed = force or _read_size(path, marker_path) != data_file.size
    cached_path = _find_cached_path(data_file, data_cache_directory_path, logger=logger) if changed else None

    if cached_path is not None:
        # not logged, even when verbose: the files can be many, and the summary counts them
        if os.path.lexists(path):
            os.unlink(path)

        os.makedirs(os.path.dirname(path), exist_ok=True)
        os.symlink(cached_path, path)
        outcome = "linked"

    elif changed:
        if not data_file.signed:
            logger.error(f"{path}: signature missing, cannot download the file without being authenticated")
            raise click.Abort()

        download_file(
            data_file.url,
            path,
            logger=logger,
            verbose=verbose,
            progress_bar=progress_bar,
        )

        outcome = "downloaded"

    elif verbose:
        logger.info(f"{path}: already up to date")

    if data_file.compressed and (outcome != "kept" or not os.path.exists(marker_path)):
        if os.path.exists(marker_path):
            os.unlink(marker_path)

        if verbose:
            logger.info(f"{path}: uncompress")

        _uncompress_in_place(path, marker_path, data_file.size)

    return outcome


def _find_cached_path(
    data_file: "DataFile",
    data_cache_directory_path: str | None,
    *,
    logger: logging.Logger | None,
) -> str | None:
    """The file in the data cache, at `<domain>/<path>` of its url, if it is there with the same size."""

    if data_cache_directory_path is None:
        return None

    url = urlsplit(data_file.url)
    cached_path = os.path.join(data_cache_directory_path, url.netloc, unquote(url.path).lstrip("/"))

    try:
        cached_size = os.stat(cached_path).st_size
    except FileNotFoundError:
        return None

    if cached_size != data_file.size:
        if logger is not None:
            logger.warning(f"{cached_path}: not the same size in the data cache ({cached_size} bytes instead of {data_file.size})")

        return None

    return cached_path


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

    url = hide_signature(self.url)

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
