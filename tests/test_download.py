import io
import logging
import os
import tempfile
import threading
import unittest
import zipfile
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from unittest.mock import Mock, patch

import requests
from click.testing import CliRunner

from crunch.api import DataFile
from crunch import utils
from crunch.cli import cli
from crunch.download import NotEnoughSpaceError, cut_url, download_data_files, download_file, download_files
from crunch.download import _is_range_signed  # pyright: ignore[reportPrivateUsage]
from crunch.downloader import prepare_all, save_all

_LOGGER_NAME = "test_download"


class CutUrlTest(unittest.TestCase):

    def test_regular(self):
        self.assertEqual("http:google.com/search", cut_url("http://google.com/search"))
        self.assertEqual("https:google.com/search", cut_url("https://google.com/search"))

    def test_remove_query(self):
        self.assertEqual("http:google.com/search", cut_url("http://google.com/search?q=hello"))
        self.assertEqual("https:google.com/search", cut_url("https://google.com/search?q=hello"))

    def test_keep_double(self):
        self.assertEqual("http:google.com//search//a", cut_url("http://google.com//search//a?q=hello"))
        self.assertEqual("https:google.com//search//a", cut_url("https://google.com//search//a?q=hello"))


class DownloadFileTest(unittest.TestCase):

    def test_signature_is_hidden(self):
        with self.assertRaises(requests.HTTPError) as context:
            download_file(
                "https://crunchdao--competition--production.s3.amazonaws.com/file?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20260823T205142Z&X-Amz-SignedHeaders=host&X-Amz-Credential=AAAA&X-Amz-Expires=7200&X-Amz-Signature=BBBB",
                "/dev/null",
                logger=logging.getLogger(_LOGGER_NAME),
            )

        self.assertEqual("403 Client Error: Forbidden for url: https://crunchdao--competition--production.s3.amazonaws.com/file?X-Amz-Algorithm=(hidden)&X-Amz-Date=(hidden)&X-Amz-SignedHeaders=(hidden)&X-Amz-Credential=(hidden)&X-Amz-Expires=(hidden)&X-Amz-Signature=(hidden)", str(context.exception))


class DownloadDataFilesTest(unittest.TestCase):

    def setUp(self):
        self._served_directory = tempfile.TemporaryDirectory()
        self._data_directory = tempfile.TemporaryDirectory()

        with open(os.path.join(self._served_directory.name, "X_train.parquet"), "wb") as fd:
            fd.write(b"x" * 10)

        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as zip_file:
            zip_file.writestr("y_train.parquet", b"y" * 5)

        self._archive_size = len(archive.getvalue())
        with open(os.path.join(self._served_directory.name, "y_train.zip"), "wb") as fd:
            fd.write(archive.getvalue())

        handler = partial(_QuietRequestHandler, directory=self._served_directory.name)
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

        base_url = f"http://127.0.0.1:{self._server.server_address[1]}/competitions/structural-break"
        self._data_files = {
            "X_train": DataFile(name="X_train.parquet", url=f"{base_url}/X_train.parquet", size=10, signed=True, compressed=False),
            "y_train": DataFile(name="y_train.zip", url=f"{base_url}/y_train.zip", size=self._archive_size, signed=True, compressed=True),
            "X_test": DataFile(name="X_test.parquet", url=f"{base_url}/X_test.parquet", size=-1, signed=True, compressed=False),
        }

    def tearDown(self):
        self._server.shutdown()
        self._server.server_close()
        self._served_directory.cleanup()
        self._data_directory.cleanup()

    def _download(self, *, verbose: bool = False, force: bool = False, connections: int = 1):
        logger = logging.getLogger(_LOGGER_NAME)

        with self.assertLogs(logger) as logs:
            paths = download_data_files(
                self._data_directory.name,
                self._data_files,
                force=force,
                logger=logger,
                verbose=verbose,
                progress_bar=False,
                connections=connections,
            )

        return paths, [record.getMessage().replace(self._data_directory.name, "data") for record in logs.records]

    def test_quiet_by_default(self):
        paths, messages = self._download()

        self.assertEqual(["data: 2 file(s) downloaded"], messages)
        self.assertEqual({"X_train", "y_train"}, set(paths.keys()))

        with open(os.path.join(self._data_directory.name, "y_train.parquet"), "rb") as fd:
            self.assertEqual(b"y" * 5, fd.read())

        self.assertFalse(os.path.exists(paths["y_train"]))

    def test_already_up_to_date(self):
        self._download()
        _, messages = self._download()

        self.assertEqual(["data: 2 file(s) already up to date"], messages)

    def test_partially_up_to_date(self):
        paths, _ = self._download()
        os.unlink(paths["X_train"])

        _, messages = self._download()

        self.assertEqual(["data: 1 file(s) downloaded, 1 already up to date"], messages)

    def test_force(self):
        self._download()
        _, messages = self._download(force=True)

        self.assertEqual(["data: 2 file(s) downloaded"], messages)

    def test_parts_directory(self):
        self._data_files = {
            "X_train": DataFile(name="nested/X_train.parquet", url=self._data_files["X_train"].url, size=10, signed=True, compressed=False),
        }

        with patch("crunch.download.mkstemp", wraps=tempfile.mkstemp) as mocked_mkstemp:
            paths, _ = self._download()

        self.assertEqual(os.path.join(self._data_directory.name, ".parts", "nested"), mocked_mkstemp.call_args.kwargs["dir"])
        self.assertEqual("X_train.parquet.part-", mocked_mkstemp.call_args.kwargs["prefix"])

        self.assertEqual(["nested"], os.listdir(self._data_directory.name))
        self.assertEqual(["X_train.parquet"], os.listdir(os.path.dirname(paths["X_train"])))

    def test_connections(self):
        paths, messages = self._download(connections=4)

        self.assertEqual(["data: 2 file(s) downloaded"], messages)

        with open(paths["X_train"], "rb") as fd:
            self.assertEqual(b"x" * 10, fd.read())

        with open(os.path.join(self._data_directory.name, "y_train.parquet"), "rb") as fd:
            self.assertEqual(b"y" * 5, fd.read())

    def test_verbose(self):
        _, messages = self._download(verbose=True)

        self.assertEqual(
            [
                f"{os.path.join('data', 'X_test.parquet')}: skip, not given by the server",
                f"{os.path.join('data', 'X_train.parquet')}: download from http:127.0.0.1:{self._server.server_address[1]}/competitions/structural-break/X_train.parquet (10 bytes)",
                f"{os.path.join('data', 'y_train.zip')}: download from http:127.0.0.1:{self._server.server_address[1]}/competitions/structural-break/y_train.zip ({self._archive_size} bytes)",
                f"{os.path.join('data', 'y_train.zip')}: uncompress",
                "data: 2 file(s) downloaded",
            ],
            messages,
        )


    def test_download_files(self):
        path = os.path.join(self._data_directory.name, "nested", "X_train.parquet")

        download_files(
            {path: self._data_files["X_train"].url},
            logger=logging.getLogger(_LOGGER_NAME),
            progress_bar=False,
        )

        with open(path, "rb") as fd:
            self.assertEqual(b"x" * 10, fd.read())


    def test_deprecated_save_all(self):
        printed: list[str] = []

        with self.assertWarns(DeprecationWarning):
            prepared_data_files = prepare_all(self._data_directory.name, self._data_files)

        with self.assertWarns(DeprecationWarning):
            paths = save_all(prepared_data_files, False, printed.append, progress_bar=False)

        self.assertEqual({"X_train", "y_train"}, set(paths.keys()))
        self.assertEqual(4, len(printed))

        with open(os.path.join(self._data_directory.name, "y_train.parquet"), "rb") as fd:
            self.assertEqual(b"y" * 5, fd.read())

    def test_deprecated_utils_download(self):
        path = os.path.join(self._data_directory.name, "X_train.parquet")
        printed: list[str] = []

        with self.assertWarns(DeprecationWarning):
            utils.download(self._data_files["X_train"].url, path, print=printed.append, progress_bar=False)

        self.assertEqual(1, len(printed))

        with open(path, "rb") as fd:
            self.assertEqual(b"x" * 10, fd.read())


@patch("crunch.download._PIECE_SIZE", 512)
@patch("crunch.download._CHUNK_SIZE", 64)
@patch("crunch.download._MAX_RETRY_DELAY", 0)
class DownloadPiecesTest(unittest.TestCase):
    """With pieces of 512 bytes, the first file is split into 4 pieces, and the second one fits in one."""

    def setUp(self):
        self._served_directory = tempfile.TemporaryDirectory()
        self._data_directory = tempfile.TemporaryDirectory()

        self._contents = {
            "X_train.parquet": bytes(range(256)) * 8,
            "y_train.parquet": bytes(reversed(range(256))) * 2,
        }

        for name, content in self._contents.items():
            with open(os.path.join(self._served_directory.name, name), "wb") as fd:
                fd.write(content)

        self._ranges: list[tuple[str, str | None]] = []
        self._failures = _Failures()
        handler = partial(_RangeRequestHandler, directory=self._served_directory.name, ranges=self._ranges, failures=self._failures)
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

        self._base_url = f"http://127.0.0.1:{self._server.server_address[1]}"
        self._url = f"{self._base_url}/X_train.parquet"
        self._path = os.path.join(self._data_directory.name, "X_train.parquet")

    def tearDown(self):
        self._server.shutdown()
        self._server.server_close()
        self._served_directory.cleanup()
        self._data_directory.cleanup()

    def _download(self, url: str, connections: int):
        download_file(
            url,
            self._path,
            logger=logging.getLogger(_LOGGER_NAME),
            progress_bar=False,
            connections=connections,
        )

        with open(self._path, "rb") as fd:
            return fd.read()

    def _range_headers(self, name: str = "X_train.parquet"):
        return [range_header for requested_name, range_header in self._ranges if requested_name == name]

    def test_large_file_is_split(self):
        self.assertEqual(self._contents["X_train.parquet"], self._download(self._url, connections=4))

        range_headers = self._range_headers()
        self.assertEqual("bytes=0-0", range_headers[0])
        self.assertEqual(_SPLIT_RANGE_HEADERS, sorted(range_headers[1:], key=_range_start))

    def test_one_connection(self):
        self.assertEqual(self._contents["X_train.parquet"], self._download(self._url, connections=1))

        self.assertEqual([None], self._range_headers())

    def test_range_is_signed(self):
        url = f"{self._url}?X-Amz-SignedHeaders=host%3Brange&X-Amz-Signature=AAAA"

        self.assertEqual(self._contents["X_train.parquet"], self._download(url, connections=4))

        self.assertEqual([None], self._range_headers())

    def test_small_file_is_not_asked_for_its_size(self):
        logger = logging.getLogger(_LOGGER_NAME)
        data_files = {
            name: DataFile(name=name, url=f"{self._base_url}/{name}", size=len(content), signed=True, compressed=False)
            for name, content in self._contents.items()
        }

        with self.assertLogs(logger):
            paths = download_data_files(self._data_directory.name, data_files, force=False, logger=logger, progress_bar=False, connections=4)

        for name, content in self._contents.items():
            with open(paths[name], "rb") as fd:
                self.assertEqual(content, fd.read())

        self.assertEqual(["bytes=0-0"] + _SPLIT_RANGE_HEADERS, sorted(self._range_headers(), key=_range_start))
        self.assertEqual([None], self._range_headers("y_train.parquet"))

    def test_server_error_is_retried(self):
        self._failures.status, self._failures.count = 503, 2

        with self.assertLogs(_LOGGER_NAME, logging.WARNING) as logs:
            self.assertEqual(self._contents["X_train.parquet"], self._download(self._url, connections=4))

        self.assertEqual(2, len(logs.records))
        self.assertIn("retrying 1/10 because of HTTPError: 503 Server Error", logs.output[0])

    def test_incomplete_piece_is_downloaded_again(self):
        self._failures.truncated_count = 1

        with self.assertLogs(_LOGGER_NAME, logging.WARNING) as logs:
            self.assertEqual(self._contents["X_train.parquet"], self._download(self._url, connections=4))

        self.assertEqual(1, len(logs.records))
        self.assertIn("because of _IncompletePieceError: 502 bytes received instead of 512", logs.output[0])

    def test_failed_piece_is_not_moved_into_place(self):
        self._failures.status, self._failures.count = 403, 1

        with self.assertRaises(requests.HTTPError):
            self._download(self._url, connections=4)

        self.assertEqual([], os.listdir(self._data_directory.name))


_SPLIT_RANGE_HEADERS = ["bytes=0-511", "bytes=512-1023", "bytes=1024-1535", "bytes=1536-2047"]


def _range_start(range_header: str | None):
    assert range_header is not None

    start, end = range_header.removeprefix("bytes=").split("-")
    return int(start), int(end)


class IsRangeSignedTest(unittest.TestCase):

    def test_not_signed(self):
        self.assertFalse(_is_range_signed("https://example.com/file"))
        self.assertFalse(_is_range_signed("https://example.com/file?X-Amz-SignedHeaders=host&X-Amz-Signature=AAAA"))

    def test_signed(self):
        self.assertTrue(_is_range_signed("https://example.com/file?X-Amz-SignedHeaders=host%3Brange&X-Amz-Signature=AAAA"))
        self.assertTrue(_is_range_signed("https://example.com/file?X-Goog-SignedHeaders=host;range"))


class SpaceCheckTest(unittest.TestCase):

    def setUp(self):
        self._data_directory = tempfile.TemporaryDirectory()

    def tearDown(self):
        self._data_directory.cleanup()

    def _write(self, name: str, content: bytes):
        with open(os.path.join(self._data_directory.name, name), "wb") as fd:
            fd.write(content)

    def _download(self, data_files: dict[str, int], *, available: int, force: bool = False):
        with patch("crunch.download.shutil.disk_usage", return_value=Mock(free=available)), patch("crunch.download._Downloader.run") as run:
            try:
                download_data_files(
                    self._data_directory.name,
                    {
                        name: DataFile(name=name, url=f"https://example.com/{name}", size=size, signed=True, compressed=name.endswith(".zip"))
                        for name, size in data_files.items()
                    },
                    force=force,
                    logger=logging.getLogger(_LOGGER_NAME),
                    check_space=True,
                )
            except NotEnoughSpaceError:
                run.assert_not_called()
                raise

    def _assert_required(self, expected: int, data_files: dict[str, int], *, force: bool = False):
        with self.assertRaises(NotEnoughSpaceError) as context:
            self._download(data_files, available=-1, force=force)

        self.assertEqual(expected, context.exception.required)

    def test_enough_space(self):
        self._download({"X.parquet": 10, "y.parquet": 20}, available=30)

    def test_not_enough_space(self):
        with self.assertRaises(NotEnoughSpaceError) as context:
            self._download({"X.parquet": 10_000_000, "y.parquet": 20_000_000}, available=29_999_999)

        self.assertEqual("30 MB required, 30 MB available", str(context.exception))

    def test_archive_is_kept_until_uncompressed(self):
        self._assert_required(100 + 250, {"X.zip": 100})

    def test_archive_is_deleted_before_the_next_file(self):
        self._assert_required(250 + 100 + 250, {"X.zip": 100, "y.zip": 100})
        self._assert_required(100 + 250, {"X.zip": 100, "y.parquet": 50})

    def test_not_given_by_the_server(self):
        self._assert_required(10, {"X.parquet": 10, "y.parquet": -1})

    def test_already_up_to_date(self):
        self._write("X.parquet", b"x" * 10)
        self._write(".y.zip.uncompressed", b"100")

        self._assert_required(0, {"X.parquet": 10, "y.zip": 100})

    def test_downloaded_but_not_uncompressed(self):
        self._write("X.zip", b"x" * 100)

        self._assert_required(250, {"X.zip": 100})

    def test_force_replaces_the_previous_files(self):
        self._write("X.parquet", b"x" * 10)
        self._write(".y.zip.uncompressed", b"100")

        self._assert_required(10, {"X.parquet": 10}, force=True)
        self._assert_required(100 + 250, {"X.parquet": 10, "y.zip": 100, "z.parquet": 300}, force=True)


class SpaceCheckCommandTest(unittest.TestCase):

    def _invoke(self, *arguments: str):
        error = NotEnoughSpaceError(30_000_000, 10_000_000)

        with (
            patch("crunch.command.init.init"),
            patch("crunch.command.setup.setup"),
            patch("crunch.cli._open_repository"),
            patch("crunch.command.download.download", side_effect=error) as download,
        ):
            result = CliRunner().invoke(cli, arguments)

        download.assert_called_once()
        self.assertIn("Not enough space to download the data: about 30 MB required, 10 MB available.", result.output)

        return result, download

    def test_setup_is_not_blocked(self):
        for command in ("init", "setup"):
            with self.subTest(command):
                result, _ = self._invoke(command, "--token", "token", "synth", "default")

                self.assertEqual(0, result.exit_code)
                self.assertIn("Free some space, then run `crunch download`.", result.output)
                self.assertIn("Success!", result.output)

    def test_setup_notebook_is_not_blocked(self):
        result, _ = self._invoke("setup-notebook", "synth", "token")

        self.assertEqual(0, result.exit_code)
        self.assertIn("Free some space, then run `!crunch download`.", result.output)
        self.assertIn("Success!", result.output)

    def test_download_fails(self):
        result, download = self._invoke("download")

        self.assertEqual(1, result.exit_code)
        self.assertIn("--skip-space-check", result.output)
        self.assertTrue(download.call_args.kwargs["check_space"])

    def test_download_can_skip_the_check(self):
        _, download = self._invoke("download", "--skip-space-check")

        self.assertFalse(download.call_args.kwargs["check_space"])


class _QuietRequestHandler(SimpleHTTPRequestHandler):

    def translate_path(self, path: str) -> str:
        return super().translate_path("/" + path.rsplit("/", 1)[-1])

    def log_message(self, format: str, *args: object) -> None:
        pass


class _Failures:
    """For the pieces, not the request asking for the size: answers `count` of them with `status`, then cuts `truncated_count` of them 10 bytes short."""

    def __init__(self):
        self.lock = threading.Lock()
        self.status = 500
        self.count = 0
        self.truncated_count = 0


class _RangeRequestHandler(_QuietRequestHandler):
    """`SimpleHTTPRequestHandler` ignores the `Range` header."""

    def __init__(self, *args: Any, ranges: list[tuple[str, str | None]], failures: _Failures, **kwargs: Any):
        self._ranges = ranges
        self._failures = failures

        super().__init__(*args, **kwargs)

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        range_header = self.headers.get("Range")
        self._ranges.append((path.rsplit("/", 1)[-1], range_header))

        with open(self.translate_path(path), "rb") as fd:
            content = fd.read()

        truncated = False
        if range_header not in (None, "bytes=0-0"):
            with self._failures.lock:
                if self._failures.count:
                    self._failures.count -= 1
                    self.send_error(self._failures.status)
                    return

                if self._failures.truncated_count:
                    self._failures.truncated_count -= 1
                    truncated = True

        if range_header is None:
            self.send_response(200)
        else:
            start, end = range_header.removeprefix("bytes=").split("-")
            start, end = int(start), int(end) if end else len(content) - 1

            self.send_response(206)
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(content)}")
            content = content[start:end + 1]

        if truncated:
            content = content[:-10]

        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()

        try:
            for start in range(0, len(content), 64):
                self.wfile.write(content[start:start + 64])
        except ConnectionError:
            pass
