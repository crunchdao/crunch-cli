import io
import logging
import os
import tempfile
import threading
import unittest
import zipfile
from contextlib import contextmanager
from functools import partial
from http.server import BaseHTTPRequestHandler, SimpleHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock, patch

import requests
import urllib3
from click.testing import CliRunner

from crunch.api import DataFile
from crunch import utils
from crunch.cli import cli
from crunch.download import NotEnoughSpaceError, cut_url, download_data_files, download_file, download_files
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


class InterruptedDownloadTest(unittest.TestCase):

    INTERRUPTED_AFTER = 16 * 1024
    CONTENT = bytes(range(256)) * 150

    def setUp(self):
        self._directory = tempfile.TemporaryDirectory()
        self._path = os.path.join(self._directory.name, "X_train.parquet")

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _InterruptedRequestHandler)
        self._server.content = self.CONTENT
        self._server.interrupted_after = self.INTERRUPTED_AFTER
        self._server.remaining_interruptions = 0
        self._server.ranges = []
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def tearDown(self):
        self._server.shutdown()
        self._server.server_close()
        self._directory.cleanup()

    def _download(self, *, interruptions: int, max_retry: int = 10):
        self._server.remaining_interruptions = interruptions

        with patch("crunch.download.time.sleep") as sleep:
            download_file(
                f"http://127.0.0.1:{self._server.server_address[1]}/X_train.parquet",
                self._path,
                logger=logging.getLogger(_LOGGER_NAME),
                progress_bar=False,
                max_retry=max_retry,
            )

        with open(self._path, "rb") as fd:
            self.assertEqual(self.CONTENT, fd.read())

        return [call.args[0] for call in sleep.call_args_list]

    def test_resume(self):
        delays = self._download(interruptions=2)

        self.assertEqual([None, f"bytes={self.INTERRUPTED_AFTER}-", f"bytes={self.INTERRUPTED_AFTER * 2}-"], self._server.ranges)
        self.assertEqual([1, 2], delays)

    def test_resume_when_closed_without_error(self):
        # Same as urllib3 before version 2
        with patch("urllib3.response.HTTPResponse._error_catcher", _ignore_errors):
            self._download(interruptions=2)

        self.assertEqual([None, f"bytes={self.INTERRUPTED_AFTER}-", f"bytes={self.INTERRUPTED_AFTER * 2}-"], self._server.ranges)

    def test_too_many_interruptions(self):
        with self.assertRaises(requests.RequestException):
            self._download(interruptions=2, max_retry=1)

        self.assertFalse(os.path.exists(self._path))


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

    def _download(self, *, verbose: bool = False, force: bool = False):
        logger = logging.getLogger(_LOGGER_NAME)

        with self.assertLogs(logger) as logs:
            paths = download_data_files(
                self._data_directory.name,
                self._data_files,
                force=force,
                logger=logger,
                verbose=verbose,
                progress_bar=False,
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

    def test_verbose(self):
        _, messages = self._download(verbose=True)

        self.assertEqual(
            [
                f"{os.path.join('data', 'X_train.parquet')}: download from http:127.0.0.1:{self._server.server_address[1]}/competitions/structural-break/X_train.parquet (10 bytes)",
                f"{os.path.join('data', 'y_train.zip')}: download from http:127.0.0.1:{self._server.server_address[1]}/competitions/structural-break/y_train.zip ({self._archive_size} bytes)",
                f"{os.path.join('data', 'y_train.zip')}: uncompress",
                f"{os.path.join('data', 'X_test.parquet')}: skip, not given by the server",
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


class SpaceCheckTest(unittest.TestCase):

    def setUp(self):
        self._data_directory = tempfile.TemporaryDirectory()

    def tearDown(self):
        self._data_directory.cleanup()

    def _write(self, name: str, content: bytes):
        with open(os.path.join(self._data_directory.name, name), "wb") as fd:
            fd.write(content)

    def _download(self, data_files: dict[str, int], *, available: int, force: bool = False):
        with patch("crunch.download.shutil.disk_usage", return_value=Mock(free=available)), patch("crunch.download.download_file") as download_file:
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
                download_file.assert_not_called()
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


class _InterruptedRequestHandler(BaseHTTPRequestHandler):

    def do_GET(self) -> None:
        requested_range = self.headers.get("Range")
        self.server.ranges.append(requested_range)

        start = int(requested_range.removeprefix("bytes=").removesuffix("-")) if requested_range else 0
        content = self.server.content[start:]

        self.send_response(206 if requested_range else 200)
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()

        if self.server.remaining_interruptions:
            self.server.remaining_interruptions -= 1
            content = content[:self.server.interrupted_after]

        self.wfile.write(content)

    def log_message(self, format: str, *args: object) -> None:
        pass


@contextmanager
def _ignore_errors(response: object):
    try:
        yield
    except urllib3.exceptions.IncompleteRead:
        pass


class _QuietRequestHandler(SimpleHTTPRequestHandler):

    def translate_path(self, path: str) -> str:
        return super().translate_path("/" + path.rsplit("/", 1)[-1])

    def log_message(self, format: str, *args: object) -> None:
        pass
