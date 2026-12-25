import io
import logging
import os
import shutil
import sys
import tempfile
import threading
import unittest
import zipfile
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock, patch

import requests
from click.testing import CliRunner

from crunch.api import DataFile
from crunch import utils
from crunch.cli import cli
from crunch.download import NotEnoughSpaceError, cut_url, describe_connection_error, download_data_files, download_file, download_files
from crunch.downloader import prepare_all, save_all

_LOGGER_NAME = "test_download"

_needs_links = unittest.skipIf(sys.platform == "win32", "the data cache uses links, and `:` in folder names")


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


class DescribeConnectionErrorTest(unittest.TestCase):

    def test_interrupted_upload(self):
        error = requests.exceptions.SSLError("HTTPSConnectionPool(host='bucket', port=443): Max retries exceeded with url: /uploads/id?partNumber=1&X-Amz-Credential=key&X-Amz-Signature=secret (Caused by SSLError())")

        self.assertEqual("SSLError: HTTPSConnectionPool(host='bucket', port=443): Max retries exceeded with url: /uploads/id?partNumber=1&X-Amz-Credential=(hidden)&X-Amz-Signature=(hidden) (Caused by SSLError())", describe_connection_error(error))

    def test_no_message(self):
        self.assertEqual("TimeoutError: (no message)", describe_connection_error(TimeoutError()))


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


    def _cached_path(self, name: str):
        """Where a served file is in the data cache: at `<domain>/<path>` of its url."""

        return os.path.join(self._data_cache_directory.name, f"127.0.0.1:{self._server.server_address[1]}", "competitions", "structural-break", name)

    def _cache(self, *names: str):
        self._data_cache_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self._data_cache_directory.cleanup)

        for name in names:
            cached_path = self._cached_path(name)
            os.makedirs(os.path.dirname(cached_path), exist_ok=True)
            shutil.copyfile(os.path.join(self._served_directory.name, name), cached_path)

    def _download_with_cache(self, *, verbose: bool = False):
        logger = logging.getLogger(_LOGGER_NAME)

        with self.assertLogs(logger) as logs:
            paths, data_cache_used = download_data_files(
                self._data_directory.name,
                self._data_files,
                force=False,
                logger=logger,
                verbose=verbose,
                progress_bar=False,
                data_cache_directory_path=self._data_cache_directory.name,
            )

        return paths, data_cache_used, [record.getMessage().replace(self._data_directory.name, "data") for record in logs.records]

    @_needs_links
    def test_data_cache(self):
        self._cache("X_train.parquet", "y_train.zip")

        # nothing can be downloaded anymore
        self._server.shutdown()

        paths, data_cache_used, messages = self._download_with_cache(verbose=True)

        self.assertEqual(
            [
                f"{os.path.join('data', 'y_train.zip')}: uncompress",
                f"{os.path.join('data', 'X_test.parquet')}: skip, not given by the server",
                "data: 2 file(s) linked from the data cache",
            ],
            messages,
        )

        self.assertTrue(data_cache_used)
        self.assertTrue(os.path.islink(paths["X_train"]))

        # uncompressed from the link, which is then deleted, but not the cached archive
        with open(os.path.join(self._data_directory.name, "y_train.parquet"), "rb") as fd:
            self.assertEqual(b"y" * 5, fd.read())

        self.assertFalse(os.path.lexists(paths["y_train"]))
        self.assertTrue(os.path.exists(self._cached_path("y_train.zip")))

        _, data_cache_used, messages = self._download_with_cache()
        self.assertEqual(["data: 2 file(s) already up to date"], messages)
        self.assertFalse(data_cache_used)

    @_needs_links
    def test_data_cache_archive_only(self):
        self._cache("y_train.zip")
        del self._data_files["X_train"]

        paths, data_cache_used, messages = self._download_with_cache()

        # the link is gone once uncompressed, but the archive stays readable in the cache
        self.assertEqual(["data: 1 file(s) linked from the data cache"], messages)
        self.assertFalse(os.path.lexists(paths["y_train"]))
        self.assertTrue(data_cache_used)

    def test_data_cache_without_it(self):
        logger = logging.getLogger(_LOGGER_NAME)

        # not given: only the paths, as before
        paths = download_data_files(self._data_directory.name, self._data_files, force=False, logger=logger, progress_bar=False)
        self.assertEqual({"X_train", "y_train"}, set(paths))

        # given as None: the same, with the flag
        paths, data_cache_used = download_data_files(self._data_directory.name, self._data_files, force=False, logger=logger, progress_bar=False, data_cache_directory_path=None)
        self.assertEqual({"X_train", "y_train"}, set(paths))
        self.assertFalse(data_cache_used)

    @_needs_links
    def test_data_cache_partial(self):
        self._cache("X_train.parquet")

        _, data_cache_used, messages = self._download_with_cache()

        self.assertEqual(["data: 1 file(s) downloaded, 1 linked from the data cache"], messages)
        self.assertTrue(data_cache_used)

    @_needs_links
    def test_data_cache_other_size(self):
        self._cache("X_train.parquet")
        cached_path = self._cached_path("X_train.parquet")
        with open(cached_path, "ab") as fd:
            fd.write(b"more")

        paths, data_cache_used, messages = self._download_with_cache()

        self.assertFalse(data_cache_used)
        self.assertEqual([f"{cached_path}: not the same size in the data cache (14 bytes instead of 10)", "data: 2 file(s) downloaded"], messages)
        self.assertFalse(os.path.islink(paths["X_train"]))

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

    def _download(self, data_files: dict[str, int], *, available: int, force: bool = False, minimum_free_space: int = 0):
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
                    minimum_free_space=minimum_free_space,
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

    def test_minimum_free_space(self):
        self._download({"X.parquet": 10_000_000, "y.parquet": 20_000_000}, available=80_000_000, minimum_free_space=50_000_000)

        with self.assertRaises(NotEnoughSpaceError) as context:
            self._download({"X.parquet": 10_000_000, "y.parquet": 20_000_000}, available=79_999_999, minimum_free_space=50_000_000)

        self.assertEqual(50_000_000, context.exception.minimum_free_space)
        self.assertEqual("30 MB required, 80 MB available, 50 MB to keep free", str(context.exception))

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

        # Nothing to download, so nothing to check, even below the minimum
        self._download({"X.parquet": 10, "y.zip": 100}, available=0, minimum_free_space=1_000)

    def test_downloaded_but_not_uncompressed(self):
        self._write("X.zip", b"x" * 100)

        self._assert_required(250, {"X.zip": 100})

    def test_data_cache_takes_no_space(self):
        data_cache_directory = tempfile.TemporaryDirectory()
        self.addCleanup(data_cache_directory.cleanup)

        os.makedirs(os.path.join(data_cache_directory.name, "example.com"))
        for name, size in {"X.parquet": 10, "y.zip": 100}.items():
            with open(os.path.join(data_cache_directory.name, "example.com", name), "wb") as fd:
                fd.write(b"x" * size)

        data_files = {
            name: DataFile(name=name, url=f"https://example.com/{name}", size=size, signed=True, compressed=name.endswith(".zip"))
            for name, size in {"X.parquet": 10, "y.zip": 100, "z.parquet": 300}.items()
        }

        with patch("crunch.download.shutil.disk_usage", return_value=Mock(free=-1)), self.assertRaises(NotEnoughSpaceError) as context:
            download_data_files(self._data_directory.name, data_files, force=False, logger=logging.getLogger(_LOGGER_NAME), check_space=True, data_cache_directory_path=data_cache_directory.name)

        # only the uncompressed archive and the file not in the cache
        self.assertEqual(250 + 300, context.exception.required)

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
