import json
import logging
import unittest
import urllib.error
import urllib.request
from typing import Any
from unittest import mock

import requests

from crunch.runner.package_index import PackageIndex, parse_date, parse_links

SNAPSHOT_URL = "https://packagemanager.posit.co/pypi/2026-01-11/simple/"


def _file(filename: str, upload_time: str | None, yanked: bool | str = False) -> dict[str, Any]:
    file: dict[str, Any] = {"filename": filename, "url": f"https://files/{filename}", "hashes": {}, "yanked": yanked}
    if upload_time is not None:
        file["upload-time"] = upload_time

    return file


def _project(versions: list[str], files: list[dict[str, Any]]) -> str:
    return json.dumps({"versions": versions, "files": files})


class PackageIndexTest(unittest.TestCase):

    def setUp(self):
        self.pages: dict[str, str | int] = {
            "https://wheels.crunchdao.com/simple/": '<a href="/simple/vigra/">vigra</a>',
        }
        self.requested_urls: list[str] = []

        patcher = mock.patch.object(requests.Session, "get", side_effect=self._get)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _get(self, url: str, **_: Any) -> requests.Response:
        self.requested_urls.append(url)
        page = self.pages.get(url, 404)

        response = requests.Response()
        response.url = url
        response.encoding = "utf-8"
        response.status_code = page if isinstance(page, int) else 200
        response._content = b"" if isinstance(page, int) else page.encode()  # pyright: ignore[reportPrivateUsage]
        return response

    def _list(self, name: str, *, date: str | None = "2026-01-10T12:00:00Z", requirement_lines: list[str] | None = None) -> dict[str, bool | str]:
        with PackageIndex(
            date=parse_date(date) if date else None,
            requirement_lines=requirement_lines or [],
            logger=logging.getLogger("test"),
        ) as package_index:
            with urllib.request.urlopen(f"{package_index.url}{name}/") as response:
                self.assertEqual("application/vnd.pypi.simple.v1+json", response.headers["Content-Type"])
                body = json.load(response)

        return {
            file["filename"]: file.get("yanked", False)
            for file in body["files"]
        }

    def _assert_status(self, expected: int, name: str):
        with self.assertRaises(urllib.error.HTTPError) as context:
            self._list(name)

        self.assertEqual(expected, context.exception.code)

    def test_files_uploaded_later_are_hidden(self):
        self.pages["https://pypi.org/simple/numpy/"] = _project(["1.0", "2.0", "3.0"], [
            _file("numpy-1.0.tar.gz", "2025-01-01T00:00:00.123456Z"),
            _file("numpy-2.0.tar.gz", "2026-01-10T12:00:01Z"),
            _file("numpy-3.0.tar.gz", None),
        ])

        self.assertEqual({"numpy-1.0.tar.gz": False}, self._list("numpy"))
        self.assertFalse(any("posit" in url for url in self.requested_urls))

    def test_everything_is_listed_without_a_date(self):
        self.pages["https://pypi.org/simple/numpy/"] = _project(["1.0", "2.0"], [
            _file("numpy-1.0.tar.gz", "2025-01-01T00:00:00Z", yanked="broken"),
            _file("numpy-2.0.tar.gz", "2026-12-01T00:00:00Z"),
        ])

        self.assertEqual({"numpy-1.0.tar.gz": "broken", "numpy-2.0.tar.gz": False}, self._list("numpy", date=None))
        self.assertFalse(any("posit" in url for url in self.requested_urls))

    def test_yanked_state_comes_from_the_next_day(self):
        self.pages["https://pypi.org/simple/numpy/"] = _project(["1.0", "2.0", "3.0"], [
            _file("numpy-1.0.tar.gz", "2025-01-01T00:00:00Z", yanked="broken later"),
            _file("numpy-2.0.tar.gz", "2025-01-02T00:00:00Z", yanked="already broken"),
            _file("numpy-3.0.tar.gz", "2025-01-03T00:00:00Z", yanked="unknown by the snapshot"),
        ])
        self.pages[f"{SNAPSHOT_URL}numpy/"] = _project(["1.0", "2.0"], [
            _file("numpy-1.0.tar.gz", "2025-01-01T00:00:00Z"),
            _file("numpy-2.0.tar.gz", "2025-01-02T00:00:00Z", yanked=True),
        ])

        self.assertEqual({
            "numpy-1.0.tar.gz": False,
            "numpy-2.0.tar.gz": True,
            "numpy-3.0.tar.gz": "unknown by the snapshot",
        }, self._list("numpy"))

    def test_current_state_without_a_snapshot(self):
        self.pages["https://pypi.org/simple/numpy/"] = _project(["1.0"], [
            _file("numpy-1.0.tar.gz", "2025-01-01T00:00:00Z", yanked="broken"),
        ])

        for status in (404, 503):
            with self.subTest(status):
                self.pages[f"{SNAPSHOT_URL}numpy/"] = status

                self.assertEqual({"numpy-1.0.tar.gz": "broken"}, self._list("numpy"))

    def test_deleted_version_is_only_restored_when_pinned(self):
        self.pages["https://pypi.org/simple/some-library/"] = _project(["2.0"], [
            _file("some_library-2.0.tar.gz", "2025-02-01T00:00:00Z"),
        ])
        self.pages[f"{SNAPSHOT_URL}some-library/"] = _project(["1.0", "2.0", "3.0"], [
            _file("some_library-1.0.tar.gz", "2025-01-01T00:00:00Z"),
            _file("some_library-2.0.tar.gz", "2025-02-01T00:00:00Z"),
            _file("some_library-3.0.tar.gz", "2026-01-10T20:00:00Z"),
        ])

        self.assertEqual({"some_library-2.0.tar.gz": False}, self._list("some-library", requirement_lines=["Some_Library>=1.0"]))
        self.assertEqual({
            "some_library-1.0.tar.gz": "deleted from PyPI",
            "some_library-2.0.tar.gz": False,
        }, self._list("some-library", requirement_lines=["Some_Library==1.0  # old"]))

    def test_crunchdao_packages_never_come_from_pypi(self):
        self.pages["https://wheels.crunchdao.com/simple/vigra/"] = '<a href="/files/vigra-1.0.tar.gz#sha256=abc">vigra</a>'
        self.pages["https://pypi.org/simple/vigra/"] = _project(["9.0"], [
            _file("vigra-9.0.tar.gz", "2025-01-01T00:00:00Z"),
        ])

        self.assertEqual({"vigra-1.0.tar.gz": False}, self._list("vigra"))
        self.assertNotIn("https://pypi.org/simple/vigra/", self.requested_urls)

    def test_crunchdao_index_is_required(self):
        self.pages["https://wheels.crunchdao.com/simple/"] = 503

        with self.assertRaises(requests.RequestException):
            self._list("numpy")

    def test_pytorch_files_are_added(self):
        self.pages["https://pypi.org/simple/torch/"] = _project(["2.0"], [
            _file("torch-2.0.whl", "2025-01-01T00:00:00Z"),
        ])
        self.pages["https://download.pytorch.org/whl/cu118/torch/"] = """
            <a href="/whl/torch-2.0.whl" data-upload-time="2025-01-01T00:00:00Z"></a>
            <a href="/whl/torch-2.0%2Bcu118.whl" data-upload-time="2025-01-01T00:00:00Z"></a>
            <a href="/whl/torch-2.1%2Bcu118.whl" data-upload-time="2026-02-01T00:00:00Z"></a>
        """

        self.assertEqual({"torch-2.0.whl": False, "torch-2.0+cu118.whl": False}, self._list("torch"))

    def test_nvidia_files_are_not_dated(self):
        self.pages["https://pypi.nvidia.com/cudf-cu11/"] = '<a href="cudf_cu11-25.6.0.whl#sha256=abc">cudf</a>'

        self.assertEqual({"cudf_cu11-25.6.0.whl": False}, self._list("cudf-cu11"))

    def test_unknown_package(self):
        self._assert_status(404, "unknown")

    def test_unavailable_index(self):
        self.pages["https://pypi.org/simple/numpy/"] = 503

        self._assert_status(502, "numpy")


class ParseLinksTest(unittest.TestCase):

    def test_attributes(self):
        files = parse_links("https://index/simple/torch/", """
            <a href="../../files/torch-2.0%2Bcu118.whl#sha256=abc" data-requires-python="&gt;=3.10" data-core-metadata="sha256=def" data-yanked="" data-upload-time="2025-01-01T00:00:00Z">torch</a>
            <a href="/about">about</a>
        """)

        self.assertEqual([{
            "filename": "torch-2.0+cu118.whl",
            "url": "https://index/files/torch-2.0%2Bcu118.whl",
            "hashes": {"sha256": "abc"},
            "requires-python": ">=3.10",
            "core-metadata": {"sha256": "def"},
            "yanked": True,
            "upload-time": "2025-01-01T00:00:00Z",
        }], files)
