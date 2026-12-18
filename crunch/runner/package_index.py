import json
import logging
from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime, timedelta
from html.parser import HTMLParser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from types import TracebackType
from typing import Any, TypeAlias, cast
from urllib.parse import unquote, urldefrag, urljoin, urlsplit

import requests
from crunch_convert import RequirementLanguage
from crunch_convert.requirements_txt import RequirementParseError, parse_from_line
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

PackageFile: TypeAlias = dict[str, Any]
"""
A file of a package, as in the JSON of the simple repository API.
https://packaging.python.org/en/latest/specifications/simple-repository-api/#json-serialization
"""

CRUNCHDAO_INDEX_URL = "https://wheels.crunchdao.com/simple/"
PYPI_INDEX_URL = "https://pypi.org/simple/"
PYTORCH_INDEX_URL = "https://download.pytorch.org/whl/cu118/"
NVIDIA_INDEX_URL = "https://pypi.nvidia.com/"

SNAPSHOT_INDEX_URL_FORMAT = "https://packagemanager.posit.co/pypi/{date:%Y-%m-%d}/simple/"
"""
PyPI as it was on a day. A day is only available once it is over.
"""

PYTORCH_PACKAGE_NAME_PREFIX = "torch"
NVIDIA_PACKAGE_NAME_SUFFIX = "-cu11"

JSON_CONTENT_TYPE = "application/vnd.pypi.simple.v1+json"
ARCHIVE_EXTENSIONS = (".whl", ".tar.gz", ".zip")
HTTP_TIMEOUT = 30


class PackageIndex:
    """
    A local package index for pip, which merges the indexes the runner installs from.

    With a date, the packages are listed as they were on that date: without the files uploaded later, and with the files yanked later.
    The files themselves are not served, pip downloads them from where they are.

    The CrunchDAO packages are only taken from the CrunchDAO index: nobody can replace them with a package of the same name on PyPI.
    """

    def __init__(
        self,
        *,
        date: datetime | None,
        requirement_lines: list[str],
        logger: logging.Logger,
    ):
        self.date = date
        self.logger = logger

        self._pinned_versions = _find_pinned_versions(requirement_lines)
        self._session = _create_session()
        self._crunchdao_package_names: set[str] = set()
        self._server = _PackageIndexServer(self)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self._server.server_port}/simple/"

    def __enter__(self) -> "PackageIndex":
        """
        :raises requests.RequestException: if the CrunchDAO index cannot be reached
        """

        try:
            self._crunchdao_package_names = self._fetch_package_names(CRUNCHDAO_INDEX_URL)
        except BaseException:
            self._server.server_close()
            raise

        Thread(target=self._server.serve_forever, daemon=True).start()

        return self

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception: BaseException | None,
        traceback: TracebackType | None,
    ):
        self._server.shutdown()
        self._server.server_close()
        self._session.close()

    def find_files(self, name: str) -> list[PackageFile]:
        """
        :raises requests.RequestException: if an index cannot be reached
        """

        if name in self._crunchdao_package_names:
            return self._fetch_links(CRUNCHDAO_INDEX_URL, name)

        project = self._fetch_project(PYPI_INDEX_URL, name) or {"files": [], "versions": []}
        pypi_files: list[PackageFile] = project["files"]
        pypi_file_names = {file["filename"] for file in pypi_files}

        files = [file for file in pypi_files if self._is_visible(file)]
        if self.date is not None:
            files = self._restore_files(
                name=name,
                files=files,
                pypi_file_names=pypi_file_names,
                pypi_versions=project["versions"],
                date=self.date,
            )

        if name.startswith(PYTORCH_PACKAGE_NAME_PREFIX):
            files.extend(
                file
                for file in self._fetch_links(PYTORCH_INDEX_URL, name)
                if file["filename"] not in pypi_file_names and self._is_visible(file)
            )

        # without the date: NVIDIA does not publish it
        if name.endswith(NVIDIA_PACKAGE_NAME_SUFFIX):
            files.extend(
                file
                for file in self._fetch_links(NVIDIA_INDEX_URL, name)
                if file["filename"] not in pypi_file_names
            )

        return files

    def _is_visible(self, file: PackageFile) -> bool:
        if self.date is None:
            return True

        upload_time = file.get("upload-time")
        return upload_time is not None and parse_date(upload_time) <= self.date

    def _restore_files(
        self,
        *,
        name: str,
        files: list[PackageFile],
        pypi_file_names: set[str],
        pypi_versions: list[str],
        date: datetime,
    ) -> list[PackageFile]:
        """
        PyPI only tells what is yanked or deleted today, not since when: the snapshot of the next day tells if it already was.
        """

        is_pinned_version_deleted = not self._pinned_versions[name].issubset(pypi_versions)
        if not is_pinned_version_deleted and not any(file.get("yanked") for file in files):
            return files

        snapshot_index_url = SNAPSHOT_INDEX_URL_FORMAT.format(date=date + timedelta(days=1))

        try:
            snapshot = self._fetch_project(snapshot_index_url, name)
        except requests.RequestException as error:
            self.logger.warning(f"{name}: snapshot not available, using the current state of PyPI: {error}")
            return files

        if snapshot is None:
            return files

        snapshot_files: dict[str, PackageFile] = {
            file["filename"]: file
            for file in snapshot["files"]
        }

        restored_files = [
            {**file, "yanked": snapshot_files.get(file["filename"], file).get("yanked", False)}
            for file in files
        ]

        if is_pinned_version_deleted:
            # yanked: pip must only install them if this exact version is asked
            restored_files.extend(
                {**file, "yanked": "deleted from PyPI"}
                for file_name, file in snapshot_files.items()
                if file_name not in pypi_file_names and self._is_visible(file)
            )

        return restored_files

    def _fetch_project(self, index_url: str, name: str) -> dict[str, Any] | None:
        response = self._fetch(urljoin(index_url, f"{name}/"))
        if response is None:
            return None

        return response.json()

    def _fetch_links(self, index_url: str, name: str) -> list[PackageFile]:
        url = urljoin(index_url, f"{name}/")

        response = self._fetch(url)
        if response is None:
            return []

        return parse_links(url, response.text)

    def _fetch_package_names(self, index_url: str) -> set[str]:
        response = self._session.get(index_url, timeout=HTTP_TIMEOUT)
        response.raise_for_status()

        parser = _AnchorParser()
        parser.feed(response.text)

        return {
            urlsplit(anchor["href"]).path.rstrip("/").rsplit("/", 1)[-1]
            for anchor in parser.anchors
        }

    def _fetch(self, url: str) -> requests.Response | None:
        response = self._session.get(
            url,
            headers={"Accept": f"{JSON_CONTENT_TYPE}, text/html;q=0.1"},
            timeout=HTTP_TIMEOUT,
        )

        # PyTorch answers with a 403 when the package does not exist
        if response.status_code in (HTTPStatus.NOT_FOUND, HTTPStatus.FORBIDDEN):
            return None

        response.raise_for_status()
        return response


class _PackageIndexServer(HTTPServer):

    def __init__(self, package_index: PackageIndex):
        super().__init__(("127.0.0.1", 0), _PackageIndexHandler)

        self.package_index = package_index


class _PackageIndexHandler(BaseHTTPRequestHandler):

    def do_GET(self):
        match self.path.strip("/").split("/"):
            case ["simple", name]:
                self.handle_project(name)
            case _:
                self.handle_not_found()

    def handle_project(self, name: str):
        package_index = cast(_PackageIndexServer, self.server).package_index

        try:
            files = package_index.find_files(name)
        except requests.RequestException as error:
            package_index.logger.error(f"{name}: failed to list the versions: {error}")
            self.send_error(HTTPStatus.BAD_GATEWAY)
            return

        if not files:
            self.handle_not_found()
            return

        body = json.dumps({
            "meta": {"api-version": "1.0"},
            "name": name,
            "files": files,
        }).encode("utf-8")

        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", JSON_CONTENT_TYPE)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def handle_not_found(self):
        self.send_error(HTTPStatus.NOT_FOUND)

    def log_message(self, format: str, *args: Any):
        pass


class _AnchorParser(HTMLParser):

    def __init__(self):
        super().__init__()

        self.anchors: list[dict[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]):
        attributes = {name: value or "" for name, value in attrs}
        if tag == "a" and "href" in attributes:
            self.anchors.append(attributes)


def parse_links(page_url: str, html: str) -> list[PackageFile]:
    """
    Convert the HTML of an index that has no JSON.
    https://packaging.python.org/en/latest/specifications/simple-repository-api/#base-html-api
    """

    parser = _AnchorParser()
    parser.feed(html)

    files: list[PackageFile] = []
    for anchor in parser.anchors:
        url, fragment = urldefrag(urljoin(page_url, anchor["href"]))

        file_name = unquote(urlsplit(url).path.rsplit("/", 1)[-1])
        if not file_name.endswith(ARCHIVE_EXTENSIONS):
            continue

        file: PackageFile = {
            "filename": file_name,
            "url": url,
            "hashes": _parse_hashes(fragment),
        }

        if "data-requires-python" in anchor:
            file["requires-python"] = anchor["data-requires-python"]

        if "data-yanked" in anchor:
            file["yanked"] = anchor["data-yanked"] or True

        if "data-upload-time" in anchor:
            file["upload-time"] = anchor["data-upload-time"]

        # without it, pip downloads the whole file only to read its dependencies
        core_metadata = anchor.get("data-core-metadata") or anchor.get("data-dist-info-metadata")
        if core_metadata:
            file["core-metadata"] = _parse_hashes(core_metadata) or True

        files.append(file)

    return files


def parse_date(value: str) -> datetime:
    # python 3.10 does not support the `Z`
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _parse_hashes(value: str) -> dict[str, str]:
    algorithm, separator, digest = value.partition("=")
    return {algorithm: digest} if separator else {}


def _find_pinned_versions(requirement_lines: Iterable[str]) -> defaultdict[str, set[str]]:
    pinned_versions: defaultdict[str, set[str]] = defaultdict(set)

    for line in requirement_lines:
        try:
            requirement = parse_from_line(
                language=RequirementLanguage.PYTHON,
                requirement_line=line,
            )
        except RequirementParseError:
            continue

        if requirement is None:
            continue

        for specification in requirement.specs:
            if specification.startswith("=="):
                name = requirement.name.lower().replace("_", "-").replace(".", "-")
                pinned_versions[name].add(specification.lstrip("=").strip())

    return pinned_versions


def _create_session() -> requests.Session:
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=[
            HTTPStatus.TOO_MANY_REQUESTS,
            HTTPStatus.INTERNAL_SERVER_ERROR,
            HTTPStatus.BAD_GATEWAY,
            HTTPStatus.SERVICE_UNAVAILABLE,
            HTTPStatus.GATEWAY_TIMEOUT,
        ],
    )))

    return session
