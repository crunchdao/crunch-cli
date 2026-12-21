import pathlib
from unittest import mock

import pytest
from click.testing import CliRunner

from crunch.api import NeverSubmittedException, SubmissionType
from crunch.cli import cli

SETUP = ("setup", "--token", "token", "synth", "default", ".")
SETUP_NOTEBOOK = ("setup-notebook", "synth", "token")


@pytest.fixture(autouse=True)
def workspace(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.chdir(tmp_path)


@pytest.fixture(params=[SETUP, SETUP_NOTEBOOK], ids=lambda command: command[0])
def command(request: pytest.FixtureRequest) -> tuple[str, ...]:
    return request.param


def _setup(
    command: tuple[str, ...],
    *options: str,
    type: SubmissionType | None,
):
    project = mock.MagicMock()
    project.clone.return_value = {"main.py": "url-1", "nested/x.parquet": "url-2"}

    if type is None:
        project.submissions.get.side_effect = NeverSubmittedException("no submission found")
    else:
        project.submissions.get.return_value = mock.MagicMock(type=type, number=5)

    repository = mock.MagicMock()
    repository.create_client.return_value = (mock.MagicMock(), project)

    with (
        mock.patch("crunch.command.setup.init", return_value=repository),
        mock.patch("crunch.command.setup.download_files") as download_files,
    ):
        name, *arguments = command
        result = CliRunner().invoke(cli, [name, "--no-data", *options, *arguments])

    assert result.exit_code == 0, result.output

    urls = download_files.call_args.args[0] if download_files.called else None
    return project, urls, result.output


@pytest.mark.parametrize("type", [SubmissionType.CODE, SubmissionType.NOTEBOOK])
def test_the_latest_code_is_restored(command: tuple[str, ...], type: SubmissionType):
    project, urls, output = _setup(command, "--submission", "latest", type=type)

    project.submissions.get.assert_called_once_with("@last")
    project.clone.assert_called_once_with(submission_number=5, include_model=True)
    assert urls == {"main.py": "url-1", "nested/x.parquet": "url-2"}
    assert "restoring 2 file(s) from the latest submission" in output


def test_the_latest_prediction_is_not_restored(command: tuple[str, ...]):
    project, urls, output = _setup(command, "--submission", "latest", type=SubmissionType.PREDICTION)

    project.clone.assert_not_called()
    assert urls is None
    assert "--submission 5" in output


def test_an_explicit_prediction_is_restored(command: tuple[str, ...]):
    project, urls, output = _setup(command, "--submission", "5", type=SubmissionType.PREDICTION)

    project.submissions.get.assert_called_once_with(5)
    assert urls == {"main.py": "url-1", "nested/x.parquet": "url-2"}
    assert "restoring 2 file(s) from submission #5" in output


def test_never_submitted(command: tuple[str, ...]):
    project, urls, output = _setup(command, "--submission", "latest", type=None)

    project.clone.assert_not_called()
    assert urls is None
    assert "never submitted" in output


def test_from_scratch(command: tuple[str, ...]):
    project, urls, _ = _setup(command, "--submission", "scratch", type=SubmissionType.CODE)

    project.submissions.get.assert_not_called()
    assert urls is None


def test_setup_restores_the_latest_by_default():
    project, urls, _ = _setup(SETUP, type=SubmissionType.CODE)

    project.submissions.get.assert_called_once_with("@last")
    assert urls == {"main.py": "url-1", "nested/x.parquet": "url-2"}


def test_setup_notebook_restores_nothing_by_default():
    project, urls, output = _setup(SETUP_NOTEBOOK, type=SubmissionType.CODE)

    project.submissions.get.assert_not_called()
    project.clone.assert_not_called()
    assert urls is None
    assert "restoring" not in output
