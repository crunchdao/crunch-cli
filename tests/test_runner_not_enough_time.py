import logging
from types import SimpleNamespace
from unittest import mock

import pytest
from click.testing import CliRunner

from crunch.cli import cli
from crunch.runner.cloud import NOT_ENOUGH_TIME_EXIT_CODE, TIMEOUT_EXIT_CODE, USER_CODE_PREFIX, CloudRunner
from crunch.runner.unstructured import NotEnoughTimeError

_LOGGER = logging.getLogger("test-runner-not-enough-time")


def _to_runner_exit_code(exit_code: int):
    runner = SimpleNamespace(logger=_LOGGER)

    return CloudRunner._to_runner_exit_code(runner, USER_CODE_PREFIX, exit_code)  # type: ignore[arg-type]


def _run_cloud(start_error: BaseException):
    runner = mock.MagicMock()
    runner.start.side_effect = start_error
    runner.logger = _LOGGER

    with (
        mock.patch("crunch.runner.is_inside", True),
        mock.patch("crunch.api.Client.from_env"),
        mock.patch("crunch.runner.cloud.CloudRunner", return_value=runner),
    ):
        return CliRunner().invoke(cli, [
            "runner", "cloud",
            "--competition-name", "competition",
            "--run-id", "1",
            "--run-token", "token",
            "--log-secret", "secret",
        ])


def test_the_competition_stopping_early_exits_with_the_reserved_code(caplog: pytest.LogCaptureFixture):
    with caplog.at_level(logging.ERROR, logger=_LOGGER.name):
        result = _run_cloud(NotEnoughTimeError("2 steps left, 1 hour each, 30 minutes left"))

    assert result.exit_code == NOT_ENOUGH_TIME_EXIT_CODE
    assert caplog.messages == ["stopped early, not enough time left: 2 steps left, 1 hour each, 30 minutes left"]


def test_other_errors_are_left_as_they_are():
    result = _run_cloud(ValueError("broken"))

    assert isinstance(result.exception, ValueError)


@pytest.mark.parametrize("exit_code", [NOT_ENOUGH_TIME_EXIT_CODE, TIMEOUT_EXIT_CODE])
def test_the_user_code_cannot_use_the_reserved_codes(exit_code: int, caplog: pytest.LogCaptureFixture):
    with caplog.at_level(logging.WARNING, logger=_LOGGER.name):
        assert _to_runner_exit_code(exit_code) == 1

    assert caplog.messages == [f"user-code exited with code {exit_code}, which is reserved by the platform: reported as 1"]


@pytest.mark.parametrize("exit_code", [0, 1, 2, 137])
def test_the_other_codes_are_kept(exit_code: int, caplog: pytest.LogCaptureFixture):
    with caplog.at_level(logging.WARNING, logger=_LOGGER.name):
        assert _to_runner_exit_code(exit_code) == exit_code

    assert caplog.messages == []
