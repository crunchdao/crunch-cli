from unittest import mock

import pytest

from crunch.api import PredictionAlreadySubmittedException
from crunch.api._domain.runner import RunnerRun
from crunch.api._endpoint import EndpointClient
from crunch.api._errors import convert_error
from crunch.constants import DEFAULT_HTTP_TIMEOUT, RUNNER_RESULT_HTTP_TIMEOUT


def test_the_error_code_is_converted():
    error = convert_error({"code": "PREDICTION_ALREADY_SUBMITTED", "message": "run already have a prediction", "runId": 42})

    assert isinstance(error, PredictionAlreadySubmittedException)
    assert error.run_id == 42


@pytest.mark.parametrize(
    ("timeout", "expected"),
    [
        (None, DEFAULT_HTTP_TIMEOUT),
        ((1, 2), (1, 2)),
    ],
)
def test_a_call_uses_the_given_timeout(timeout: tuple[int, int] | None, expected: tuple[int, int]):
    client = EndpointClient("https://api.example/", None)

    with (
        mock.patch.object(client, "request") as request,
        mock.patch.object(client, "_result"),
    ):
        client.call("POST", ["v1", "runner"], json={}, timeout=timeout)

    assert request.call_args.kwargs["timeout"] == expected


def test_the_result_is_sent_with_the_longer_timeout():
    client = mock.MagicMock()

    RunnerRun(7, client).submit_result(use_initial_model=True, deterministic=None, prediction_files={}, model_files={})

    assert client.api.call.call_args.kwargs["timeout"] == RUNNER_RESULT_HTTP_TIMEOUT


def _cloud_runner(submit_result: mock.MagicMock, logger: mock.MagicMock | None = None):
    from crunch.runner.cloud import CloudRunner

    runner = CloudRunner.__new__(CloudRunner)
    runner.max_retry = 3
    runner.retry_seconds = 0
    runner.deterministic = None
    runner.logger = logger or mock.MagicMock()
    runner.run = mock.MagicMock(submit_result=submit_result)
    runner._upload_prediction_files = mock.MagicMock()  # type: ignore
    runner._upload_model_files = mock.MagicMock(return_value=False)  # type: ignore
    runner._delete_uploads = mock.MagicMock()  # type: ignore

    return runner


def test_an_already_submitted_prediction_is_not_retried():
    submit_result = mock.MagicMock(side_effect=PredictionAlreadySubmittedException("run already have a prediction", 42))
    logger = mock.MagicMock()
    runner = _cloud_runner(submit_result, logger)

    with pytest.raises(SystemExit):
        runner._upload_results()  # type: ignore

    submit_result.assert_called_once()
    assert "situation abnormal: reach an administrator" in logger.error.call_args.args[0]


def test_another_error_is_retried():
    submit_result = mock.MagicMock(side_effect=[RuntimeError("timed out"), None])
    runner = _cloud_runner(submit_result)

    runner._upload_results()  # type: ignore

    assert submit_result.call_count == 2
