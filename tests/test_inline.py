from unittest import mock

import pytest

from crunch.api import PredictionSubmissionNotAllowedException
from crunch.inline import _Inline  # pyright: ignore[reportPrivateUsage]


def _inline(repository: mock.MagicMock, submission_module: mock.MagicMock) -> _Inline:
    # skips the constructor, which needs a notebook and the network
    inline = object.__new__(_Inline)
    inline.__dict__["_repository"] = repository
    inline.__dict__["_submission_module"] = submission_module

    notebook_environment = mock.MagicMock()
    notebook_environment.name = "colab"
    inline._notebook_environment = notebook_environment  # pyright: ignore[reportPrivateUsage]

    return inline


def test_push_prediction_sends_the_prediction_directory_with_the_cached_submission_module():
    repository = mock.MagicMock(prediction_directory_path="/project/prediction")
    submission_module = mock.MagicMock()

    with mock.patch("crunch.command.push.push_prediction") as push_prediction:
        _inline(repository, submission_module).push_prediction("first try")

    arguments = push_prediction.call_args.kwargs
    assert arguments["repository"] is repository
    assert arguments["message"] == "first try"
    assert arguments["prediction_directory_path"] == "/project/prediction"
    assert arguments["dry"] is False
    assert arguments["fallback_submitter_imprint"] == "human/notebook/colab"
    assert arguments["load_submission_module"]() is submission_module


def test_push_prediction_uses_the_given_directory():
    with mock.patch("crunch.command.push.push_prediction") as push_prediction:
        _inline(mock.MagicMock(), mock.MagicMock()).push_prediction("first try", prediction_directory_path="outputs")

    assert push_prediction.call_args.kwargs["prediction_directory_path"] == "outputs"


def test_push_prediction_explains_an_api_error_instead_of_raising(capsys: pytest.CaptureFixture[str]):
    with mock.patch("crunch.command.push.push_prediction", side_effect=PredictionSubmissionNotAllowedException("not allowed")):
        _inline(mock.MagicMock(), mock.MagicMock()).push_prediction("first try")

    assert "Prediction submission are not allowed for this competition." in capsys.readouterr().out
