import logging
from unittest import mock

import pytest

from crunch.api import CompetitionFormat
from crunch.runner.runner import Runner


class _Runner(Runner):

    def __init__(self, determinism_check_enabled: bool, reported: bool | None):
        super().__init__(
            competition_format=CompetitionFormat.UNSTRUCTURED,
            tracer=mock.MagicMock(),
            logger=logging.getLogger("test-runner-determinism"),
            determinism_check_enabled=determinism_check_enabled,
        )
        self.reported = reported

    def initialize(self):
        ...

    def start_unstructured(self):
        if self.reported is not None:
            self.deterministic = self.reported  # what the competition's runner does with report_determinism()

    def finalize(self):
        ...


def _start(runner: _Runner, caplog: pytest.LogCaptureFixture) -> list[str]:
    with caplog.at_level(logging.INFO, logger="test-runner-determinism"):
        runner.start()

    return [record.getMessage() for record in caplog.records if "determinism" in record.getMessage()]


@pytest.mark.parametrize("reported, expected", [(True, "determinism check: passed"), (False, "determinism check: failed")])
def test_the_result_reported_by_the_competition_is_logged(reported: bool, expected: str, caplog: pytest.LogCaptureFixture):
    runner = _Runner(True, reported)

    assert _start(runner, caplog) == [expected]
    assert runner.deterministic is reported


def test_nothing_is_claimed_when_the_competition_does_not_check(caplog: pytest.LogCaptureFixture):
    runner = _Runner(True, None)

    assert _start(runner, caplog) == []
    assert runner.deterministic is None


def test_nothing_is_logged_when_the_check_is_disabled(caplog: pytest.LogCaptureFixture):
    runner = _Runner(False, None)

    assert _start(runner, caplog) == []
    assert runner.deterministic is None
