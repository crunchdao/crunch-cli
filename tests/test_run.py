import contextlib
import io
import itertools
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import mock

from crunch import store
import click

from crunch.api import RunStatus, RuntimeOptionStatus
from crunch.command.run import RunWaitExitCode, RunWaitUntil, _format_run_duration, _to_enriched_status, run_create, run_wait  # pyright: ignore[reportPrivateUsage]


def _run(*, status: RunStatus, started_at: datetime | None = None, duration: timedelta | None = None):
    return SimpleNamespace(status=status, started_at=started_at, duration=duration)


RUNNING = {"status": RunStatus.RUNNING, "success": False, "prediction": None}
FAILED = {"status": RunStatus.COMPLETED, "success": False, "prediction": None}


def _score(name: str, value: float):
    return SimpleNamespace(metric=SimpleNamespace(display_name=name, unit=SimpleNamespace(format_value=str)), value=value)


def _completed(*, valid: bool | None, success: bool | None = None, scores: tuple = (), deterministic: bool | None = None):
    return {
        "status": RunStatus.COMPLETED,
        "success": True,
        "prediction": SimpleNamespace(valid=valid, success=success, error=None, deterministic=deterministic, scores=SimpleNamespace(list=lambda: list(scores))),
    }


class _ReloadedRun:
    """Takes the next state at each `reload()`, and keeps the last one."""

    def __init__(self, *states: dict):
        self._states = list(states)
        self.terminated = False
        self.reload_count = 0

        vars(self).update(self._states.pop(0))

    def reload(self):
        self.reload_count += 1

        if self._states:
            vars(self).update(self._states.pop(0))

        return self


class FormatRunDurationTest(unittest.TestCase):

    def test_pending(self):
        self.assertIsNone(_format_run_duration(_run(status=RunStatus.PENDING)))

    def test_running(self):
        started_at = datetime.now(tz=timezone.utc).replace(tzinfo=None) - timedelta(minutes=12, seconds=34)

        self.assertEqual("~0:12:34", _format_run_duration(_run(status=RunStatus.RUNNING, started_at=started_at)))

    def test_completed(self):
        started_at = datetime(2026, 11, 20, 15, 30, 17)

        self.assertEqual("0:42:00", _format_run_duration(_run(status=RunStatus.COMPLETED, started_at=started_at, duration=timedelta(minutes=42))))

    def test_completed_without_duration(self):
        started_at = datetime(2026, 11, 20, 15, 30, 17)

        self.assertIsNone(_format_run_duration(_run(status=RunStatus.COMPLETED, started_at=started_at, duration=timedelta())))


class EnrichedStatusTest(unittest.TestCase):

    def test_queued(self):
        self.assertEqual("queued", _to_enriched_status(_run(status=RunStatus.QUEUED)))  # pyright: ignore[reportArgumentType]

    def test_queued_is_parsed(self):
        self.assertIs(RunStatus.QUEUED, RunStatus("QUEUED"))


class RunWaitTest(unittest.TestCase):

    def _wait(self, run: _ReloadedRun, until: RunWaitUntil, *, timeout: int | None = None, clock=None):
        output = io.StringIO()

        with (
            mock.patch("crunch.command.run._get_run", return_value=run),
            mock.patch("crunch.command.run.sleep"),
            mock.patch("crunch.command.run.current_time", side_effect=clock or itertools.repeat(0)),
            mock.patch.object(store, "show_tips", False),
            contextlib.redirect_stdout(output),
        ):
            exit_code = run_wait(None, run_id=1, until=until, timeout=timeout, poll_interval=1)  # type: ignore[arg-type]

        return exit_code, output.getvalue()

    def test_completed_does_not_wait_for_the_scoring(self):
        run = _ReloadedRun(RUNNING, _completed(valid=None))

        exit_code, output = self._wait(run, RunWaitUntil.COMPLETED)

        self.assertEqual(RunWaitExitCode.SUCCEEDED, exit_code)
        self.assertEqual(1, run.reload_count)
        self.assertNotIn("scoring", output)

    def test_scored_waits_for_the_scoring(self):
        run = _ReloadedRun(RUNNING, _completed(valid=None), _completed(valid=None), _completed(valid=True, success=True, scores=(_score("spearman", 0.42),)))

        exit_code, output = self._wait(run, RunWaitUntil.SCORED)

        self.assertEqual(RunWaitExitCode.SUCCEEDED, exit_code)
        self.assertEqual(3, run.reload_count)
        self.assertIn("wait: scored", output)
        self.assertIn("prediction status: successful", output)
        self.assertIn("\n\nscores:\n  metric: 'spearman': 0.42\n", output)

    def test_scored_of_an_already_scored_run(self):
        run = _ReloadedRun(_completed(valid=True, success=True))

        exit_code, output = self._wait(run, RunWaitUntil.SCORED)

        self.assertEqual(RunWaitExitCode.SUCCEEDED, exit_code)
        self.assertEqual(0, run.reload_count)
        self.assertNotIn("waiting for scoring", output)

    def test_scored_shows_a_failed_determinism_check(self):
        run = _ReloadedRun(_completed(valid=True, success=True, deterministic=False))

        exit_code, output = self._wait(run, RunWaitUntil.SCORED)

        self.assertEqual(RunWaitExitCode.SUCCEEDED, exit_code)
        self.assertIn("prediction status: successful, not deterministic", output)

    def test_scored_does_not_mention_a_passed_determinism_check(self):
        run = _ReloadedRun(_completed(valid=True, success=True, deterministic=True))

        _, output = self._wait(run, RunWaitUntil.SCORED)

        self.assertNotIn("deterministic", output)

    def test_scored_falls_back_when_the_data_is_not_resolved(self):
        run = _ReloadedRun(_completed(valid=None), _completed(valid=True, success=None))

        exit_code, output = self._wait(run, RunWaitUntil.SCORED)

        self.assertEqual(RunWaitExitCode.SUCCEEDED, exit_code)
        self.assertIn("will be scored later", output)
        self.assertNotIn("prediction status", output)

    def test_scored_fails_when_the_scoring_fails(self):
        run = _ReloadedRun(_completed(valid=None), _completed(valid=True, success=False, scores=(_score("spearman", 0.42),)))

        exit_code, output = self._wait(run, RunWaitUntil.SCORED)

        self.assertEqual(RunWaitExitCode.FAILED, exit_code)
        self.assertNotIn("scores:", output)

    def test_scored_fails_when_the_prediction_is_invalid(self):
        run = _ReloadedRun(_completed(valid=None), _completed(valid=False, success=False))

        exit_code, _ = self._wait(run, RunWaitUntil.SCORED)

        self.assertEqual(RunWaitExitCode.FAILED, exit_code)

    def test_scored_does_not_wait_after_a_failed_run(self):
        run = _ReloadedRun(RUNNING, FAILED)

        exit_code, output = self._wait(run, RunWaitUntil.SCORED)

        self.assertEqual(RunWaitExitCode.FAILED, exit_code)
        self.assertNotIn("waiting for scoring", output)

    def test_timeout_counts_from_the_start_of_the_whole_wait(self):
        # the clock gives 0 at the start, then 30 seconds more at each check of the timeout
        run = _ReloadedRun(RUNNING, _completed(valid=None))

        exit_code, output = self._wait(run, RunWaitUntil.SCORED, timeout=50, clock=itertools.count(0, 30))

        self.assertEqual(RunWaitExitCode.TIMED_OUT, exit_code)
        self.assertIn("wait: completed", output)
        self.assertIn("wait: timeout exceeded", output)


class RunCreateTest(unittest.TestCase):

    def _create(self, *, has_model: bool, hide_force_first_train: bool, force_first_train: bool | None = None):
        runtime_option = SimpleNamespace(
            definition=SimpleNamespace(name="default"),
            status=RuntimeOptionStatus.AVAILABLE,
            quota=timedelta(hours=1),
        )
        submission = SimpleNamespace(
            number=1,
            model=object() if has_model else None,
            runtime_options=SimpleNamespace(iter=lambda: iter([runtime_option])),
        )
        project = SimpleNamespace(
            competition=SimpleNamespace(hide_train_frequency=True, hide_force_first_train=hide_force_first_train),
            runs=mock.Mock(),
        )

        with (
            mock.patch("crunch.command.run.get_project", return_value=project),
            mock.patch("crunch.command.run.get_submission", return_value=submission),
            mock.patch.object(store, "show_tips", False),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            run_create(
                mock.Mock(),
                submission_identifier=1,
                train_frequency=None,
                force_first_train=force_first_train,
                runtime_definition_name="default",
            )

        return project.runs.create.call_args.kwargs

    def test_hidden_without_model_forces_the_first_train(self):
        arguments = self._create(has_model=False, hide_force_first_train=True)

        self.assertIs(arguments["force_first_train"], True)
        self.assertEqual(arguments["train_frequency"], 0)

    def test_hidden_with_model_does_not_force_the_first_train(self):
        arguments = self._create(has_model=True, hide_force_first_train=True)

        self.assertIs(arguments["force_first_train"], False)

    def test_hidden_refuses_a_value(self):
        with self.assertRaises(click.Abort):
            self._create(has_model=False, hide_force_first_train=True, force_first_train=True)

    def test_shown_without_model_defaults_to_the_first_train(self):
        arguments = self._create(has_model=False, hide_force_first_train=False)

        self.assertIs(arguments["force_first_train"], True)

    def test_shown_with_model_keeps_the_value(self):
        arguments = self._create(has_model=True, hide_force_first_train=False, force_first_train=True)

        self.assertIs(arguments["force_first_train"], True)
