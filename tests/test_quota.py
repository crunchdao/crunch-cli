from datetime import datetime, timedelta

from crunch.api import ProjectComputeQuota, ProjectSubmitQuota, ProjectSubmitQuotaCountLimit
from crunch.command.quota import _remaining_successful_submissions_text, _running_text  # pyright: ignore[reportPrivateUsage]

FILE_LIMIT = {"totalSize": 1}


def _quota_payload(**extra: object) -> dict[str, object]:
    return {
        "codeFiles": FILE_LIMIT,
        "modelFiles": FILE_LIMIT,
        "notebookFile": FILE_LIMIT,
        "predictionFile": FILE_LIMIT,
        "submissionsPerDay": {"current": 1, "maximum": 5, "bypass": False},
        **extra,
    }


def test_decode_without_the_weekly_limit():
    quota = ProjectSubmitQuota.from_dict(_quota_payload())

    assert quota.successful_submissions_per_crunch is None
    assert quota.submissions_per_day.resets_at is None


def test_decode_with_the_weekly_limit():
    quota = ProjectSubmitQuota.from_dict(_quota_payload(
        successfulSubmissionsPerCrunch={"current": 5, "maximum": 10, "resetsAt": "2027-01-03T17:00:00", "bypass": False},
    ))

    limit = quota.successful_submissions_per_crunch
    assert limit is not None
    assert limit.current == 5
    assert limit.resets_at == datetime(2027, 1, 3, 17, 0)


def test_remaining_successful_submissions_text():
    resets_at = datetime(2027, 1, 3, 17, 0)

    assert _remaining_successful_submissions_text(ProjectSubmitQuotaCountLimit(5, 10, False, resets_at)) == "5 remaining until 2027-01-03 17:00 UTC"
    assert _remaining_successful_submissions_text(ProjectSubmitQuotaCountLimit(10, 10, False, resets_at)) == "blocked until 2027-01-03 17:00 UTC"
    assert _remaining_successful_submissions_text(ProjectSubmitQuotaCountLimit(12, 10, True, resets_at)) == "not enforced, the limit is bypassed"
    assert _remaining_successful_submissions_text(ProjectSubmitQuotaCountLimit(3, 10, False)) == "7 remaining until the end of the week"


def test_decode_compute_quota():
    quota = ProjectComputeQuota.from_dict({
        "available": 14400.0,
        "remaining": 9000.0,
        "used": 1800.0,
        "reserved": 3600.0,
        "running": True,
        "runningRunCount": 2,
        "maximumRunningRunCount": 5,
        "bypass": False,
    })

    assert quota.reserved == timedelta(hours=1)
    assert quota.running_run_count == 2
    assert quota.maximum_running_run_count == 5


def test_running_text():
    def compute(running_run_count: int, maximum_running_run_count: int, bypass: bool = False):
        return ProjectComputeQuota(timedelta(), timedelta(), timedelta(), timedelta(), running_run_count, maximum_running_run_count, bypass)

    assert _running_text(compute(0, 1)) == "0/1 (1 more can be created)"
    assert _running_text(compute(2, 5)) == "2/5 (3 more can be created)"
    assert _running_text(compute(1, 1)) == "1/1 (wait for one to complete before creating another one)"
    assert _running_text(compute(3, 1, bypass=True)) == "3 (not limited, the limit is bypassed)"
