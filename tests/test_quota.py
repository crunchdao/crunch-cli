from datetime import datetime

from crunch.api import ProjectSubmitQuota, ProjectSubmitQuotaCountLimit
from crunch.command.quota import _remaining_successful_submissions_text  # pyright: ignore[reportPrivateUsage]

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
