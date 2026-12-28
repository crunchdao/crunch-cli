from typing import TYPE_CHECKING

from crunch import store
from crunch.api._domain.project import ProjectComputeQuota
from crunch.command._common import get_project
from crunch.external.humanfriendly import format_size
from crunch.repository import Repository

if TYPE_CHECKING:
    from crunch.api import ProjectSubmitQuotaCountLimit


def quota(
    repository: Repository,
):
    project = get_project(repository)

    submit = project.submit_quota
    compute = project.compute_quota

    print("submit quota:")
    print(f"  code files: {format_size(submit.code_files.total_size, binary=True)}")
    print(f"  model files: {format_size(submit.model_files.total_size, binary=True)}")
    print(f"  prediction files: {format_size(submit.prediction_file.total_size, binary=True)}")

    submissions_per_day = submit.submissions_per_day
    print(f"  submissions per day: {submissions_per_day.current}/{submissions_per_day.maximum} ({_remaining_submissions_text(submissions_per_day)})")

    successful_submissions_per_crunch = submit.successful_submissions_per_crunch
    if successful_submissions_per_crunch is not None:
        print(f"  successful submissions per week: {successful_submissions_per_crunch.current}/{successful_submissions_per_crunch.maximum} ({_remaining_successful_submissions_text(successful_submissions_per_crunch)})")

    print()
    print("compute quota:")
    print(f"  available: {compute.available}{' (not enforced, the limit is bypassed)' if compute.bypass else ''}")
    print(f"  remaining: {compute.remaining}")
    print(f"  used: {compute.used}")
    print(f"  reserved: {compute.reserved}")
    print(f"  runs in progress: {_running_text(compute)}")

    if store.show_tips:
        print()
        print("docs:")
        print(f"  - Size quotas refer to the total size of all files per submission or prediction.")

        if compute.bypass:
            print(f"  - The compute quota is bypassed: runs can be started in parallel, even with zero remaining compute time.")
        else:
            print(f"  - A run is given an additional 30 minutes over the remaining compute time, but never more than the maximum duration of a run, and it is not possible to start a run with zero remaining compute time.")
            print(f"  - A run in progress reserves its whole duration until it completes, then only what it used is kept.")

        print(f"  - The submission per day counter resets at midnight UTC.")

        if successful_submissions_per_crunch is not None:
            print(f"  - The successful submission per week counter only counts the submissions with a successful run, and resets at the end of the week.")


def _remaining_submissions_text(submissions_per_day: "ProjectSubmitQuotaCountLimit"):
    if submissions_per_day.bypass:
        return "not enforced, the limit is bypassed"

    if submissions_per_day.current > submissions_per_day.maximum:
        return "blocked for today"

    return f"{submissions_per_day.maximum - submissions_per_day.current} remaining for today"


def _remaining_successful_submissions_text(successful_submissions_per_crunch: "ProjectSubmitQuotaCountLimit"):
    if successful_submissions_per_crunch.bypass:
        return "not enforced, the limit is bypassed"

    resets_at = successful_submissions_per_crunch.resets_at
    until = f"until {resets_at:%Y-%m-%d %H:%M} UTC" if resets_at is not None else "until the end of the week"

    if successful_submissions_per_crunch.current >= successful_submissions_per_crunch.maximum:
        return f"blocked {until}"

    return f"{successful_submissions_per_crunch.maximum - successful_submissions_per_crunch.current} remaining {until}"


def _running_text(compute: ProjectComputeQuota):
    if compute.bypass:
        return f"{compute.running_run_count} (not limited, the limit is bypassed)"

    count = f"{compute.running_run_count}/{compute.maximum_running_run_count}"

    available_count = compute.maximum_running_run_count - compute.running_run_count
    if available_count <= 0:
        return f"{count} (wait for one to complete before creating another one)"

    return f"{count} ({available_count} more can be created)"
