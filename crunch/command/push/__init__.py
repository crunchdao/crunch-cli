import os
import posixpath
import re
import sys
import time
from contextlib import contextmanager, nullcontext, redirect_stdout
from datetime import datetime, timezone
from enum import Enum, auto
from functools import partial
from io import BytesIO, StringIO
from typing import TYPE_CHECKING, BinaryIO, Callable, Generator, Literal, overload

import click

from crunch import store
from crunch.api import ApiException, Client, DailySubmissionLimitExceededException, ForbiddenLibraryException, PredictionSubmissionNotAllowedException, ProjectSubmitQuota, Run, Submission, SubmissionTooBigException, SubmissionType, SuccessfulSubmissionLimitExceededException, Upload, UploadStatus, WebUrlFormatter
from crunch.command._common import get_cli_logger
from crunch.constants import COLAB_DETECTION_ENV_VAR, COLAB_IGNORED_CODE_FILES, IGNORED_CODE_FILES, IGNORED_MODEL_FILES, REQUIREMENTS_TXT, SUBMISSION_MESSAGE_LENGTH
from crunch.external.humanfriendly import format_size, format_timespan
from crunch.repository import Repository
from crunch.utils import to_unix_path

from ._cache import FileUploadCache, NoUploadCache, UploadCache, to_modification_time
from ._gitignore import GitIgnore

if TYPE_CHECKING:
    from crunch.unstructured import SubmissionModule


DEFAULT_FREEZE_OPT_OUT_HINT = "--no-pip-freeze"

_PREFERRED_CHUNK_SIZE = 50_000_000

_RUN_WAIT_SECONDS = 3
_RUN_WAIT_INTERVAL_SECONDS = 0.5


class RequirementsMode(Enum):
    # ignore while processing the resources/ directory
    IGNORE = auto()

    # include the raw file, just try to validate it locally
    INCLUDE = auto()

    # try to freeze it and include both files if different
    FREEZE = auto()


def _list_files(
    group_name: str,
    directory_path: str,
    ignored_paths: list[str],
    *,
    root_directory_path: str | None = None,
) -> dict[str, str]:
    """The `.gitignore` files are read from the root directory, which is the listed one by default."""

    if root_directory_path is None:
        root_directory_path = directory_path

    directory_path = to_unix_path(directory_path)
    directory_path_prefix = (
        len(directory_path)
        + int(not directory_path.endswith("/"))  # add 1 if value not ends with a slash
    )

    always_ignored = GitIgnore.from_lines(ignored_paths)
    git_ignore = GitIgnore.from_files(root_directory_path)
    git_ignore_prefix = _to_relative_path(directory_path, root_directory_path)
    found_files: dict[str, str] = {}
    gitignored_count = 0

    for root, _, files in os.walk(directory_path, topdown=False):
        root = to_unix_path(root)

        if root.startswith(directory_path):
            root = root[directory_path_prefix:]
        elif root == directory_path:
            root = ""

        for file in files:
            relative_path = posixpath.join(root, file)
            absolute_path = posixpath.join(directory_path, relative_path)

            if always_ignored.is_ignored(relative_path):
                continue

            if git_ignore.is_ignored(posixpath.join(git_ignore_prefix, relative_path)):
                gitignored_count += 1
                continue

            found_files[relative_path] = absolute_path

    if gitignored_count:
        print(f"{gitignored_count} {group_name} file{'s' if gitignored_count > 1 else ''} ignored by your .gitignore")

    return found_files


def _to_relative_path(path: str, root_directory_path: str) -> str:
    relative_path = os.path.relpath(path, root_directory_path)
    return "" if relative_path == "." else to_unix_path(relative_path)


def list_code_files(
    submission_directory_path: str,
    model_directory_relative_path: str,
    excluded_patterns: list[str] | None = None,
    excluded_patterns_directory_path: str | None = None,
):
    is_in_colab = os.getenv(COLAB_DETECTION_ENV_VAR) is not None

    files = _list_files(
        "code",
        submission_directory_path,
        [
            *IGNORED_CODE_FILES,
            *(COLAB_IGNORED_CODE_FILES if is_in_colab else []),
            to_unix_path(f"/{model_directory_relative_path}/"),
        ],
    )

    if excluded_patterns:
        # read as a `.gitignore` in the directory the command was run from: only the files below it can match
        excluded = GitIgnore.from_lines(
            excluded_patterns,
            directory=_to_relative_path(excluded_patterns_directory_path or submission_directory_path, submission_directory_path),
        )

        files = {
            name: path
            for name, path in files.items()
            if not excluded.is_ignored(name)
        }

    return files


def list_model_files(
    submission_directory_path: str,
    model_directory_relative_path: str,
):
    model_directory_path = os.path.join(
        submission_directory_path,
        model_directory_relative_path,
    )

    return _list_files(
        "model",
        model_directory_path,
        IGNORED_MODEL_FILES,
        root_directory_path=submission_directory_path,
    )


def list_prediction_files(
    prediction_directory_path: str,
):
    # only the `.gitignore` files of the prediction directory apply, not the project's, which often ignores the predictions
    return _list_files(
        "prediction",
        prediction_directory_path,
        [
            *IGNORED_MODEL_FILES,
            ".gitignore",
        ],
    )


def _upload_files(
    *,
    group_name: str,
    storage: dict[str, Upload],
    found_files: dict[str, str],
    dry: bool,
    client: Client,
    preferred_chunk_size: int,
    requirements_mode: RequirementsMode,
    upload_cache: UploadCache,
    freeze_opt_out_hint: str = DEFAULT_FREEZE_OPT_OUT_HINT,
):
    import requests
    from crunch_convert import RequirementLanguage, requirements_txt

    total_size: int = 0

    now = datetime.now(tz=timezone.utc).replace(tzinfo=None)

    def format_age(created_at: datetime) -> str:
        return format_timespan(now - created_at, max_units=1)

    def handle_bytes(
        *,
        data: bytes,
        name: str,
        log_action: str | None = None,
    ):
        checksum, reused_upload = upload_cache.try_reuse_bytes(data=data)
        if reused_upload is not None:
            size = reused_upload.size

            print(f"reused cached {group_name} file: {name} ({format_size(size)}, {format_age(reused_upload.created_at)} old)")
            storage[name] = reused_upload

        else:
            size = len(data)

            upload = handle(
                io=BytesIO(data),
                name=name,
                size=size,
                log_action=log_action,
            )

            if upload is not None:
                upload_cache.register_bytes(checksum=checksum, upload=upload)

        nonlocal total_size
        total_size += size

    def handle_file(
        *,
        name: str,
        absolute_path: str,
    ):
        checksum, reused_upload = upload_cache.try_reuse_file(relative_path=name, absolute_path=absolute_path)
        if reused_upload is not None:
            size = reused_upload.size

            print(f"reused cached {group_name} file: {name} ({format_size(size)}, {format_age(reused_upload.created_at)} old)")
            storage[name] = reused_upload

        else:
            with open(absolute_path, "rb") as fd:
                stat = os.fstat(fd.fileno())
                size = stat.st_size

                upload = handle(
                    io=fd,
                    name=name,
                    size=size,
                )

            if upload is not None:
                upload_cache.register_file(checksum=checksum, upload=upload, relative_path=name, size=stat.st_size, modification_time=to_modification_time(stat))

        nonlocal total_size
        total_size += size

    def handle(
        io: BinaryIO,
        name: str,
        size: int,
        log_action: str | None = None,
    ) -> Upload | None:
        if log_action:
            print(f"{log_action}: {name} ({format_size(size)})")
        else:
            print(f"found {group_name} file: {name} ({format_size(size)})")

        if dry:
            return

        upload = storage[name] = client.uploads.send_from_io(
            io=io,
            name=name,
            size=size,
            preferred_chunk_size=preferred_chunk_size,
            progress_bar=True,
            logger=get_cli_logger(),
        )

        return upload

    def handle_requirements(
        *,
        path: str,
        language: RequirementLanguage,
        skip_freezing: bool = False,
    ):
        with open(path, "r") as fd:
            original_requirements_file = fd.read()

        try:
            requirements = requirements_txt.parse_from_file(
                language=language,
                file_content=original_requirements_file,
            )
        except requirements_txt.RequirementParseError as error:
            print(f"{language.txt_file_name}: {error}")
            raise click.Abort()

        whitelist = requirements_txt.CachedWhitelist(
            requirements_txt.CrunchHubWhitelist(
                api_base_url=store.api_base_url,
            )
        )

        forbidden_names: list[str] = []
        for requirement in requirements:
            try:
                library = whitelist.find_library(
                    language=requirement.language,
                    name=requirement.name,
                )
            except requests.RequestException as error:
                print(f"{language.txt_file_name}: whitelist could not be reached, requirements not checked: {error}", file=sys.stderr)
                break

            if library is None:
                forbidden_names.append(requirement.name)

        if forbidden_names:
            raise ForbiddenLibraryException(
                "forbidden packages has been found",

                # TODO Find a better way!
                requirements=[
                    {"name": name, "language": language.name}
                    for name in forbidden_names
                ]
            )

        if skip_freezing:
            frozen_requirements = requirements
        else:
            frozen_requirements = requirements_txt.freeze(
                requirements=requirements,
                freeze_only_if_required=False,
                version_finder=requirements_txt.LocalSitePackageVersionFinder(),
            )

        if requirements == frozen_requirements:
            handle_bytes(
                data=original_requirements_file.encode("utf-8"),
                name=language.txt_file_name,
                log_action="using original file",
            )

            return False
        else:
            frozen_requirements_files = requirements_txt.format_files_from_named(
                frozen_requirements,
                header="frozen from local environment",
                whitelist=whitelist,
            )

            frozen_requirements_file = frozen_requirements_files[language]

            handle_bytes(
                data=frozen_requirements_file.encode("utf-8"),
                name=language.txt_file_name,
                log_action="froze file",
            )

            handle_bytes(
                data=original_requirements_file.encode("utf-8"),
                name=language.original_txt_file_name,
                log_action="rename original file",
            )

            return True

    if requirements_mode != RequirementsMode.IGNORE:
        for language in RequirementLanguage:
            text_file_absolute_path = found_files.pop(language.txt_file_name, None)
            if text_file_absolute_path is None:
                continue

            has_frozen = handle_requirements(
                path=text_file_absolute_path,
                language=language,
                skip_freezing=requirements_mode != RequirementsMode.FREEZE,
            )

            if has_frozen:
                found_files.pop(language.original_txt_file_name, None)

                print(f"{language.txt_file_name}: pinned to the installed versions in the submission, which the cloud run uses (your file is sent as {language.original_txt_file_name}, and stays unchanged locally); use {freeze_opt_out_hint} to push your file as it is")

    for name, absolute_path in found_files.items():
        handle_file(
            name=name,
            absolute_path=absolute_path,
        )

    print(f"total {group_name} size: {format_size(total_size)}")


@overload
def push(
    *,
    repository: Repository,
    message: str,
    main_file_path: str,
    model_directory_relative_path: str,
    include_installed_packages_version: bool,
    no_afterword: bool,
    dry: Literal[True],
    fallback_submitter_imprint: str | None = None,
    freeze_opt_out_hint: str = DEFAULT_FREEZE_OPT_OUT_HINT,
    excluded_patterns: list[str] | None = None,
    excluded_patterns_directory_path: str | None = None,
    load_submission_module: Callable[[], "SubmissionModule | None"] | None = None,
    verbose: bool = False,
) -> None:
    ...


@overload
def push(
    *,
    repository: Repository,
    message: str,
    main_file_path: str,
    model_directory_relative_path: str,
    include_installed_packages_version: bool,
    no_afterword: bool,
    dry: Literal[False],
    fallback_submitter_imprint: str | None = None,
    freeze_opt_out_hint: str = DEFAULT_FREEZE_OPT_OUT_HINT,
    excluded_patterns: list[str] | None = None,
    excluded_patterns_directory_path: str | None = None,
    load_submission_module: Callable[[], "SubmissionModule | None"] | None = None,
    verbose: bool = False,
) -> Submission:
    ...


def push(
    *,
    repository: Repository,
    message: str,
    main_file_path: str,
    model_directory_relative_path: str,
    include_installed_packages_version: bool,
    no_afterword: bool,
    dry: bool,
    fallback_submitter_imprint: str | None = None,
    freeze_opt_out_hint: str = DEFAULT_FREEZE_OPT_OUT_HINT,
    excluded_patterns: list[str] | None = None,
    excluded_patterns_directory_path: str | None = None,
    load_submission_module: Callable[[], "SubmissionModule | None"] | None = None,
    verbose: bool = False,
) -> Submission | None:
    _ensure_message_length(message)

    submission_directory_path = repository.root_directory_path

    found_code_files = list_code_files(submission_directory_path, model_directory_relative_path, excluded_patterns, excluded_patterns_directory_path)
    if REQUIREMENTS_TXT not in found_code_files:
        print(f"warning: no {REQUIREMENTS_TXT} found, the cloud environment pre-installed packages might change, include one to ensure consistent dependencies")
        raise click.Abort()

    found_model_files = list_model_files(submission_directory_path, model_directory_relative_path)

    client, project = repository.create_client()
    competition = project.competition

    _check_submission_files(
        load_submission_module or partial(_load_submission_module, competition.name),
        SubmissionType.CODE,
        submission_files=found_code_files,
        model_files=found_model_files,
        verbose=verbose,
    )

    code_files: dict[str, Upload] = {}
    model_files: dict[str, Upload] = {}

    with _open_upload_cache(repository, client, dry=dry, uploads=[code_files, model_files]) as upload_cache:
        _upload_files(
            group_name="code",
            storage=code_files,
            found_files=found_code_files,
            dry=dry,
            client=client,
            preferred_chunk_size=_PREFERRED_CHUNK_SIZE,
            requirements_mode=RequirementsMode.FREEZE if include_installed_packages_version else RequirementsMode.INCLUDE,
            upload_cache=upload_cache,
            freeze_opt_out_hint=freeze_opt_out_hint,
        )

        _upload_files(
            group_name="model",
            storage=model_files,
            found_files=found_model_files,
            dry=dry,
            client=client,
            preferred_chunk_size=_PREFERRED_CHUNK_SIZE,
            requirements_mode=RequirementsMode.IGNORE,
            upload_cache=upload_cache,
        )

        if dry:
            print("dry run, not uploading files")
            return None

        print(f"export {competition.name}:project/{project.user_id}/{project.name}")
        submission = project.submissions.create(
            message=message,
            main_file_path=main_file_path,
            model_directory_path=model_directory_relative_path,
            type=SubmissionType.CODE,
            code_files=_to_upload_ids(code_files),
            model_files=_to_upload_ids(model_files),
            submitter_imprint=_get_submitter_imprint(fallback_submitter_imprint),
        )

        if not no_afterword:
            _print_success(submission)

        return submission


def push_prediction(
    *,
    repository: Repository,
    message: str,
    prediction_directory_path: str,
    dry: bool,
    fallback_submitter_imprint: str | None = None,
    load_submission_module: Callable[[], "SubmissionModule | None"] | None = None,
    verbose: bool = False,
) -> Submission | None:
    _ensure_message_length(message)

    client, project = repository.create_client()
    competition = project.competition

    if not competition.allow_predictions:
        raise PredictionSubmissionNotAllowedException("prediction submissions are not allowed")

    found_prediction_files = list_prediction_files(prediction_directory_path)
    if not found_prediction_files:
        print(f"prediction: no file found in {prediction_directory_path}", file=sys.stderr)
        raise click.Abort()

    _ensure_submit_quota(
        project.submit_quota,
        total_size=sum(
            os.path.getsize(absolute_path)
            for absolute_path in found_prediction_files.values()
        ),
    )

    _check_submission_files(
        load_submission_module or partial(_load_submission_module, competition.name),
        SubmissionType.PREDICTION,
        submission_files=found_prediction_files,
        model_files={},
        verbose=verbose,
    )

    prediction_files: dict[str, Upload] = {}

    with _open_upload_cache(repository, client, dry=dry, uploads=[prediction_files]) as upload_cache:
        _upload_files(
            group_name="prediction",
            storage=prediction_files,
            found_files=found_prediction_files,
            dry=dry,
            client=client,
            preferred_chunk_size=_PREFERRED_CHUNK_SIZE,
            requirements_mode=RequirementsMode.IGNORE,
            upload_cache=upload_cache,
        )

        if dry:
            print("dry run, not uploading files")
            return None

        print(f"export {competition.name}:project/{project.user_id}/{project.name}")
        submission = project.submissions.create(
            message=message,
            type=SubmissionType.PREDICTION,
            code_files=_to_upload_ids(prediction_files),
            submitter_imprint=_get_submitter_imprint(fallback_submitter_imprint),
        )

        _print_success(submission, run=_wait_for_run(submission))

        return submission


def _load_submission_module(competition_name: str) -> "SubmissionModule | None":
    from crunch.unstructured import SubmissionModule, deduce_code_loader

    loader = deduce_code_loader(
        competition_name=competition_name,
        file_name="submission",
    )

    return SubmissionModule.load(loader)


def _check_submission_files(
    load_submission_module: Callable[[], "SubmissionModule | None"],
    submission_type: SubmissionType,
    *,
    submission_files: dict[str, str],
    model_files: dict[str, str],
    verbose: bool = False,
) -> None:
    from crunch.unstructured import File, ParticipantVisibleError

    try:
        module = load_submission_module()
    except Exception as error:
        print(f"submission check: could not be loaded, the server will check the files: {error}", file=sys.stderr)
        return

    if module is None:
        return

    # the competition's check logs each of its steps: only its verdict matters, unless asked
    try:
        with nullcontext() if verbose else redirect_stdout(StringIO()):
            module.check(
                submission_type=submission_type,
                submission_files=[
                    File.from_local(absolute_path, name)
                    for name, absolute_path in submission_files.items()
                ],
                model_files=[
                    File.from_local(absolute_path, name)
                    for name, absolute_path in model_files.items()
                ],
            )
    except ParticipantVisibleError as error:
        print(f"submission: {error}", file=sys.stderr)
        raise click.Abort()
    except Exception as error:
        print(f"submission check: could not run, the server will check the files: {error}", file=sys.stderr)


def _ensure_message_length(message: str) -> None:
    message_length = len(message)
    if message_length > SUBMISSION_MESSAGE_LENGTH:
        print(f"submission: message too long: {message_length}/{SUBMISSION_MESSAGE_LENGTH}", file=sys.stderr)
        raise click.Abort()


def _ensure_submit_quota(
    quota: ProjectSubmitQuota,
    *,
    total_size: int,
) -> None:
    # the server checks the same, but only once everything is uploaded

    submissions_per_day = quota.submissions_per_day
    if not submissions_per_day.bypass and submissions_per_day.current >= submissions_per_day.maximum:
        raise DailySubmissionLimitExceededException("daily submission limit exceeded", submissions_per_day.maximum)

    successful_submissions_per_crunch = quota.successful_submissions_per_crunch
    if successful_submissions_per_crunch is not None and not successful_submissions_per_crunch.bypass and successful_submissions_per_crunch.current >= successful_submissions_per_crunch.maximum:
        resets_at = successful_submissions_per_crunch.resets_at

        raise SuccessfulSubmissionLimitExceededException(
            "successful submission limit exceeded",
            successful_submissions_per_crunch.maximum,
            resets_at.isoformat() if resets_at is not None else "unknown",
        )

    maximum_size = quota.prediction_file.total_size
    if total_size > maximum_size:
        raise SubmissionTooBigException("submission too big", total_size, maximum_size)


@contextmanager
def _open_upload_cache(
    repository: Repository,
    client: Client,
    *,
    dry: bool,
    uploads: list[dict[str, Upload]],
) -> Generator[UploadCache, None, None]:
    keep_cached = not dry
    upload_cache: UploadCache = (
        FileUploadCache.load(repository, client)
        if keep_cached
        else NoUploadCache()
    )

    try:
        yield upload_cache
    finally:
        upload_cache.persist()

        for files in uploads:
            _cleanup(client, files, keep_cached)


def _to_upload_ids(uploads: dict[str, Upload] | None) -> dict[str, str]:
    if uploads is None:
        return {}

    return {
        path: upload.id
        for path, upload in uploads.items()
    }


def _cleanup(
    client: Client,
    files: dict[str, Upload],
    keep_cached: bool,
):
    upload_ids_to_delete = [
        upload.id
        for upload in files.values()
        if not keep_cached or upload.status != UploadStatus.SUCCEEDED
    ]

    try:
        client.uploads.batch_delete(upload_ids_to_delete)
    except Exception as error:
        print(f"push: failed to delete uploads: {error}", file=sys.stderr)


def _print_success(
    submission: Submission,
    *,
    run: Run | None = None,
):
    print("\n---")
    print(f"submission #{submission.number} successfully uploaded!")
    print()

    project = submission.project
    competition = project.competition
    web_url_formatter = WebUrlFormatter.from_env()

    if run is not None:
        url = web_url_formatter.run(
            competition.name,
            user_login=project.user.login,
            project_name=project.name,
            run_id=run.id,
        )
        print(f"follow its run: {url}")
    else:
        url = web_url_formatter.submission(
            competition.name,
            user_id=project.user_id,
            project_name=project.name,
            submission_number=submission.number,
        )
        print(f"find it on your dashboard: {url}")


def _wait_for_run(
    submission: Submission,
) -> Run | None:
    # the platform creates the run of a prediction submission by itself, right after the submission
    deadline = time.monotonic() + _RUN_WAIT_SECONDS

    while True:
        try:
            runs = submission.project.runs.list(submission=submission)
        except ApiException:
            return None

        if runs:
            return max(runs, key=lambda run: run.id)

        if time.monotonic() >= deadline:
            return None

        time.sleep(_RUN_WAIT_INTERVAL_SECONDS)


def _get_submitter_imprint(fallback: str | None = None) -> str:
    try:
        from detect_agent import determine_agent

        result = determine_agent()
        if result["is_agent"] is True:
            name = result["agent"]["name"]

            if not re.fullmatch(r"[!-~]{1,100}", name):
                return "agent/unknown"

            return f"agent/{name}"
    except Exception:
        pass

    if sys.stdin is not None and sys.stdin.isatty():
        return "human/cli"

    if fallback is not None:
        return fallback

    return "unknown/cli"
