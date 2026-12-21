from typing import Any, Literal, TypeAlias

import click

import crunch.api as api
from crunch.command._common import get_cli_logger
from crunch.command.init import init
from crunch.download import download_files
from crunch.repository import Repository

SetupSubmissionNumberType: TypeAlias = int | Literal["latest", "scratch"]


class SetupSubmissionNumberClickType(click.ParamType):  # pyright: ignore[reportMissingTypeArgument]
    name = "number"

    def get_metavar(self, param: click.Parameter, ctx: click.Context | None = None) -> str:  # pyright: ignore[reportIncompatibleMethodOverride]
        return "[latest|scratch|<number>]"

    def convert(self, value: Any, param: click.Parameter | None, ctx: click.Context | None) -> SetupSubmissionNumberType:
        if "latest" == value:
            return "latest"

        if "scratch" == value:
            return "scratch"

        if isinstance(value, int) or value.isdigit():
            return int(value)

        self.fail(
            f"'{value}' is not a valid integer.",
            param,
            ctx
        )


def setup(
    *,
    clone_token: str,
    competition_name: str,
    project_name: str | None,
    submission_number: SetupSubmissionNumberType | None,
    directory: str,
    model_directory: str,
    force: bool,
    no_model: bool,
    data_size_variant: api.SizeVariant,
) -> Repository:
    repository = init(
        clone_token=clone_token,
        competition_name=competition_name,
        project_name=project_name,
        directory=directory,
        model_directory=model_directory,
        force=force,
        data_size_variant=data_size_variant,
    )

    if submission_number is None:
        return repository

    _, project = repository.create_client()

    if submission_number == "scratch":
        print(f"setup: you decided to start from scratch, previous submission will not be downloaded")
        return repository

    try:
        submission = project.submissions.get("@last" if submission_number == "latest" else submission_number)
    except api.NeverSubmittedException:
        print(f"setup: you appear to have never submitted code before")
        return repository

    is_prediction = submission.type == api.SubmissionType.PREDICTION
    if is_prediction and submission_number == "latest":
        print(f"setup: the latest submission only contains predictions, it will not be downloaded (use `--submission {submission.number}` to restore it)")
        return repository

    urls = project.clone(
        submission_number=submission.number,
        include_model=not no_model,
    )

    submission_name = "the latest submission" if submission_number == "latest" else f"submission #{submission_number}"
    print(f"setup: restoring {len(urls)} file(s) from {submission_name}")

    download_files(urls, logger=get_cli_logger())

    return repository
