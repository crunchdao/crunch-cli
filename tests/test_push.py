import pathlib
from datetime import datetime
from typing import Any
from unittest import mock

import click
import pytest
from crunch_convert import RequirementLanguage

from crunch.api import DailySubmissionLimitExceededException, PredictionSubmissionNotAllowedException, ProjectSubmitQuota, ProjectSubmitQuotaCountLimit, ProjectSubmitQuotaFileLimit, SubmissionTooBigException, SubmissionType, SuccessfulSubmissionLimitExceededException, WebUrlFormatter
from crunch.command.push import RequirementsMode, _check_submission_files, _upload_files, list_code_files, list_model_files, list_prediction_files, push, push_prediction  # pyright: ignore[reportPrivateUsage]
from crunch.command.push._cache import NoUploadCache
from crunch.unstructured import CodeLoadError, File, ParticipantVisibleError
from crunch.utils import to_unix_path


def _workspace(tmp_path: pathlib.Path) -> str:
    for name in ("main.py", "requirements.txt", "resources/model.joblib", "resources_v2/model.joblib", "resources_sub6/bundle.pt", "catboost_info/learn_error.tsv", "sub/main.py", "sub/weights.pt", "sub/models/a.bin", "models/b.bin"):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("content")

    return str(tmp_path)


def test_without_patterns_only_the_model_directory_is_left_out(tmp_path: pathlib.Path):
    files = list_code_files(_workspace(tmp_path), "resources_v2")

    assert "resources_v2/model.joblib" not in files
    assert {"resources/model.joblib", "resources_sub6/bundle.pt", "catboost_info/learn_error.tsv", "sub/weights.pt"} <= set(files)


def test_patterns_from_the_root(tmp_path: pathlib.Path):
    root = _workspace(tmp_path)

    files = list_code_files(root, "resources_v2", ["resources/", "resources_*/", "catboost_info/", "*.pt", "/models/"], root)

    # `*.pt` matches at any depth, `/models/` only at the root
    assert sorted(files) == ["main.py", "requirements.txt", "sub/main.py", "sub/models/a.bin"]


def test_patterns_are_relative_to_the_call_directory(tmp_path: pathlib.Path):
    root = _workspace(tmp_path)

    files = list_code_files(root, "resources_v2", ["models/", "*.pt", "*.joblib"], str(tmp_path / "sub"))

    # as a `.gitignore` in `sub/`: only what is below it, not `models/` nor the `.joblib` and `.pt` files outside it
    assert "sub/models/a.bin" not in files and "sub/weights.pt" not in files
    assert {"models/b.bin", "resources/model.joblib", "resources_sub6/bundle.pt", "sub/main.py"} <= set(files)


def _push_requirements(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str], *, frozen: bool, **options: Any) -> str:
    requirements_path = tmp_path / "requirements.txt"
    requirements_path.write_text("pandas\n")

    def freeze(requirements: Any, **arguments: Any) -> Any:
        return ["pandas==3.1.1"] if frozen else requirements

    def format_files(requirements: Any, **arguments: Any) -> dict[RequirementLanguage, str]:
        return {language: "pandas==3.1.1\n" for language in RequirementLanguage}

    with (
        mock.patch("crunch_convert.requirements_txt.CachedWhitelist", return_value=mock.MagicMock()),
        mock.patch("crunch_convert.requirements_txt.freeze", side_effect=freeze),
        mock.patch("crunch_convert.requirements_txt.format_files_from_named", side_effect=format_files),
    ):
        _upload_files(
            group_name="code",
            storage={},
            found_files={"requirements.txt": str(requirements_path)},
            dry=True,
            client=mock.MagicMock(),
            preferred_chunk_size=1,
            requirements_mode=RequirementsMode.FREEZE,
            upload_cache=NoUploadCache(),
            **options,
        )

    return capsys.readouterr().out


def test_a_frozen_requirements_file_is_explained(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    output = _push_requirements(tmp_path, capsys, frozen=True)

    assert "froze file: requirements.txt" in output
    assert "requirements.txt: pinned to the installed versions in the submission" in output
    assert "requirements.original.txt, and stays unchanged locally" in output and "--no-pip-freeze" in output
    assert (tmp_path / "requirements.txt").read_text() == "pandas\n"


def test_a_notebook_push_names_its_own_option(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    output = _push_requirements(tmp_path, capsys, frozen=True, freeze_opt_out_hint="`include_installed_packages_version=False`")

    assert "use `include_installed_packages_version=False` to push your file as it is" in output
    assert "--no-pip-freeze" not in output


def test_an_already_pinned_requirements_file_is_not(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    output = _push_requirements(tmp_path, capsys, frozen=False)

    assert "using original file: requirements.txt" in output
    assert "pinned to the installed versions" not in output


def _write(root: pathlib.Path, *names: str, content: str = "content") -> None:
    for name in names:
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)


def test_the_ignore_rules_apply_to_the_model_files(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch):
    _write(tmp_path, "main.py", "resources/model.pt", "resources/.DS_Store", "resources/sub/cache.tmp")
    _write(tmp_path, "resources/.gitignore", content="*.tmp\n")
    monkeypatch.chdir(tmp_path)

    files = list_model_files(str(tmp_path), "resources")

    assert sorted(files) == [".gitignore", "model.pt"]


def test_the_project_gitignore_applies_to_a_nested_model_directory(tmp_path: pathlib.Path):
    _write(tmp_path, "models/v1/model.pt", "models/v1/cache.tmp", "models/v1/sub/notes.txt")
    _write(tmp_path, ".gitignore", content="*.tmp\n")
    _write(tmp_path, "models/.gitignore", content="notes.txt\n")

    assert sorted(list_model_files(str(tmp_path), "models/v1")) == ["model.pt"]


def test_the_prediction_files_keep_their_relative_path(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch):
    prediction = tmp_path / "project" / "prediction"
    _write(prediction, "prediction_features.parquet", "images/a.tar", ".DS_Store", "scratch/notes.tmp")
    _write(prediction, ".gitignore", content="*.tmp\n")
    _write(prediction / "images", ".gitignore", content="*.log\n")
    _write(tmp_path / "project", ".gitignore", content="prediction/\n*.parquet\n")

    # `crunch push-prediction` runs from the project's root, whatever the directory
    monkeypatch.chdir(tmp_path)

    files = list_prediction_files(str(prediction))

    # the `.gitignore` files are not sent, and the project's one does not apply
    assert sorted(files) == ["images/a.tar", "prediction_features.parquet"]
    assert files["images/a.tar"] == to_unix_path(str(prediction / "images" / "a.tar"))


def test_the_gitignored_files_are_counted(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    _write(tmp_path, "main.py", "notes.txt", "resources/model.pt", "resources/sub/weights.pt", "prediction/a.parquet", "prediction/b.log")
    _write(tmp_path, ".gitignore", content="resources/\nnotes.txt\n")
    _write(tmp_path, "prediction/.gitignore", content="*.log\n")

    assert "notes.txt" not in list_code_files(str(tmp_path), "resources")
    assert capsys.readouterr().out == "1 code file ignored by your .gitignore\n"

    assert list_model_files(str(tmp_path), "resources") == {}
    assert capsys.readouterr().out == "2 model files ignored by your .gitignore\n"

    assert list(list_prediction_files(str(tmp_path / "prediction"))) == ["a.parquet"]
    assert capsys.readouterr().out == "1 prediction file ignored by your .gitignore\n"


def test_the_files_that_are_never_sent_are_not_counted_as_gitignored(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    _write(tmp_path, "main.py", "__pycache__/main.pyc", "data/X.parquet", "resources/.DS_Store", "resources/model.pt")
    _write(tmp_path, ".gitignore", content="__pycache__/\ndata/\n.DS_Store\n")

    list_code_files(str(tmp_path), "resources")
    list_model_files(str(tmp_path), "resources")

    assert capsys.readouterr().out == ""


def _quota(
    *,
    prediction_size: int = 1_000,
    submissions_today: int = 0,
    successful_submissions: int | None = None,
    bypass: bool = False,
) -> ProjectSubmitQuota:
    return ProjectSubmitQuota(
        code_files=ProjectSubmitQuotaFileLimit(total_size=1),
        model_files=ProjectSubmitQuotaFileLimit(total_size=1),
        notebook_file=ProjectSubmitQuotaFileLimit(total_size=1),
        prediction_file=ProjectSubmitQuotaFileLimit(total_size=prediction_size),
        submissions_per_day=ProjectSubmitQuotaCountLimit(current=submissions_today, maximum=5, bypass=bypass),
        successful_submissions_per_crunch=(
            ProjectSubmitQuotaCountLimit(current=successful_submissions, maximum=2, bypass=bypass, resets_at=datetime(2026, 12, 14))
            if successful_submissions is not None
            else None
        ),
    )


def _push_prediction(
    tmp_path: pathlib.Path,
    *,
    allow_predictions: bool = True,
    quota: ProjectSubmitQuota | None = None,
    names: tuple[str, ...] = ("prediction_embedding.parquet", "images/a.tar"),
    dry: bool = False,
    runs_per_check: list[list[Any]] | None = None,
    run_wait_seconds: float = 3,
    submission_module: mock.MagicMock | None = None,
    client: mock.MagicMock | None = None,
    **push_arguments: Any,
) -> mock.MagicMock:
    prediction = tmp_path / "prediction"
    prediction.mkdir()
    _write(prediction, *names)

    def send_from_io(*, name: str, **arguments: Any) -> mock.MagicMock:
        return mock.MagicMock(id=f"upload-{name}")

    client = client or mock.MagicMock()
    client.uploads.send_from_io.side_effect = send_from_io

    project = mock.MagicMock()
    project.competition.allow_predictions = allow_predictions
    project.submit_quota = quota or _quota()

    submission = project.submissions.create.return_value
    submission.number = 7
    submission.project.competition.name = "broad-liver-1"
    submission.project.user.login = "alice"
    submission.project.name = "liver"
    submission.project.user_id = 42
    submission.project.runs.list.side_effect = runs_per_check or [[mock.MagicMock(id=3)]]

    repository = mock.MagicMock()
    repository.create_client.return_value = (client, project)

    with (
        mock.patch("crunch.command.push.FileUploadCache.load", return_value=NoUploadCache()),
        mock.patch("crunch.command.push.WebUrlFormatter.from_env", return_value=WebUrlFormatter("https://hub.example/")),
        mock.patch("crunch.command.push.time.sleep"),
        mock.patch("crunch.command.push._RUN_WAIT_SECONDS", run_wait_seconds),
        mock.patch("crunch.command.push._load_submission_module", return_value=submission_module),
    ):
        push_prediction(
            repository=repository,
            message="first try",
            prediction_directory_path=str(prediction),
            dry=dry,
            **push_arguments,
        )

    return project


def test_a_prediction_push_creates_a_prediction_submission(tmp_path: pathlib.Path):
    project = _push_prediction(tmp_path)

    arguments = project.submissions.create.call_args.kwargs
    assert arguments["type"] == SubmissionType.PREDICTION
    assert arguments["code_files"] == {"prediction_embedding.parquet": "upload-prediction_embedding.parquet", "images/a.tar": "upload-images/a.tar"}
    assert "model_files" not in arguments
    assert "main_file_path" not in arguments
    assert "model_directory_path" not in arguments
    assert arguments["message"] == "first try"


def test_a_dry_prediction_push_creates_nothing(tmp_path: pathlib.Path):
    project = _push_prediction(tmp_path, dry=True)

    project.submissions.create.assert_not_called()


def test_a_competition_without_predictions_refuses_them(tmp_path: pathlib.Path):
    with pytest.raises(PredictionSubmissionNotAllowedException):
        _push_prediction(tmp_path, allow_predictions=False)


def test_an_empty_prediction_directory_is_refused(tmp_path: pathlib.Path):
    with pytest.raises(click.Abort):
        _push_prediction(tmp_path, names=(".gitignore",))


@pytest.mark.parametrize(
    ("quota", "exception"),
    [
        (_quota(submissions_today=5), DailySubmissionLimitExceededException),
        (_quota(successful_submissions=2), SuccessfulSubmissionLimitExceededException),
        (_quota(prediction_size=10), SubmissionTooBigException),
    ],
)
def test_the_quota_is_checked_before_uploading(tmp_path: pathlib.Path, quota: ProjectSubmitQuota, exception: type[Exception]):
    with pytest.raises(exception):
        _push_prediction(tmp_path, quota=quota)


def test_a_bypassed_quota_does_not_block(tmp_path: pathlib.Path):
    project = _push_prediction(tmp_path, quota=_quota(submissions_today=5, successful_submissions=2, bypass=True))

    project.submissions.create.assert_called_once()


def test_a_prediction_push_shows_its_run(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    project = _push_prediction(tmp_path, runs_per_check=[[], [], [mock.MagicMock(id=12)]])

    submission = project.submissions.create.return_value
    assert submission.project.runs.list.call_count == 3
    assert "follow its run: https://hub.example/competitions/broad-liver-1/models/alice/liver/runs/12" in capsys.readouterr().out


def test_a_prediction_push_without_a_run_shows_the_submission(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    _push_prediction(tmp_path, runs_per_check=[[]], run_wait_seconds=0)

    assert "find it on your dashboard: https://hub.example/competitions/broad-liver-1/projects/42/liver/submissions/7" in capsys.readouterr().out


def test_the_submission_check_receives_the_prediction_files(tmp_path: pathlib.Path):
    submission_module = mock.MagicMock()

    _push_prediction(tmp_path, submission_module=submission_module)

    arguments = submission_module.check.call_args.kwargs
    assert arguments["submission_type"] == SubmissionType.PREDICTION
    assert sorted(file.path for file in arguments["submission_files"]) == ["images/a.tar", "prediction_embedding.parquet"]
    assert arguments["model_files"] == []


def test_a_prediction_push_uses_the_given_submission_module(tmp_path: pathlib.Path):
    default_submission_module = mock.MagicMock()
    given_submission_module = mock.MagicMock()

    _push_prediction(tmp_path, submission_module=default_submission_module, load_submission_module=lambda: given_submission_module)

    given_submission_module.check.assert_called_once()
    default_submission_module.check.assert_not_called()


def test_a_prediction_push_falls_back_to_the_given_submitter_imprint(tmp_path: pathlib.Path):
    with mock.patch.dict("sys.modules", {"detect_agent": None}), mock.patch("crunch.command.push.sys.stdin", None):
        project = _push_prediction(tmp_path, fallback_submitter_imprint="human/notebook/colab")

    assert project.submissions.create.call_args.kwargs["submitter_imprint"] == "human/notebook/colab"


def test_a_refused_submission_check_stops_before_uploading(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    submission_module = mock.MagicMock()
    submission_module.check.side_effect = ParticipantVisibleError("missing `Method description.md`")
    client = mock.MagicMock()

    with pytest.raises(click.Abort):
        _push_prediction(tmp_path, submission_module=submission_module, client=client)

    client.uploads.send_from_io.assert_not_called()
    assert "submission: missing `Method description.md`" in capsys.readouterr().err


def test_a_broken_submission_check_lets_the_server_decide(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    submission_module = mock.MagicMock()
    submission_module.check.side_effect = ImportError("No module named 'crunch.custom'")

    project = _push_prediction(tmp_path, submission_module=submission_module)

    project.submissions.create.assert_called_once()
    assert "submission check: could not run, the server will check the files" in capsys.readouterr().err


def test_a_submission_check_that_cannot_load_lets_the_server_decide(capsys: pytest.CaptureFixture[str]):
    def load_submission_module() -> None:
        raise CodeLoadError("could not load submission.py")

    _check_submission_files(load_submission_module, SubmissionType.CODE, submission_files={}, model_files={})

    assert "submission check: could not be loaded, the server will check the files" in capsys.readouterr().err


def _logging_submission_module(error: Exception | None = None) -> mock.MagicMock:
    def check(**arguments: Any) -> None:
        print("Finding report file took 0:00:00.001")
        if error is not None:
            raise error

    submission_module = mock.MagicMock()
    submission_module.check.side_effect = check
    return submission_module


def test_the_steps_of_the_submission_check_are_hidden(capsys: pytest.CaptureFixture[str]):
    submission_module = _logging_submission_module()

    _check_submission_files(lambda: submission_module, SubmissionType.CODE, submission_files={}, model_files={})

    assert "Finding report file" not in capsys.readouterr().out


def test_verbose_shows_the_steps_of_the_submission_check(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    _push_prediction(tmp_path, submission_module=_logging_submission_module(), verbose=True)

    assert "Finding report file" in capsys.readouterr().out


def test_a_hidden_submission_check_still_says_why_it_refuses(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    submission_module = _logging_submission_module(ParticipantVisibleError("missing `Method description.md`"))

    with pytest.raises(click.Abort):
        _push_prediction(tmp_path, submission_module=submission_module)

    output = capsys.readouterr()
    assert "Finding report file" not in output.out
    assert "submission: missing `Method description.md`" in output.err


def test_a_code_push_checks_its_code_and_model_files_before_uploading(tmp_path: pathlib.Path, capsys: pytest.CaptureFixture[str]):
    _write(tmp_path, "main.py", "requirements.txt", "resources/model.pt")

    submission_module = mock.MagicMock()
    submission_module.check.side_effect = ParticipantVisibleError("missing `Method description.md`")

    client = mock.MagicMock()
    repository = mock.MagicMock(root_directory_path=str(tmp_path))
    repository.create_client.return_value = (client, mock.MagicMock())

    with pytest.raises(click.Abort):
        push(
            repository=repository,
            message="first try",
            main_file_path="main.py",
            model_directory_relative_path="resources",
            include_installed_packages_version=False,
            no_afterword=True,
            dry=False,
            load_submission_module=lambda: submission_module,
        )

    arguments = submission_module.check.call_args.kwargs
    assert arguments["submission_type"] == SubmissionType.CODE
    assert sorted(file.path for file in arguments["submission_files"]) == ["main.py", "requirements.txt"]
    assert [file.path for file in arguments["model_files"]] == ["model.pt"]

    client.uploads.send_from_io.assert_not_called()
    assert "submission: missing `Method description.md`" in capsys.readouterr().err


def test_the_submission_check_reads_local_text_files_as_utf8(tmp_path: pathlib.Path):
    (tmp_path / "Method description.md").write_bytes("It\u2019s a \u201cmodel\u201d".encode("utf-8"))

    file = File.from_local(str(tmp_path / "Method description.md"), "Method description.md")

    assert file.text == "It\u2019s a \u201cmodel\u201d"
