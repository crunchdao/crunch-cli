from unittest import mock

from crunch.api import SubmissionType
from crunch.api._domain.submission import SubmissionCollection


def _collection() -> tuple[SubmissionCollection, mock.MagicMock]:
    project = mock.MagicMock()
    collection = SubmissionCollection(project)
    collection.from_dict = mock.MagicMock()

    return collection, project.client.api.post_json


def test_a_prediction_sends_no_paths():
    collection, post_json = _collection()

    collection.create(
        message="first try",
        type=SubmissionType.PREDICTION,
        code_files={"prediction.parquet": "upload-1"},
        submitter_imprint="human/cli",
    )

    body = post_json.call_args.kwargs["json"]
    assert body["mainFilePath"] is None
    assert body["modelDirectoryPath"] is None
    assert body["modelFiles"] is None


def test_code_sends_its_paths():
    collection, post_json = _collection()

    collection.create(
        message="first try",
        main_file_path="main.py",
        model_directory_path="resources",
        type=SubmissionType.CODE,
        code_files={"main.py": "upload-1"},
        model_files={},
        submitter_imprint="human/cli",
    )

    body = post_json.call_args.kwargs["json"]
    assert body["mainFilePath"] == "main.py"
    assert body["modelDirectoryPath"] == "resources"
