from unittest import mock

import pytest
import requests

from crunch.api import ApiException
from crunch.api._domain.upload import Upload, UploadCollection
from crunch.constants import UPLOAD_HTTP_TIMEOUT


def _send(upload: mock.MagicMock) -> None:
    collection = UploadCollection(mock.MagicMock())

    with mock.patch.object(collection, "create", return_value=upload):
        collection.send_from_io(io=mock.MagicMock(), name="prediction_images.tar", size=1)


def _upload(*, complete_error: Exception, has_succeeded: bool) -> mock.MagicMock:
    upload = mock.MagicMock(chunks=[])
    upload.complete.side_effect = complete_error
    upload.has_succeeded.return_value = has_succeeded

    return upload


@pytest.mark.parametrize("complete_error", [requests.exceptions.ReadTimeout(), ApiException("received 504")])
def test_a_failed_complete_carries_on_when_the_server_completed_it(complete_error: Exception):
    upload = _upload(complete_error=complete_error, has_succeeded=True)

    _send(upload)

    upload.abort.assert_not_called()


def test_a_failed_complete_aborts_when_the_server_did_not_complete_it():
    upload = _upload(complete_error=requests.exceptions.ReadTimeout(), has_succeeded=False)

    with pytest.raises(requests.exceptions.ReadTimeout):
        _send(upload)

    upload.abort.assert_called_once()


def test_complete_waits_longer_than_the_other_api_calls():
    client = mock.MagicMock()
    upload = UploadCollection(client).from_dict({
        "id": "abc",
        "name": "prediction_images.tar",
        "size": 1,
        "mediaType": "application/x-tar",
        "chunked": False,
        "status": "IN_PROGRESS",
        "provider": "AWS_S3",
        "expiresAt": "2026-12-14T00:00:00",
        "createdAt": "2026-12-13T00:00:00",
    })

    with mock.patch.object(Upload, "_update_from"):
        upload.complete()

    assert client.api.post_json.call_args.kwargs["timeout"] == UPLOAD_HTTP_TIMEOUT
