from pathlib import Path

import pytest

import datacollective.submissions as submissions_module
from datacollective.models import DatasetSubmission, License, Task, Visibility


def _build_complete_submission(
    *, file_upload_id: str | None = "file-upload-id"
) -> DatasetSubmission:
    values: dict[str, object] = {
        "name": "Dataset Name",
        "longDescription": "A detailed description of the dataset.",
        "task": Task.ASR,
        "locale": "en-US",
        "format": "TSV",
        "licenseAbbreviation": License.CC_BY_4_0,
        "restrictions": "No restrictions.",
        "forbiddenUsage": "Do not use for unlawful purposes.",
        "pointOfContactFullName": "Jane Doe",
        "pointOfContactEmail": "jane@example.com",
        "showContactInfo": False,
        "visibility": Visibility.PUBLIC,
        "agreeToSubmit": True,
    }
    if file_upload_id is not None:
        values["fileUploadId"] = file_upload_id
    return DatasetSubmission(**values)


def test_submit_submission_allows_minimal_payload_for_existing_remote_draft(
    monkeypatch,
) -> None:
    captured_request: dict[str, object] = {}

    class FakeResponse:
        def json(self) -> dict[str, object]:
            return {"submission": {"id": "submission-id", "status": "submitted"}}

    def fake_send_api_request(
        method: str, url: str, json_body: dict[str, object] | None = None
    ) -> FakeResponse:
        captured_request.update(
            {"method": method, "url": url, "json_body": json_body or {}}
        )
        return FakeResponse()

    monkeypatch.setattr(
        submissions_module, "_get_api_url", lambda: "https://api.example.test"
    )
    monkeypatch.setattr(submissions_module, "_send_api_request", fake_send_api_request)

    response = submissions_module.submit_submission(
        "submission-id",
        DatasetSubmission(agreeToSubmit=True),
    )

    assert response == {"submission": {"id": "submission-id", "status": "submitted"}}
    assert captured_request == {
        "method": "POST",
        "url": "https://api.example.test/submissions/submission-id",
        "json_body": {"agreeToSubmit": True},
    }


def _stub_submission_workflow(
    monkeypatch, sample_uploads: list[dict[str, object]]
) -> None:
    """Stub out every network step of `create_submission_with_upload`."""

    class FakeUploadState:
        fileUploadId = "file-upload-id"

    monkeypatch.setattr(
        submissions_module,
        "create_submission_draft",
        lambda submission: {"submission": {"id": "submission-id"}},
    )
    monkeypatch.setattr(
        submissions_module,
        "update_submission",
        lambda submission_id, submission: {"submission": {"id": submission_id}},
    )
    monkeypatch.setattr(
        submissions_module,
        "upload_dataset_file",
        lambda **kwargs: FakeUploadState(),
    )

    def fake_upload_sample_file(**kwargs: object) -> FakeUploadState:
        sample_uploads.append(kwargs)
        return FakeUploadState()

    monkeypatch.setattr(
        submissions_module, "upload_sample_file", fake_upload_sample_file
    )
    monkeypatch.setattr(
        submissions_module,
        "submit_submission",
        lambda submission_id, submission: {
            "submission": {"id": submission_id, "status": "submitted"}
        },
    )


def test_create_submission_with_upload_uploads_optional_sample_file(
    tmp_path: Path, monkeypatch
) -> None:
    archive_path = tmp_path / "dataset.tar.gz"
    archive_path.write_bytes(bytearray(b"dataset-payload"))
    sample_path = tmp_path / "sample.tar.gz"
    sample_path.write_bytes(bytearray(b"sample-payload"))
    sample_state_path = tmp_path / "sample-upload-state.json"
    sample_uploads: list[dict[str, object]] = []
    _stub_submission_workflow(monkeypatch, sample_uploads)

    response = submissions_module.create_submission_with_upload(
        file_path=str(archive_path),
        submission=_build_complete_submission(file_upload_id=None),
        sample_file_path=str(sample_path),
        sample_state_path=str(sample_state_path),
    )

    assert response["submission"]["status"] == "submitted"
    assert sample_uploads == [
        {
            "file_path": str(sample_path),
            "submission_id": "submission-id",
            "state_path": str(sample_state_path),
            "enable_logging": False,
            "part_size": submissions_module.DEFAULT_PART_SIZE,
            "max_workers": submissions_module.DEFAULT_MAX_WORKERS,
        }
    ]


def test_create_submission_with_upload_skips_sample_upload_by_default(
    tmp_path: Path, monkeypatch
) -> None:
    archive_path = tmp_path / "dataset.tar.gz"
    archive_path.write_bytes(bytearray(b"dataset-payload"))
    sample_uploads: list[dict[str, object]] = []
    _stub_submission_workflow(monkeypatch, sample_uploads)

    submissions_module.create_submission_with_upload(
        file_path=str(archive_path),
        submission=_build_complete_submission(file_upload_id=None),
    )

    assert sample_uploads == []


def test_create_submission_with_upload_rejects_missing_sample_file_before_upload(
    tmp_path: Path, monkeypatch
) -> None:
    archive_path = tmp_path / "dataset.tar.gz"
    archive_path.write_bytes(bytearray(b"dataset-payload"))

    monkeypatch.setattr(
        submissions_module,
        "create_submission_draft",
        lambda submission: pytest.fail(
            "create_submission_with_upload should fail before creating a draft"
        ),
    )
    monkeypatch.setattr(
        submissions_module,
        "upload_dataset_file",
        lambda *args, **kwargs: pytest.fail(
            "create_submission_with_upload should fail before uploading"
        ),
    )

    with pytest.raises(FileNotFoundError, match="Sample file not found"):
        submissions_module.create_submission_with_upload(
            file_path=str(archive_path),
            submission=_build_complete_submission(file_upload_id=None),
            sample_file_path=str(tmp_path / "missing-sample.tar.gz"),
        )


def test_delete_submission_sends_delete_request(monkeypatch) -> None:
    captured_request: dict[str, object] = {}

    def fake_send_api_request(method: str, url: str) -> object:
        captured_request.update({"method": method, "url": url})
        return object()

    monkeypatch.setattr(
        submissions_module, "_get_api_url", lambda: "https://api.example.test"
    )
    monkeypatch.setattr(submissions_module, "_send_api_request", fake_send_api_request)

    submissions_module.delete_submission("submission-id")
    assert captured_request == {
        "method": "DELETE",
        "url": "https://api.example.test/submissions/submission-id",
    }


def _stub_list_request(monkeypatch, payload: dict[str, object]) -> dict[str, object]:
    captured: dict[str, object] = {}

    class FakeResponse:
        def json(self) -> dict[str, object]:
            return payload

    def fake_send_api_request(
        method: str, url: str, params: dict[str, object] | None = None
    ) -> FakeResponse:
        captured.update({"method": method, "url": url, "params": params})
        return FakeResponse()

    monkeypatch.setattr(
        submissions_module, "_get_api_url", lambda: "https://api.example.test"
    )
    monkeypatch.setattr(submissions_module, "_send_api_request", fake_send_api_request)
    return captured


def test_list_submissions_parses_page(monkeypatch) -> None:
    captured = _stub_list_request(
        monkeypatch,
        {
            "items": [
                {
                    "id": "submission-1",
                    "createdBy": "user-1",
                    "name": "CV 22 Greek",
                    "status": "approved",
                    "approvedDatasetId": "dataset-1",
                    "submittedAt": "2026-11-01T10:00:00.000Z",
                    "createdAt": "2026-10-01T10:00:00.000Z",
                    "updatedAt": "2026-11-02T10:00:00.000Z",
                },
                {
                    "id": "submission-2",
                    "createdBy": "user-1",
                    "name": "Draft",
                    "status": "draft",
                    "approvedDatasetId": None,
                    "submittedAt": None,
                    "createdAt": "2026-10-01T10:00:00.000Z",
                    "updatedAt": "2026-10-01T10:00:00.000Z",
                },
            ],
            "total": 7,
        },
    )

    page = submissions_module.list_submissions()

    # No arguments: the platform's defaults apply, so no query string is sent.
    assert captured == {
        "method": "GET",
        "url": "https://api.example.test/submissions",
        "params": {},
    }
    assert page.total == 7
    assert len(page) == 2
    assert [s.id for s in page] == ["submission-1", "submission-2"]
    assert page[0].approvedDatasetId == "dataset-1"
    assert page[1].submittedAt is None


def test_list_submissions_sends_paging(monkeypatch) -> None:
    captured = _stub_list_request(monkeypatch, {"items": [], "total": 0})

    page = submissions_module.list_submissions(page_number=3, results_per_page=100)

    assert captured["params"] == {"page": 3, "limit": 100}
    assert len(page) == 0


def test_list_submissions_tolerates_new_fields_and_statuses(monkeypatch) -> None:
    _stub_list_request(
        monkeypatch,
        {
            "items": [{"id": "submission-1", "status": "archived", "extra": 1}],
            "total": 1,
        },
    )

    submission = submissions_module.list_submissions()[0]

    assert submission.status == "archived"
    assert submission.model_extra == {"extra": 1}


@pytest.mark.parametrize(
    "kwargs",
    [
        {"page_number": 0},
        {"results_per_page": 0},
        {"results_per_page": 101},
    ],
)
def test_list_submissions_rejects_out_of_range_paging(monkeypatch, kwargs) -> None:
    def fail(*args, **kwargs):
        raise AssertionError("no request should be sent")

    monkeypatch.setattr(submissions_module, "_send_api_request", fail)

    with pytest.raises(ValueError):
        submissions_module.list_submissions(**kwargs)
