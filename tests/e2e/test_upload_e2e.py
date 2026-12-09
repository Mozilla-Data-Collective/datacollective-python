import math
from datetime import datetime
from pathlib import Path

import pytest

from datacollective.errors import ResourceRemovedError
from datacollective.submissions import (
    create_submission_draft,
    create_submission_with_upload,
    delete_submission,
    list_submissions,
)
from datacollective.upload import upload_dataset_file, upload_sample_file
from tests.e2e.conftest import sample_dataset_submission, skip_if_rate_limited


def test_create_submission_with_upload(
    tmp_path: Path,
    submissions_to_delete: list[str],
    example_dataset_archive_path: Path,
) -> None:
    name = f"python-sdk-e2e-{datetime.now().strftime('%H:%M - %d/%m/%Y')}"
    state_path = tmp_path / "predefined-license-upload-state.json"
    submission = sample_dataset_submission(name=name)

    try:
        response = create_submission_with_upload(
            file_path=str(example_dataset_archive_path),
            submission=submission,
            state_path=str(state_path),
            enable_logging=True,
        )
    except Exception as exc:  # noqa: BLE001
        skip_if_rate_limited(exc)
    else:
        submission_payload = response.get("submission", {})
        if isinstance(submission_payload, dict) and submission_payload.get("id"):
            submissions_to_delete.append(submission_payload["id"])

        assert isinstance(response, dict)
        assert isinstance(submission_payload, dict)
        assert submission_payload.get("id")
        assert submission_payload.get("fileUploadId")
        assert not state_path.exists(), (
            "Upload state should be cleaned up after success"
        )


def test_create_submission_with_upload_including_sample_file(
    tmp_path: Path,
    submissions_to_delete: list[str],
    example_dataset_archive_path: Path,
) -> None:
    name = f"python-sdk-e2e-sample-{datetime.now().strftime('%H:%M - %d/%m/%Y')}"
    state_path = tmp_path / "sample-flow-upload-state.json"
    sample_state_path = tmp_path / "sample-flow-sample-upload-state.json"
    submission = sample_dataset_submission(name=name)

    try:
        response = create_submission_with_upload(
            file_path=str(example_dataset_archive_path),
            submission=submission,
            state_path=str(state_path),
            enable_logging=True,
            # The archive doubles as the sample file for this live test
            sample_file_path=str(example_dataset_archive_path),
            sample_state_path=str(sample_state_path),
        )
    except Exception as exc:  # noqa: BLE001
        skip_if_rate_limited(exc)
    else:
        submission_payload = response.get("submission", {})
        if isinstance(submission_payload, dict) and submission_payload.get("id"):
            submissions_to_delete.append(submission_payload["id"])

        assert isinstance(submission_payload, dict)
        assert submission_payload.get("fileUploadId")
        assert submission_payload.get("sampleFileReferenceId")
        assert not sample_state_path.exists(), (
            "Sample upload state should be cleaned up after success"
        )


def test_upload_sample_file_for_approved_submission(
    tmp_path: Path,
    live_api_env: None,
    example_dataset_archive_path: Path,
    approved_dataset_submission_id: str,
) -> None:
    state_path = tmp_path / "approved-sample-upload-state.json"
    upload_state = None

    try:
        upload_state = upload_sample_file(
            file_path=str(example_dataset_archive_path),
            submission_id=approved_dataset_submission_id,
            state_path=str(state_path),
            show_progress=False,
        )
    except Exception as exc:  # noqa: BLE001
        skip_if_rate_limited(exc)

    assert upload_state is not None
    assert upload_state.isSample is True
    assert upload_state.submissionId == approved_dataset_submission_id
    assert upload_state.fileUploadId
    assert upload_state.checksum
    assert not state_path.exists(), "Upload state should be cleaned up after success"


def test_upload_dataset_file_updates_approved_dataset_version(
    tmp_path: Path,
    live_api_env: None,
    example_dataset_archive_path: Path,
    approved_dataset_submission_id: str,
) -> None:
    state_path = tmp_path / "approved-dataset-version-upload-state.json"
    upload_state = None

    try:
        upload_state = upload_dataset_file(
            file_path=str(example_dataset_archive_path),
            submission_id=approved_dataset_submission_id,
            state_path=str(state_path),
            show_progress=False,
        )
    except Exception as exc:  # noqa: BLE001
        skip_if_rate_limited(exc)

    assert upload_state is not None
    assert upload_state.submissionId == approved_dataset_submission_id
    assert upload_state.fileUploadId
    assert upload_state.filename == example_dataset_archive_path.name
    assert upload_state.parts
    assert upload_state.checksum
    assert not state_path.exists(), "Upload state should be cleaned up after success"


def test_upload_dataset_file_with_non_default_part_size(
    tmp_path: Path,
    live_api_env: None,
    approved_dataset_submission_id: str,
) -> None:
    # The storage backend requires every part except the last to be >= 5 MB,
    # so use a 5 MB part size (different from the 10 MB default) on a file just
    # over that threshold to force a genuine two-part multipart upload.
    part_size = 5 * 1024 * 1024  # 5 MB
    file_size = int(part_size * 1.5)  # 7.5 MB
    file_path = tmp_path / "custom-part-size-dataset.tar.gz"
    file_path.write_bytes(b"\0" * file_size)
    expected_parts = math.ceil(file_path.stat().st_size / part_size)
    assert expected_parts == 2

    state_path = tmp_path / "custom-part-size-upload-state.json"
    upload_state = None
    try:
        upload_state = upload_dataset_file(
            file_path=str(file_path),
            submission_id=approved_dataset_submission_id,
            state_path=str(state_path),
            show_progress=False,
            part_size=part_size,
            max_workers=2,
        )
    except Exception as exc:  # noqa: BLE001
        skip_if_rate_limited(exc)

    assert upload_state is not None
    assert upload_state.partSize == part_size
    assert len(upload_state.parts) == expected_parts
    assert not state_path.exists(), "Upload state should be cleaned up after success"


def test_delete_submission_removes_draft(live_api_env: None) -> None:
    name = f"python-sdk-e2e-delete-{datetime.now().strftime('%H:%M - %d/%m/%Y')}"

    try:
        draft = create_submission_draft(sample_dataset_submission(name=name))
        submission_id = draft["submission"]["id"]
        delete_submission(submission_id)
    except Exception as exc:  # noqa: BLE001
        skip_if_rate_limited(exc)

    with pytest.raises(ResourceRemovedError):
        delete_submission(submission_id)


def test_list_submissions_shows_draft_until_deleted(live_api_env: None) -> None:
    name = f"python-sdk-e2e-list-{datetime.now().strftime('%H:%M - %d/%m/%Y')}"

    try:
        draft = create_submission_draft(sample_dataset_submission(name=name))
        submission_id = draft["submission"]["id"]
        try:
            # Most recently updated first, so the new draft is on the first page
            # even if other runs are creating submissions in the same organization.
            listed = list_submissions(results_per_page=100)
        finally:
            delete_submission(submission_id)
        after_deletion = list_submissions(results_per_page=100)
    except Exception as exc:  # noqa: BLE001
        skip_if_rate_limited(exc)

    listed_by_id = {s.id: s for s in listed}
    assert submission_id in listed_by_id
    created = listed_by_id[submission_id]
    assert created.name == name
    assert created.status == "draft"
    assert created.approvedDatasetId is None

    # A deleted submission is hidden from the listing.
    assert submission_id not in {s.id for s in after_deletion}
