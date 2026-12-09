from __future__ import annotations

from pathlib import Path
from typing import Any

from datacollective.api_utils import _get_api_url, _send_api_request
from datacollective.logging_utils import (
    _enable_logging,
    get_logger,
)
from datacollective.models import (
    DRAFT_FIELDS,
    SUBMIT_FIELDS,
    UPDATE_FIELDS,
    DatasetSubmission,
    SubmissionList,
    _ensure_submission_model,
    _payload_for_fields,
)
from datacollective.upload import upload_dataset_file, upload_sample_file
from datacollective.upload_utils import (
    DEFAULT_MAX_WORKERS,
    DEFAULT_PART_SIZE,
    _resolve_upload_state,
)

logger = get_logger(__name__)

# The platform caps `GET /submissions` at 100 per page and defaults to 50.
MAX_SUBMISSIONS_PAGE_SIZE = 100


def list_submissions(
    *,
    page_number: int | None = None,
    results_per_page: int | None = None,
) -> SubmissionList:
    """
    List the dataset submissions of your organization, most recently updated first.

    Requires an API key (`MDC_API_KEY`) of a user with a verified email address;
    the organization is the one that user belongs to. Deleted and retracted
    submissions are left out. Results are paginated: use `page_number` together
    with the returned `total` to walk through all of them.

    Args:
        page_number: 1-based page number. Defaults to the first page.
        results_per_page: Results per page, between 1 and 100. The platform defaults to 50.

    Returns:
        A SubmissionList with the `items` on the requested page and the `total`
        number of submissions across all pages.

    Raises:
        ValueError: If an argument is out of range.
        AuthenticationError: If the API key is missing or invalid (401).
        RuntimeError: If rate limit is exceeded (429).
        requests.HTTPError: For other non-2xx responses.
        pydantic.ValidationError: If the API response does not match the expected shape.
    """
    if page_number is not None and page_number < 1:
        raise ValueError(
            f"`page_number` must be a positive (1-based) integer, got {page_number}"
        )
    if results_per_page is not None and not (
        1 <= results_per_page <= MAX_SUBMISSIONS_PAGE_SIZE
    ):
        raise ValueError(
            f"`results_per_page` must be between 1 and {MAX_SUBMISSIONS_PAGE_SIZE}, got {results_per_page}"
        )

    params = {
        key: value
        for key, value in {"page": page_number, "limit": results_per_page}.items()
        if value is not None
    }

    url = f"{_get_api_url()}/submissions"
    resp = _send_api_request("GET", url, params=params)
    return SubmissionList.model_validate(resp.json())


def create_submission_draft(submission: DatasetSubmission) -> dict[str, Any]:
    """
    Create a draft dataset submission.

    Args:
        submission: Dataset submission model containing `name`. In this function
            only the `name` field is sent and every other field will be ignored and
            must be sent instead with `update_submission` before the submission can
            be submitted for review.

    Returns:
        The full API response dict (contains a ``submission`` key with
        the created submission).
    """
    submission = _ensure_submission_model(submission)
    payload = _payload_for_fields(submission, DRAFT_FIELDS)
    if "name" not in payload:
        raise ValueError("`submission` must include `name`")

    url = f"{_get_api_url()}/submissions"
    resp = _send_api_request("POST", url, json_body=payload)
    return dict(resp.json())


def update_submission(
    submission_id: str,
    submission: DatasetSubmission,
) -> dict[str, Any]:
    """
    Update metadata on an existing dataset submission.

    Args:
        submission_id: Dataset submission ID.
        submission: Dataset submission model containing update fields.

    Returns:
        The full API response dict (contains a ``submission`` key).
    """
    submission = _ensure_submission_model(submission)

    payload = _payload_for_fields(submission, UPDATE_FIELDS)
    if not payload:
        raise ValueError("`submission` must include at least one updatable field")

    url = f"{_get_api_url()}/submissions/{submission_id}"
    resp = _send_api_request("PATCH", url, json_body=payload)
    return dict(resp.json())


def submit_submission(
    submission_id: str,
    submission: DatasetSubmission,
) -> dict[str, Any]:
    """
    Submit a dataset submission for review.

    Args:
        submission_id: Dataset submission ID.
        submission: Dataset submission model with `agreeToSubmit=True`.

    Returns:
        The full API response dict (contains a ``submission`` key with
        the submission whose status should be ``"submitted"``).
    """
    submission = _ensure_submission_model(submission)

    if submission.agreeToSubmit is not True:
        raise ValueError("`agreeToSubmit` must be True to submit a dataset")

    payload = _payload_for_fields(submission, SUBMIT_FIELDS)
    url = f"{_get_api_url()}/submissions/{submission_id}"
    resp = _send_api_request("POST", url, json_body=payload)
    return dict(resp.json())


def create_submission_with_upload(
    file_path: str,
    submission: DatasetSubmission,
    state_path: str | None = None,
    enable_logging: bool = False,
    part_size: int = DEFAULT_PART_SIZE,
    sample_file_path: str | None = None,
    sample_state_path: str | None = None,
    max_workers: int = DEFAULT_MAX_WORKERS,
) -> dict[str, Any]:
    """
    Single point function to create a submission, update metadata, upload a file, and submit for review.
    Allows for resuming an upload if interrupted by persisting state to a file.

    Args:
        file_path: Path to dataset archive.
        submission: Dataset submission model with metadata fields.
        state_path: Optional path to persist upload state.
        enable_logging: Whether to enable detailed logging during the process.
        part_size: Multipart part size in bytes. Ignored when resuming an existing upload,
            which keeps the part size recorded in its state file.
        sample_file_path: Optional path to a sample archive to upload alongside the
            dataset archive. A sample file is not required to submit a dataset.
        sample_state_path: Optional path to persist the sample upload state.
        max_workers: Number of parts uploaded concurrently, for both the dataset
            archive and the sample file. Use 1 to upload parts sequentially.
    """
    _enable_logging(enable_logging)

    submission = _ensure_submission_model(submission)

    # Fail fast on a missing sample file, before uploading the dataset archive
    if sample_file_path and not Path(sample_file_path).exists():
        raise FileNotFoundError(f"Sample file not found: `{sample_file_path}`")

    state_file, existing_upload_state = _resolve_upload_state(file_path, state_path)

    if existing_upload_state:
        submission_id = existing_upload_state.submissionId
        logger.info(
            f"Found existing upload state at `{state_file}`. Resuming submission {submission_id}."
        )
    else:
        logger.info(f"Creating submission draft for '{submission.name}'...")

        draft = create_submission_draft(submission)

        submission_payload = draft.get("submission")
        draft_id = (
            submission_payload.get("id")
            if isinstance(submission_payload, dict)
            else None
        )
        if not draft_id:
            raise RuntimeError("Draft creation did not return a submission id")
        submission_id = str(draft_id)

        logger.info(f"Draft created. Submission ID: {submission_id}")

    logger.info("Updating submission metadata...")

    update_submission(submission_id, submission)

    upload_dataset_file(
        file_path=file_path,
        submission_id=submission_id,
        state_path=state_path,
        enable_logging=enable_logging,
        part_size=part_size,
        max_workers=max_workers,
    )

    if sample_file_path:
        logger.info("Uploading sample file...")
        upload_sample_file(
            file_path=sample_file_path,
            submission_id=submission_id,
            state_path=sample_state_path,
            enable_logging=enable_logging,
            part_size=part_size,
            max_workers=max_workers,
        )

    # The uploaded file is linked to the submission automatically when the
    # multipart upload completes (the upload was started with `submissionId`).
    # Completeness of the submission is validated by the platform on submit.
    logger.info("Submitting dataset for review...")

    response = submit_submission(submission_id, submission)

    logger.info("Submission complete!")

    return response


def delete_submission(submission_id: str, enable_logging: bool = False) -> None:
    """
    Delete a dataset submission that has not been published, and every file
    uploaded for it. WARNING: The deletion cannot be undone!

    Args:
        submission_id: Dataset submission ID.
        enable_logging: Whether to enable SDK logging to console and a local log file.

    Raises:
        ValueError: If submission_id is empty.
        FileNotFoundError: If the submission does not exist (404).
        PermissionError: If the submission belongs to another organization or
            has been published (403).
        ResourceRemovedError: If the submission was already deleted (410).
        RuntimeError: If rate limit is exceeded (429).
        requests.HTTPError: For other non-2xx responses.
    """
    if not submission_id or not submission_id.strip():
        raise ValueError("`submission_id` must be a non-empty string")

    _enable_logging(enable_logging)

    url = f"{_get_api_url()}/submissions/{submission_id}"
    logger.info(f"Deleting submission {submission_id}...")
    try:
        # 204 No Content: there is no body to return.
        _send_api_request("DELETE", url)
    except Exception as exc:
        logger.error(f"Failed to delete submission {submission_id}: {exc}")
        raise
    logger.info(f"Submission {submission_id} deleted.")
