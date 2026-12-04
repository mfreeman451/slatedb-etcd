//! Map `longshore` worker errors and HTTP statuses to `object_store::Error`.

use std::collections::HashMap;

use longshore::http::client::Error as HttpError;
use longshore::store::report::{Answer, Cause, End, Report};
use slatedb::object_store::path::Path;
use slatedb::object_store::{Error, Result as StoreResult};

use super::worker::{EraseFailure, ExactResponse, WorkerError};
use super::STORE_NAME;

pub(super) fn generic_error(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Generic {
        store: STORE_NAME,
        source: source.into(),
    }
}

pub(super) fn map_worker_error(path: &str, error: WorkerError) -> Error {
    match error {
        WorkerError::Status { status: 404, code } => Error::NotFound {
            path: path.to_owned(),
            source: format!("HTTP 404 ({code:?})").into(),
        },
        WorkerError::Status { status: 401, code } => Error::Unauthenticated {
            path: path.to_owned(),
            source: format!("HTTP 401 ({code:?})").into(),
        },
        WorkerError::Status { status: 403, code } => Error::PermissionDenied {
            path: path.to_owned(),
            source: format!("HTTP 403 ({code:?})").into(),
        },
        WorkerError::Status { status: 304, code } => Error::NotModified {
            path: path.to_owned(),
            source: format!("HTTP 304 ({code:?})").into(),
        },
        WorkerError::Status { status: 412, code } => Error::Precondition {
            path: path.to_owned(),
            source: format!("precondition failed ({code:?})").into(),
        },
        other => generic_error(other),
    }
}

pub(super) fn map_conditional_worker_error(
    path: &str,
    is_create: bool,
    error: WorkerError,
) -> Error {
    match (is_create, &error) {
        (true, WorkerError::Status { status: 412, .. }) => Error::AlreadyExists {
            path: path.to_owned(),
            source: Box::new(error),
        },
        _ => map_worker_error(path, error),
    }
}

pub(super) fn is_body_too_large(report: &Report) -> bool {
    matches!(
        report.end(),
        End::Unknown(Cause::Transport(HttpError::BodyTooLarge))
            | End::NotSent(Cause::Transport(HttpError::BodyTooLarge))
    )
}

pub(super) fn map_exact_status(path: &str, status: u16, is_create: bool) -> Error {
    match status {
        304 => Error::NotModified {
            path: path.to_owned(),
            source: "HTTP 304 Not Modified".into(),
        },
        404 => Error::NotFound {
            path: path.to_owned(),
            source: "HTTP 404 Not Found".into(),
        },
        401 => Error::Unauthenticated {
            path: path.to_owned(),
            source: "HTTP 401 Unauthorized".into(),
        },
        403 => Error::PermissionDenied {
            path: path.to_owned(),
            source: "HTTP 403 Forbidden".into(),
        },
        412 => {
            let source: Box<dyn std::error::Error + Send + Sync> =
                "HTTP 412 precondition failed".into();
            if is_create {
                Error::AlreadyExists {
                    path: path.to_owned(),
                    source,
                }
            } else {
                Error::Precondition {
                    path: path.to_owned(),
                    source,
                }
            }
        }
        status => generic_error(format!("S3 store returned HTTP {status} for {path}")),
    }
}

pub(super) fn check_exact_answer(
    path: &str,
    response: &ExactResponse,
    is_create: bool,
) -> StoreResult<Answer> {
    match response.report.end() {
        End::Answered(answer) => match answer.status() {
            200..=299 => Ok(answer),
            status => Err(map_exact_status(path, status, is_create)),
        },
        End::NotSent(cause) => Err(generic_error(format!(
            "S3 request for {path} was not sent: {cause:?}"
        ))),
        End::Unknown(cause) => Err(generic_error(format!(
            "S3 request for {path} ended without an answer: {cause:?}"
        ))),
    }
}

pub(super) fn map_erase_results(
    valid: Vec<(usize, Path)>,
    failures: Vec<EraseFailure>,
    results: &mut [Option<StoreResult<Path>>],
) {
    let failed: HashMap<String, String> = failures
        .into_iter()
        .map(|failure| (failure.key, failure.code))
        .collect();
    for (slot, path) in valid {
        let res = match failed.get(path.as_ref()) {
            Some(code) => Err(generic_error(format!("failed to delete {path}: {code}"))),
            None => Ok(path),
        };
        results[slot] = Some(res);
    }
}
