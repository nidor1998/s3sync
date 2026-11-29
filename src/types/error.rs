use anyhow::Error;
use thiserror::Error;

#[derive(Error, Debug, PartialEq)]
pub enum S3syncError {
    #[error("an object references a current/parent directory.")]
    DirectoryTraversalError,
    #[error("cancelled")]
    Cancelled,
    #[error("an error occurred while downloading an object")]
    DownloadForceRetryableError,
    #[error(
        "the source object was modified after it was listed. it will be synced on the next run."
    )]
    SourceObjectModified,
}

/// Returns true when the source object was modified after it was listed.
///
/// A retry compares the object with the same listing, so it cannot succeed.
pub fn is_source_object_modified_error(e: &Error) -> bool {
    matches!(
        e.downcast_ref::<S3syncError>(),
        Some(S3syncError::SourceObjectModified)
    )
}

pub fn is_cancelled_error(e: &Error) -> bool {
    if let Some(err) = e.downcast_ref::<S3syncError>() {
        return *err == S3syncError::Cancelled;
    }

    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;
    #[test]
    fn is_cancelled_error_test() {
        assert!(is_cancelled_error(&anyhow!(S3syncError::Cancelled)));
        assert!(!is_cancelled_error(&anyhow!(
            S3syncError::DirectoryTraversalError
        )));
    }

    #[test]
    fn is_source_object_modified_error_test() {
        assert!(is_source_object_modified_error(&anyhow!(
            S3syncError::SourceObjectModified
        )));
        assert!(!is_source_object_modified_error(&anyhow!(
            S3syncError::DownloadForceRetryableError
        )));
        assert!(!is_source_object_modified_error(&anyhow!("other error")));
    }
}
