use std::sync::atomic::{AtomicBool, Ordering};

use tokio::task::JoinHandle;
use tokio::{select, signal};
use tracing::{debug, error, warn};

use s3sync::types::token::PipelineCancellationToken;

static CTRL_C_RECEIVED: AtomicBool = AtomicBool::new(false);

/// Serializes tests that depend on the process-wide Ctrl-C state.
///
/// `CTRL_C_RECEIVED` is global, and a real SIGINT is delivered to every
/// `signal::ctrl_c()` listener in the process. A test that raises SIGINT or
/// sets the flag would otherwise make a concurrently running `cli::run()`
/// observe it and call `std::process::exit(130)`, killing the whole test
/// binary. Every such test must hold this lock for its whole duration.
#[cfg(test)]
pub(super) static TEST_CTRL_C_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub fn is_ctrl_c_received() -> bool {
    CTRL_C_RECEIVED.load(Ordering::SeqCst)
}

pub fn spawn_ctrl_c_handler(cancellation_token: PipelineCancellationToken) -> JoinHandle<()> {
    tokio::spawn(async move {
        select! {
            _ = cancellation_token.cancelled() => {
                debug!("cancellation_token canceled.")
            }
            result = signal::ctrl_c() => {
                match result {
                    Ok(()) => {
                        warn!("ctrl-c received, shutting down.");
                        CTRL_C_RECEIVED.store(true, Ordering::SeqCst);
                        cancellation_token.cancel();
                    }
                    Err(e) => {
                        error!("failed to listen for ctrl-c signal: {e}");
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use s3sync::types::token;

    use super::*;

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn ctrl_c_handler_handles_sigint() {
        const WAITING_TIME_MILLIS_FOR_ASYNC_CTRL_C_HANDLER_START: u64 = 100;

        init_dummy_tracing_subscriber();

        let _lock = TEST_CTRL_C_LOCK.lock().await;
        CTRL_C_RECEIVED.store(false, Ordering::SeqCst);

        let cancellation_token = token::create_pipeline_cancellation_token();

        let join_handle = spawn_ctrl_c_handler(cancellation_token.clone());
        tokio::time::sleep(std::time::Duration::from_millis(
            WAITING_TIME_MILLIS_FOR_ASYNC_CTRL_C_HANDLER_START,
        ))
        .await;

        assert!(!is_ctrl_c_received());

        kill_sigint_to_self();

        join_handle.await.unwrap();

        assert!(cancellation_token.is_cancelled());
        assert!(is_ctrl_c_received());

        CTRL_C_RECEIVED.store(false, Ordering::SeqCst);
    }

    #[tokio::test]
    async fn ctrl_c_handler_handles_cancellation_token() {
        init_dummy_tracing_subscriber();

        let _lock = TEST_CTRL_C_LOCK.lock().await;
        CTRL_C_RECEIVED.store(false, Ordering::SeqCst);

        let cancellation_token = token::create_pipeline_cancellation_token();

        let join_handle = spawn_ctrl_c_handler(cancellation_token.clone());
        cancellation_token.cancel();

        join_handle.await.unwrap();

        assert!(cancellation_token.is_cancelled());
        assert!(!is_ctrl_c_received());
    }

    #[tokio::test]
    async fn is_ctrl_c_received_reflects_flag_state() {
        init_dummy_tracing_subscriber();

        let _lock = TEST_CTRL_C_LOCK.lock().await;

        CTRL_C_RECEIVED.store(false, Ordering::SeqCst);
        assert!(!is_ctrl_c_received());

        CTRL_C_RECEIVED.store(true, Ordering::SeqCst);
        assert!(is_ctrl_c_received());

        CTRL_C_RECEIVED.store(false, Ordering::SeqCst);
    }

    #[cfg(target_family = "unix")]
    fn kill_sigint_to_self() {
        nix::sys::signal::kill(nix::unistd::Pid::this(), nix::sys::signal::Signal::SIGINT).unwrap();
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("dummy=trace")
            .try_init();
    }
}
