use super::{InFlight, block_size};
use anyhow::Result;

#[test]
fn calculates_non_empty_block_sizes() -> Result<()> {
    assert_eq!(block_size(8, 0, 20)?, 8);
    assert_eq!(block_size(8, 8, 20)?, 8);
    assert_eq!(block_size(8, 16, 20)?, 4);
    assert!(block_size(0, 0, 20).is_err());
    assert!(block_size(8, 20, 20).is_err());
    Ok(())
}

#[tokio::test]
async fn failed_send_interrupts_stalled_input() -> Result<()> {
    let mut uploads = InFlight::default();
    uploads
        .tasks
        .spawn(async { anyhow::bail!("backend rejected upload") });
    let stalled = std::future::pending::<Result<()>>();
    let result =
        tokio::time::timeout(std::time::Duration::from_secs(1), uploads.during(stalled)).await?;
    assert_eq!(result.unwrap_err().to_string(), "backend rejected upload");
    Ok(())
}
