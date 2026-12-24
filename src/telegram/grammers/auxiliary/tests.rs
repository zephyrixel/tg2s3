use super::*;
use crate::config::Config;
use grammers_client::{SenderPool, tl};
use grammers_mtproto::transport::Error::BadStatus;
use grammers_session::storages::MemorySession;

fn client() -> Client {
    // The dropped runner makes every invocation fail locally.
    Client::new(SenderPool::new(Arc::new(MemorySession::default()), 1).handle)
}

fn rpc(code: i32, name: &str) -> InvocationError {
    InvocationError::Rpc(
        tl::types::RpcError {
            error_code: code,
            error_message: name.into(),
        }
        .into(),
    )
}

#[test]
fn large_limits_grow_with_demand_and_reuse_idle_clients() {
    let mut state = State::new(client());
    let now = Instant::now();
    let mut assigned = Vec::new();
    for _ in 0..64 {
        let selected = state.select();
        assigned.push(selected);
        if state.slots[selected].active > 1
            && let Some(slot) = state.start_login(24, now)
        {
            state.finish_login(slot, Ok(client()), now).unwrap();
        }
    }
    assert_eq!(state.ready(), 25);
    assert!(state.slots.iter().all(|s| (2..=3).contains(&s.active)));
    for i in assigned {
        state.slots[i].active -= 1;
    }
    let mut used = std::collections::HashSet::new();
    for _ in 0..25 {
        let i = state.select();
        used.insert(i);
        state.slots[i].active -= 1;
    }
    assert_eq!(used.len(), 25);
}

#[test]
fn grows_one_login_at_a_time_and_honors_the_entire_flood_wait() {
    let mut state = State::new(client());
    let now = Instant::now();
    state.select();
    assert_eq!(state.start_login(usize::MAX, now), None);
    state.select();
    assert_eq!(state.start_login(usize::MAX, now), Some(1));
    state.select();
    assert_eq!(state.start_login(usize::MAX, now), None);
    let flood = super::super::login::login_error(rpc(420, "FLOOD_WAIT_2750"));
    assert!(state.finish_login(1, Err(flood), now).is_err());
    assert_eq!(state.start_login(4, now + Duration::from_secs(2749)), None);
    assert_eq!(state.ready(), 1);
    let retry = now + Duration::from_secs(2750);
    assert_eq!(state.start_login(4, retry), Some(1));
    state.finish_login(1, Ok(client()), retry).unwrap();
    assert_eq!(state.start_login(1, retry), None);
    assert_eq!(state.ready(), 2);
}

#[tokio::test]
async fn balances_ready_sessions_and_releases_on_cancel_and_failure() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let config = Config::parse("telegram.bot_token='1:test'\n[telegram.grammers]\napi_id=1\napi_hash='test'\nauxiliary_sessions=1", dir.path())?.telegram;
    let pool = AuxiliaryPool::new(
        &config,
        1,
        client(),
        Login::new(&config)?,
        Arc::new(Reads::new(BACKOFF, Duration::ZERO)),
    );
    {
        let mut state = pool.state.lock().unwrap();
        state.slots.push(Slot {
            client: Some(client()),
            active: 0,
            retry_at: Instant::now(),
        });
    }
    let primary = pool.checkout();
    let other = pool.checkout();
    assert_eq!((primary.index, other.index), (0, 1));
    drop(other);
    assert_eq!(pool.checkout().index, 1);
    drop(primary);
    assert_eq!(pool.checkout().index, 0);
    let request = tl::functions::upload::SaveFilePart {
        file_id: 1,
        file_part: 0,
        bytes: vec![0],
    };
    assert!(matches!(
        pool.invoke(&request).await,
        Err(InvocationError::Dropped(_))
    ));
    let mut state = pool.state.lock().unwrap();
    assert_eq!(state.ready(), 1);
    assert!(state.slots.iter().all(|s| s.active == 0));
    assert_eq!(state.start_login(1, Instant::now()), None);
    assert_eq!(state.start_login(1, Instant::now() + BACKOFF), Some(1));
    Ok(())
}

#[test]
fn only_connection_failures_can_switch_sessions() {
    for error in [
        rpc(401, "AUTH_KEY_UNREGISTERED"),
        rpc(406, "AUTH_KEY_DUPLICATED"),
        InvocationError::Dropped("closed"),
    ] {
        assert!(session_failure(&error));
    }
    for error in [
        rpc(420, "FLOOD_WAIT_30"),
        rpc(400, "FILE_REFERENCE_EXPIRED"),
        rpc(303, "FILE_MIGRATE_2"),
        InvocationError::Transport(BadStatus { status: 429 }),
    ] {
        assert!(!session_failure(&error));
    }
}
