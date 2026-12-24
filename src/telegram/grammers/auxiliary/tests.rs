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
            && let Some(slot) = state.login_slot(24, now)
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
fn honors_the_entire_login_flood_wait() {
    let mut state = State::new(client());
    let now = Instant::now();
    state.select();
    assert_eq!(state.login_slot(usize::MAX, now), None);
    state.select();
    assert_eq!(state.login_slot(usize::MAX, now), Some(1));
    state.select();
    let flood = super::super::login::login_error(rpc(420, "FLOOD_WAIT_2750"));
    assert!(state.finish_login(1, Err(flood), now).is_err());
    assert_eq!(state.login_slot(4, now + Duration::from_secs(2749)), None);
    assert_eq!(state.ready(), 1);
    let retry = now + Duration::from_secs(2750);
    assert_eq!(state.login_slot(4, retry), Some(1));
    state.finish_login(1, Ok(client()), retry).unwrap();
    assert_eq!(state.login_slot(1, retry), None);
    assert_eq!(state.ready(), 2);
}

fn pool(dir: &std::path::Path) -> Arc<AuxiliaryPool> {
    let config = Config::parse(
        r#"
        telegram.bot_token = '1:test'
        [telegram.grammers]
        api_id = 1
        api_hash = 'test'
        auxiliary_sessions = 1
        max_flood_wait_secs = 0
    "#,
        dir,
    )
    .unwrap()
    .telegram;
    AuxiliaryPool::new(
        &config,
        1,
        client(),
        Login::new(&config).unwrap(),
        Arc::new(Reads::new(BACKOFF, Duration::ZERO)),
    )
}

#[tokio::test]
async fn login_429_leaves_file_reads_available() -> anyhow::Result<()> {
    use grammers_session::Session;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir()?;
    let pool = pool(dir.path());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let session = super::super::SqlxSession::open(pool.dir.join("1.sqlite3")).await?;
    let mut option = session.dc_option(pool.home)?.unwrap();
    option.ipv4 =
        std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, listener.local_addr()?.port());
    option.auth_key = Some([1; 256]);
    session.set_home_dc_id(pool.home).await?;
    session.set_dc_option(&option).await?;
    drop(session);

    let _primary = pool.checkout();
    let _second = pool.checkout();
    let job = pool.state.lock().unwrap().opening.take().unwrap();
    timeout(Duration::from_secs(5), async {
        let (mut socket, _) = listener.accept().await?;
        let len = socket.read_i32_le().await?;
        socket.read_exact(&mut vec![0; len as usize - 4]).await?;
        socket.write_i32_le(-429).await?;
        job.await?;
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert!(pool.state.lock().unwrap().login_after > Instant::now());
    assert!(!pool.reads.cooling());
    assert_eq!(pool.checkout().index, 0);
    Ok(())
}

#[tokio::test]
async fn only_one_login_runs_and_dropping_the_pool_cancels_it() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let pool = pool(dir.path());
    // No await until shutdown, so the task cannot open a file or dial Telegram.
    let pending: Vec<_> = (0..8).map(|_| pool.checkout()).collect();
    let job = {
        let mut state = pool.state.lock().unwrap();
        assert_eq!(state.login_slot(1, Instant::now()), None);
        state.opening.as_ref().unwrap().abort_handle()
    };
    drop(pending);
    drop(pool);
    tokio::task::yield_now().await;
    assert!(job.is_finished());
    assert_eq!(dir.path().read_dir()?.count(), 0);
    Ok(())
}

#[tokio::test]
async fn balances_ready_sessions_and_releases_on_cancel_and_failure() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let pool = pool(dir.path());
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
    assert_eq!(state.login_slot(1, Instant::now()), None);
    assert_eq!(state.login_slot(1, Instant::now() + BACKOFF), Some(1));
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

#[tokio::test]
async fn a_hung_auxiliary_read_falls_back_but_cancellation_does_not_evict() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let mut pool = pool(dir.path());
    Arc::get_mut(&mut pool).unwrap().timeout = Duration::from_millis(100);
    // Keep the auxiliary runner alive without polling it. The primary's
    // runner is dropped, so a fallback can be identified without networking.
    let sender = SenderPool::new(Arc::new(MemorySession::default()), 1);
    {
        let mut state = pool.state.lock().unwrap();
        state.slots.push(Slot {
            client: Some(Client::new(sender.handle)),
            active: 0,
            retry_at: Instant::now(),
        });
        state.next = 1;
    }
    let request = tl::functions::upload::GetFile {
        precise: true,
        cdn_supported: false,
        location: tl::types::InputDocumentFileLocation {
            id: 1,
            access_hash: 2,
            file_reference: vec![],
            thumb_size: String::new(),
        }
        .into(),
        offset: 0,
        limit: 1024,
    };
    {
        let mut call = std::pin::pin!(pool.invoke(&request));
        assert!(futures_util::poll!(&mut call).is_pending());
    }
    assert_eq!(pool.state.lock().unwrap().ready(), 2);
    pool.state.lock().unwrap().next = 1;
    let result = timeout(Duration::from_secs(1), pool.invoke(&request)).await?;
    assert!(matches!(result, Err(InvocationError::Dropped(_))));
    let state = pool.state.lock().unwrap();
    assert_eq!(state.ready(), 1);
    assert!(state.slots.iter().all(|s| s.active == 0));
    assert!(state.slots[1].retry_at > Instant::now());
    Ok(())
}
