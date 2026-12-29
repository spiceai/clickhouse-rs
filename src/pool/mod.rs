use std::{
    fmt, mem,
    sync::atomic::{self, Ordering},
    sync::Arc,
    task::{Context, Poll, Waker},
};

use futures_util::future::BoxFuture;
use log::{error, warn};

use crate::{
    errors::Result,
    types::{IntoOptions, OptionsSource},
    Client, ClientHandle,
};

pub use self::futures::GetHandle;
use futures_util::FutureExt;
use url::Url;

mod futures;

pub(crate) struct Inner {
    idle: crossbeam::queue::ArrayQueue<ClientHandle>,
    tasks: crossbeam::queue::SegQueue<Waker>,
    ongoing: atomic::AtomicUsize,
    connecting: atomic::AtomicUsize,
    hosts: Vec<Url>,
    connections_num: atomic::AtomicUsize,
}

impl Inner {
    pub(crate) fn release_conn(&self) {
        self.ongoing.fetch_sub(1, Ordering::AcqRel);
        self.wake_tasks();
    }

    fn wake_tasks(&self) {
        // A woken task that finds nothing free registers again, and must not be woken again here.
        for _ in 0..self.tasks.len() {
            if let Some(task) = self.tasks.pop() {
                task.wake()
            }
        }
    }

    fn conn_count(&self) -> usize {
        self.connecting.load(Ordering::Acquire) + self.established()
    }

    fn established(&self) -> usize {
        self.idle.len() + self.ongoing.load(Ordering::Acquire)
    }
}

/// A connection attempt, which counts against the pool's maximum until it is dropped. It belongs
/// to the one `GetHandle` that waits for it, so its result always reaches a task that is waiting.
pub(crate) struct Connecting {
    future: BoxFuture<'static, Result<ClientHandle>>,
    inner: Arc<Inner>,
}

impl Drop for Connecting {
    fn drop(&mut self) {
        self.inner.connecting.fetch_sub(1, Ordering::AcqRel);
        self.inner.wake_tasks();
    }
}

#[derive(Clone)]
pub(crate) enum PoolBinding {
    None,
    Attached(Pool),
    Detached(Pool),
}

impl From<PoolBinding> for Option<Pool> {
    fn from(binding: PoolBinding) -> Self {
        match binding {
            PoolBinding::None => None,
            PoolBinding::Attached(pool) | PoolBinding::Detached(pool) => Some(pool),
        }
    }
}

impl PoolBinding {
    pub(crate) fn take(&mut self) -> Self {
        mem::replace(self, PoolBinding::None)
    }

    fn return_conn(self, client: ClientHandle) {
        if let Some(mut pool) = self.into() {
            Pool::return_conn(&mut pool, client);
        }
    }

    pub(crate) fn is_attached(&self) -> bool {
        matches!(self, PoolBinding::Attached(_))
    }

    pub(crate) fn is_some(&self) -> bool {
        !matches!(self, PoolBinding::None)
    }

    pub(crate) fn attach(&mut self) {
        match self.take() {
            PoolBinding::Detached(pool) => *self = PoolBinding::Attached(pool),
            _ => unreachable!(),
        }
    }

    pub(crate) fn detach(&mut self) {
        match self.take() {
            PoolBinding::Attached(pool) => *self = PoolBinding::Detached(pool),
            _ => unreachable!(),
        }
    }
}

/// Asynchronous pool of Clickhouse connections.
#[derive(Clone)]
pub struct Pool {
    options: OptionsSource,
    pub(crate) inner: Arc<Inner>,
    min: usize,
    max: usize,
}

#[derive(Debug)]
struct PoolInfo {
    connecting: usize,
    idle_len: usize,
    tasks_len: usize,
    ongoing: usize,
}

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let info = self.info();
        f.debug_struct("Pool")
            .field("min", &self.min)
            .field("max", &self.max)
            .field("new connections count", &info.connecting)
            .field("idle connections count", &info.idle_len)
            .field("tasks count", &info.tasks_len)
            .field("ongoing connections count", &info.ongoing)
            .finish()
    }
}

impl Pool {
    /// Constructs a new Pool.
    pub fn new<O>(options: O) -> Self
    where
        O: IntoOptions,
    {
        let options_src = options.into_options_src();

        let mut min = 5;
        let mut max = 10;
        let mut hosts = vec![];

        match options_src.get() {
            Ok(opt) => {
                min = opt.pool_min;
                max = opt.pool_max;
                hosts.push(opt.addr.clone());
                hosts.extend(opt.alt_hosts.iter().cloned());
            }
            Err(err) => error!("{}", err),
        }

        for host in &hosts {
            if host.port() == Some(8123) {
                warn!(
                    "The attempt to establish a connection through the text protocol. clickhouse-rs is for using the binary protocol."
                );
                break;
            }
        }

        let inner = Arc::new(Inner {
            idle: crossbeam::queue::ArrayQueue::new(max),
            tasks: crossbeam::queue::SegQueue::new(),
            ongoing: atomic::AtomicUsize::new(0),
            connecting: atomic::AtomicUsize::new(0),
            connections_num: atomic::AtomicUsize::new(0),
            hosts,
        });

        Self {
            options: options_src,
            inner,
            min,
            max,
        }
    }

    fn info(&self) -> PoolInfo {
        PoolInfo {
            connecting: self.inner.connecting.load(Ordering::Acquire),
            idle_len: self.inner.idle.len(),
            tasks_len: self.inner.tasks.len(),
            ongoing: self.inner.ongoing.load(Ordering::Acquire),
        }
    }

    /// Returns future that resolves to `ClientHandle`.
    pub fn get_handle(&self) -> GetHandle {
        GetHandle::new(self)
    }

    fn poll(
        &mut self,
        connecting: &mut Option<Connecting>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ClientHandle>> {
        loop {
            if let Some(client) = self.take_idle() {
                *connecting = None;
                return Poll::Ready(Ok(client));
            }
            if connecting.is_none() {
                *connecting = self.connect();
            }

            self.inner.tasks.push(cx.waker().clone());
            // What became free before the waker was in place woke nobody.
            if !self.inner.idle.is_empty() {
                continue;
            }
            match connecting {
                Some(attempt) => {
                    let result = std::task::ready!(attempt.future.poll_unpin(cx));
                    let result = result.map(|client| self.check_out(client));
                    *connecting = None;
                    return Poll::Ready(result);
                }
                None if self.inner.conn_count() < self.max => {}
                None => return Poll::Pending,
            }
        }
    }

    /// Starts a connection attempt, unless the pool is at its maximum.
    fn connect(&self) -> Option<Connecting> {
        self.inner
            .connecting
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |connecting| {
                (connecting + self.inner.established() < self.max).then_some(connecting + 1)
            })
            .ok()?;
        Some(Connecting {
            future: self.new_connection(),
            inner: self.inner.clone(),
        })
    }

    fn new_connection(&self) -> BoxFuture<'static, Result<ClientHandle>> {
        let source = self.options.clone();
        let pool = Some(self.clone());
        Box::pin(async move { Client::open(source, pool).await })
    }

    /// The connection counts as in use before it stops counting as idle, so that no other task
    /// sees room for one more in between.
    fn take_idle(&self) -> Option<ClientHandle> {
        if self.inner.idle.is_empty() {
            return None;
        }
        self.inner.ongoing.fetch_add(1, Ordering::AcqRel);
        let client = self.inner.idle.pop();
        if client.is_none() {
            self.inner.release_conn();
        }
        client.map(|client| self.attach(client))
    }

    fn check_out(&self, client: ClientHandle) -> ClientHandle {
        self.inner.ongoing.fetch_add(1, Ordering::AcqRel);
        self.attach(client)
    }

    fn attach(&self, mut client: ClientHandle) -> ClientHandle {
        client.pool = PoolBinding::Attached(self.clone());
        client.set_inside(false);
        client
    }

    fn return_conn(&mut self, mut client: ClientHandle) {
        let min = self.min;

        let is_attached = client.pool.is_attached();
        client.pool = PoolBinding::None;
        client.set_inside(true);

        if self.inner.idle.len() < min && is_attached && client.inner.is_some() {
            let _ = self.inner.idle.push(client);
        }
        self.inner.release_conn();
    }

    pub(crate) fn get_addr(&self) -> &Url {
        let n = self.inner.hosts.len();
        let index = self.inner.connections_num.fetch_add(1, Ordering::SeqCst);
        &self.inner.hosts[index % n]
    }
}

impl Drop for ClientHandle {
    fn drop(&mut self) {
        if let (pool, Some(inner)) = (self.pool.take(), self.inner.take()) {
            if !pool.is_some() {
                return;
            }

            let context = self.context.clone();
            let client = Self {
                inner: Some(inner),
                pool: pool.clone(),
                context,
            };
            pool.return_conn(client);
        }
    }
}

#[cfg(feature = "tokio_io")]
#[cfg(test)]
mod test {
    use std::{
        str::FromStr,
        time::{Duration, Instant},
    };

    use futures_util::future;

    use crate::{errors::Result, test_misc::DATABASE_URL, Block, Options};

    use super::{Client, Pool};
    use crate::types::IntoOptions;
    use url::Url;

    #[tokio::test]
    async fn test_connect() -> Result<()> {
        let options = Options::from_str(DATABASE_URL.as_str()).unwrap();
        let pool = Pool::new(options);
        {
            let mut c = pool.get_handle().await?;
            c.ping().await?;
        }

        let info = pool.info();
        assert_eq!(info.ongoing, 0);
        assert_eq!(info.idle_len, 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_detach() -> Result<()> {
        async fn done(pool: Pool) -> Result<()> {
            let p = pool.clone();
            let mut c = p.get_handle().await?;
            c.ping().await?;
            c.pool.detach();
            Ok(())
        }

        let pool = Pool::new(DATABASE_URL.as_str());
        done(pool.clone()).await?;
        assert_eq!(pool.info().idle_len, 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_many_connection() -> Result<()> {
        let options = Options::from_str(DATABASE_URL.as_str())
            .unwrap()
            .pool_min(6)
            .pool_max(12);
        let pool = Pool::new(options);

        async fn exec_query(pool: &Pool) -> Result<u32> {
            let mut c = pool.get_handle().await?;
            let block = c.query("SELECT toUInt32(1), sleep(1)").fetch_all().await?;

            let value: u32 = block.get(0, 0)?;
            Ok(value)
        }

        let expected = 22_u32;

        let start = Instant::now();

        let mut requests = Vec::new();
        for _ in 0..expected as usize {
            requests.push(exec_query(&pool))
        }

        let xs = future::join_all(requests).await;
        let mut actual: u32 = 0;

        for x in xs {
            actual += x?;
        }
        assert_eq!(actual, expected);

        let spent = start.elapsed();

        assert!(spent >= Duration::from_millis(2000));
        assert!(spent < Duration::from_millis(2500));

        assert_eq!(pool.info().idle_len, 6);
        Ok(())
    }

    #[tokio::test]
    async fn test_wrong_insert() -> Result<()> {
        let pool = Pool::new(DATABASE_URL.as_str());
        {
            let block = Block::new();
            let mut c = pool.get_handle().await?;
            c.insert("unexisting", block).await.unwrap_err();
        }
        let info = pool.info();
        assert_eq!(info.ongoing, 0);
        assert_eq!(info.tasks_len, 0);
        assert_eq!(info.idle_len, 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_wrong_execute() -> Result<()> {
        let pool = Pool::new(DATABASE_URL.as_str());
        {
            let mut c = pool.get_handle().await?;
            c.execute("DROP TABLE unexisting").await.unwrap_err();
        }
        let info = pool.info();
        assert_eq!(info.ongoing, 0);
        assert_eq!(info.tasks_len, 0);
        assert_eq!(info.idle_len, 0);
        Ok(())
    }

    #[test]
    fn test_get_addr() {
        let options =
            Options::from_str("tcp://host1:9000?alt_hosts=host2:9000,host3:9000").unwrap();
        let pool = Pool::new(options);

        assert_eq!(pool.get_addr(), &Url::from_str("tcp://host1:9000").unwrap());
        assert_eq!(pool.get_addr(), &Url::from_str("tcp://host2:9000").unwrap());
        assert_eq!(pool.get_addr(), &Url::from_str("tcp://host3:9000").unwrap());
        assert_eq!(pool.get_addr(), &Url::from_str("tcp://host1:9000").unwrap())
    }

    /// Accepts every connection. Answers its hello when `hello` is true, and nothing otherwise.
    async fn server(hello: bool) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buffer = [0_u8; 4096];
                    if hello && socket.read(&mut buffer).await.unwrap() > 0 {
                        // Hello, a server named "s", version 1.1, revision 1.
                        socket.write_all(&[0, 1, b's', 1, 1, 1]).await.unwrap();
                    }
                    while socket.read(&mut buffer).await.is_ok_and(|n| n > 0) {}
                });
            }
        });
        format!("tcp://127.0.0.1:{port}?connection_timeout=300ms")
    }

    /// Waits for `count` handles, each in a task of its own, as queries do.
    async fn wait_in_tasks(pool: &Pool, count: usize) -> Vec<Result<()>> {
        let waiters: Vec<_> = (0..count)
            .map(|_| tokio::spawn(pool.get_handle()))
            .collect();
        let results = tokio::time::timeout(Duration::from_secs(5), future::join_all(waiters))
            .await
            .expect("every waiter finishes");
        results.into_iter().map(|r| r.unwrap().map(drop)).collect()
    }

    #[tokio::test]
    async fn every_waiter_learns_that_the_server_does_not_answer() {
        let pool = Pool::new(server(false).await);
        let start = Instant::now();
        assert!(wait_in_tasks(&pool, 8).await.iter().all(|r| r.is_err()));
        // They try at the same time, not one after the other.
        assert!(start.elapsed() < Duration::from_millis(900));
        assert_eq!(pool.inner.conn_count(), 0);
    }

    #[tokio::test]
    async fn waiters_over_the_maximum_get_their_turn_after_a_failure() {
        let pool = Pool::new(format!("{}&pool_min=1&pool_max=2", server(false).await));
        assert!(wait_in_tasks(&pool, 5).await.iter().all(|r| r.is_err()));
        assert_eq!(pool.inner.conn_count(), 0);
    }

    #[tokio::test]
    async fn a_waiter_that_gives_up_does_not_hold_back_the_others() {
        for hello in [false, true] {
            let pool = Pool::new(format!("{}&pool_min=1&pool_max=1", server(hello).await));
            // Both wait before the server can answer, and the later one gives up.
            let first = tokio::spawn(pool.get_handle());
            let second = tokio::spawn(pool.get_handle());
            tokio::task::yield_now().await;
            second.abort();
            let handle = tokio::time::timeout(Duration::from_secs(5), first)
                .await
                .expect("the waiter finishes")
                .unwrap();
            assert_eq!(handle.is_ok(), hello);
            drop(handle);
            assert_eq!(pool.info().ongoing, 0);
        }
    }

    #[tokio::test]
    async fn a_waiter_takes_a_returned_connection_while_its_own_stalls() {
        let pool = Pool::new(format!("{}&pool_min=1&pool_max=2", server(true).await));
        let held = pool.get_handle().await.unwrap();
        // The second host accepts the connection and never answers.
        let silent = server(false).await;
        let mut stalled = pool.get_handle();
        let options = Options::from_str(&silent).unwrap().into_options_src();
        stalled.connecting = pool.connect().map(|mut attempt| {
            attempt.future = Box::pin(Client::open(options, None));
            attempt
        });
        let waiter = tokio::spawn(stalled);
        tokio::task::yield_now().await;
        drop(held);
        let handle = waiter.await.unwrap();
        assert!(handle.is_ok());
        let info = pool.info();
        assert_eq!((info.ongoing, info.connecting), (1, 0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn waiters_share_no_more_connections_than_the_maximum() {
        let pool = Pool::new(format!("{}&pool_min=1&pool_max=2", server(true).await));
        let open = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let waiters = future::join_all((0..32).map(|_| {
            let (pool, open) = (pool.clone(), open.clone());
            tokio::spawn(async move {
                for _ in 0..50 {
                    let handle = pool.get_handle().await.unwrap();
                    let now = open.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    assert!(now <= 2, "{now} connections are in use");
                    tokio::task::yield_now().await;
                    open.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                    drop(handle);
                }
            })
        }));
        let results = tokio::time::timeout(Duration::from_secs(20), waiters)
            .await
            .expect("every waiter finishes");
        assert!(results.iter().all(|r| r.is_ok()));
        let info = pool.info();
        assert_eq!((info.ongoing, info.connecting), (0, 0));
        assert!(info.idle_len <= 1);
    }
}
