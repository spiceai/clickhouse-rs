use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use crate::{
    errors::Result,
    pool::{Connecting, Pool},
    ClientHandle,
};

/// Future that resolves to a `ClientHandle`.
pub struct GetHandle {
    pool: Pool,
    pub(in crate::pool) connecting: Option<Connecting>,
}

impl GetHandle {
    pub(crate) fn new(pool: &Pool) -> Self {
        Self {
            pool: pool.clone(),
            connecting: None,
        }
    }
}

impl Future for GetHandle {
    type Output = Result<ClientHandle>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        this.pool.poll(&mut this.connecting, cx)
    }
}
