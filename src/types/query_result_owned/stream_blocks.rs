use std::{
    io::ErrorKind,
    pin::Pin,
    task::{self, Poll},
};

use futures_core::Stream;
use futures_util::StreamExt;

use crate::{
    errors::{DriverError, Error, Result},
    io::transport::PacketStream,
    types::{Block, Packet},
    ClientHandle,
};

pub(crate) struct BlockStreamOwned {
    client: ClientHandle,
    inner: PacketStream,
    state: BlockStreamState,
    block_index: usize,
    skip_first_block: bool,
}

#[derive(Clone, Copy)]
pub(crate) enum BlockStreamState {
    /// Currently reading from block packet stream; some further packets may be pending
    Reading,
    /// Completely finished reading from block packet stream; connection is now idle
    Finished,
    /// There was an error reading packet; transport is broken
    Error,
}

impl Drop for BlockStreamOwned {
    fn drop(&mut self) {
        match self.state {
            BlockStreamState::Reading => {
                if !self.client.pool.is_attached() {
                    self.client.pool.attach();
                }

                if let Some(mut transport) = self.inner.take_transport() {
                    transport.inconsistent = true;
                    self.client.inner = Some(transport);
                }
            }
            BlockStreamState::Finished => {}
            BlockStreamState::Error => {
                // drop broken transport; don't return it to pool to prevent pool poisoning
            }
        }
    }
}

impl BlockStreamOwned {
    pub(crate) fn new(
        client: ClientHandle,
        inner: PacketStream,
        skip_first_block: bool,
    ) -> BlockStreamOwned {
        BlockStreamOwned {
            client,
            inner,
            state: BlockStreamState::Reading,
            block_index: 0,
            skip_first_block,
        }
    }
}

impl Stream for BlockStreamOwned {
    type Item = Result<Block>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match self.state {
                BlockStreamState::Reading => {}
                // An error is reported once, when it happens.
                BlockStreamState::Finished | BlockStreamState::Error => return Poll::Ready(None),
            };

            let packet = match self.inner.poll_next_unpin(cx) {
                Poll::Ready(Some(Err(err))) => {
                    self.state = BlockStreamState::Error;
                    return Poll::Ready(Some(Err(err.into())));
                }
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    self.state = BlockStreamState::Error;
                    return Poll::Ready(Some(Err(Error::Io(std::io::Error::from(
                        ErrorKind::UnexpectedEof,
                    )))));
                }
                Poll::Ready(Some(Ok(packet))) => packet,
            };

            match packet {
                Packet::Eof(inner) => {
                    self.client.inner = Some(inner);
                    if !self.client.pool.is_attached() {
                        self.client.pool.attach();
                    }
                    self.state = BlockStreamState::Finished;
                }
                Packet::ProfileInfo(_) | Packet::Progress(_) => {}
                Packet::Exception(exception) => {
                    self.state = BlockStreamState::Finished;
                    return Poll::Ready(Some(Err(Error::Server(exception))));
                }
                Packet::Block(block) => {
                    self.block_index += 1;
                    if (self.block_index > 1 || !self.skip_first_block) && !block.is_empty() {
                        return Poll::Ready(Some(Ok(block)));
                    }
                }
                _ => {
                    self.state = BlockStreamState::Error;
                    return Poll::Ready(Some(Err(Error::Driver(DriverError::UnexpectedPacket))));
                }
            }
        }
    }
}

#[cfg(all(test, feature = "tokio_io"))]
mod test {
    use std::io::{Read, Write};
    use std::net::TcpListener;

    use crate::{binary::Encoder, Options, Pool};
    use futures_util::StreamExt;

    /// A `Data` packet of one block with one row of one column.
    fn data_packet(type_name: &str, value: &[u8]) -> Vec<u8> {
        let mut packet = Encoder::new();
        packet.uvarint(1);
        packet.string("");
        // Block info, one column, one row.
        packet.write_bytes(&[1, 0, 2, 0xff, 0xff, 0xff, 0xff, 0, 1, 1]);
        packet.string("c");
        packet.string(type_name);
        packet.write_bytes(value);
        packet.get_buffer()
    }

    /// Gives each connection in turn one of `answers`, as the answer to its queries.
    fn serve(answers: Vec<Vec<u8>>) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for answer in answers {
                let (mut socket, _) = listener.accept().unwrap();
                std::thread::spawn(move || {
                    let mut request = [0; 4096];
                    while socket.read(&mut request).unwrap() > 0 {
                        let reply = match request[0] {
                            // Hello, with a one-letter name, a version and a revision.
                            0 => vec![0, 1, b'm', 1, 1, 1],
                            1 => answer.clone(),
                            // Ping.
                            4 => vec![4],
                            // A cancelled query ends the connection.
                            _ => return,
                        };
                        socket.write_all(&reply).unwrap();
                    }
                });
            }
        });
        port
    }

    #[tokio::test]
    async fn a_result_that_cannot_be_read_does_not_break_the_next_query() {
        for owned in [true, false] {
            let mut good = data_packet("UInt8", &[42]);
            good.push(5);
            let port = serve(vec![data_packet("Unreadable", &[]), good]);
            let options: Options = format!("tcp://127.0.0.1:{port}?compression=none&send_retries=1&retry_timeout=10ms")
                .parse()
                .unwrap();
            let pool = Pool::new(options);

            let mut handle = pool.get_handle().await.unwrap();
            let error = if owned {
                let mut blocks = handle.query_owned("SELECT c").stream_blocks();
                let result = blocks.next().await.unwrap().map(|_| ());
                assert!(blocks.next().await.is_none(), "the error is reported once");
                result
            } else {
                let query = handle.query("SELECT c");
                let mut blocks = query.stream_blocks();
                let result = blocks.next().await.unwrap().map(|_| ());
                assert!(blocks.next().await.is_none(), "the error is reported once");
                result
            }
            .unwrap_err();
            assert!(error.to_string().contains("Unreadable"), "{error}");

            let mut handle = pool.get_handle().await.unwrap();
            let block = handle.query("SELECT c").fetch_all().await.unwrap();
            assert_eq!(block.get::<u8, _>(0, "c").unwrap(), 42, "owned={owned}");
        }
    }
}
