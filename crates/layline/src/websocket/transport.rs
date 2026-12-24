//! The TCP socket under the WebSocket. It can be timestamped at the Linux kernel receive point and
//! at the moment the read returns to userspace, or just run as a plain transport.

use std::io;
use std::mem::size_of;
use std::num::NonZeroU64;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, Interest, ReadBuf};
use tokio::net::TcpStream;

use crate::time::get_current_timestamp_nanoseconds;

/// The two timestamps of the most recent socket read: the kernel's software receive time and when
/// `recvmsg` returned the bytes to this process.
#[derive(Default)]
pub(crate) struct TransportTimes {
    kernel_receive_time_nanoseconds: AtomicU64,
    user_space_receive_time_nanoseconds: AtomicU64,
}

impl TransportTimes {
    fn record(
        &self,
        kernel_receive_time_nanoseconds: NonZeroU64,
        user_space_receive_time_nanoseconds: NonZeroU64,
    ) {
        self.kernel_receive_time_nanoseconds
            .store(kernel_receive_time_nanoseconds.get(), Ordering::Release);
        self.user_space_receive_time_nanoseconds
            .store(user_space_receive_time_nanoseconds.get(), Ordering::Release);
    }

    /// The timestamps of the read that supplied the message just decoded.
    pub(crate) fn latest(&self) -> (NonZeroU64, NonZeroU64) {
        let kernel_receive_time_nanoseconds = NonZeroU64::new(
            self.kernel_receive_time_nanoseconds.load(Ordering::Acquire),
        )
        .expect("a WebSocket message follows a socket read with a kernel receive timestamp");
        let user_space_receive_time_nanoseconds = NonZeroU64::new(
            self.user_space_receive_time_nanoseconds
                .load(Ordering::Acquire),
        )
        .expect("a WebSocket message follows a socket read");
        (
            kernel_receive_time_nanoseconds,
            user_space_receive_time_nanoseconds,
        )
    }
}

/// A TCP stream whose every successful read records the kernel receive timestamp and the userspace
/// read time for the bytes it returned.
// AI TODO: 这里也乱的一团屎, 既然我们已经决定了, 这个TimestampedTcpStream就是要有timestamps的, 那么就不应该存在receive timestamps这种东西, 删掉它, 让读取方决定是否要读取times
pub(crate) struct TimestampedTcpStream {
    inner: TcpStream,
    times: Arc<TransportTimes>,
    receive_timestamps: bool,
}

impl TimestampedTcpStream {
    /// Enables software receive timestamps on the socket; reads from this stream then always carry
    /// one. Linux is the only supported runtime, so failure to enable them is a bug.
    pub(crate) fn new(inner: TcpStream, times: Arc<TransportTimes>) -> io::Result<Self> {
        enable_software_receive_timestamps(&inner)?;
        Ok(Self {
            inner,
            times,
            receive_timestamps: true,
        })
    }

    /// A plain TCP stream that records the userspace read time for both fields. Strategy private
    /// streams do not measure receive latency, so they do not enable kernel timestamping.
    pub(crate) fn without_receive_timestamps(inner: TcpStream, times: Arc<TransportTimes>) -> Self {
        Self {
            inner,
            times,
            receive_timestamps: false,
        }
    }
}

impl AsyncRead for TimestampedTcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        // AI TODO: 这个if可以完全删掉了. 如果TimestampedTcpStream就应该永远读取时间, 而且, 你这个伪造的方式也太蠢了, 直接吧kernel和user space read统一设置成现在, 你有想过这会在下游产生多少隐蔽的bug吗?
        if !this.receive_timestamps {
            let filled_before = buf.filled().len();
            let result = Pin::new(&mut this.inner).poll_read(cx, buf);
            if let Poll::Ready(Ok(())) = &result
                && buf.filled().len() > filled_before
            {
                let now = get_current_timestamp_nanoseconds();
                this.times.record(now, now);
            }
            return result;
        }
        loop {
            match this.inner.poll_read_ready(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => return Poll::Pending,
            }
            match this.inner.try_io(Interest::READABLE, || {
                recv_with_timestamp(&this.inner, &this.times, buf)
            }) {
                Ok(()) => return Poll::Ready(Ok(())),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }
}

impl AsyncWrite for TimestampedTcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// One `recvmsg`: the bytes go into `buf`, and the control messages hold the kernel receive time.
fn recv_with_timestamp(
    stream: &TcpStream,
    times: &TransportTimes,
    buf: &mut ReadBuf<'_>,
) -> io::Result<()> {
    // The bytes `recvmsg` writes are initialized by the kernel; avoid zeroing the whole read buffer
    // first, which on the hot path would be a 128 KiB memset per socket read.
    let unfilled = unsafe { buf.unfilled_mut() };
    let mut iovec = libc::iovec {
        iov_base: unfilled.as_mut_ptr().cast(),
        iov_len: unfilled.len(),
    };
    let mut control = ControlBuffer::default();
    let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
    message.msg_iov = &mut iovec;
    message.msg_iovlen = 1;
    message.msg_control = control.bytes.as_mut_ptr().cast();
    message.msg_controllen = control.bytes.len();

    let received = loop {
        let result = unsafe { libc::recvmsg(stream.as_raw_fd(), &mut message, 0) };
        if result >= 0 {
            break result as usize;
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(error);
    };
    if received == 0 {
        return Ok(());
    }
    let user_space_receive_time_nanoseconds = get_current_timestamp_nanoseconds();
    let kernel_receive_time_nanoseconds = software_receive_timestamp(
        &control.bytes[..message.msg_controllen],
    )
    .expect("SO_TIMESTAMPING reports a software receive timestamp for every received packet");
    times.record(
        kernel_receive_time_nanoseconds,
        user_space_receive_time_nanoseconds,
    );
    unsafe { buf.assume_init(received) };
    buf.advance(received);
    Ok(())
}

#[repr(C, align(8))]
struct ControlBuffer {
    bytes: [u8; 256],
}

impl Default for ControlBuffer {
    fn default() -> Self {
        Self { bytes: [0; 256] }
    }
}

/// The software receive timestamp (`SCM_TIMESTAMPING`, `ts[0]`) in a `recvmsg` control buffer.
fn software_receive_timestamp(control: &[u8]) -> Option<NonZeroU64> {
    let header_length = align_up(size_of::<libc::cmsghdr>());
    let mut offset = 0;
    while offset + size_of::<libc::cmsghdr>() <= control.len() {
        let header =
            unsafe { ptr::read_unaligned(control.as_ptr().add(offset).cast::<libc::cmsghdr>()) };
        let cmsg_length = header.cmsg_len;
        if cmsg_length < size_of::<libc::cmsghdr>() || cmsg_length > control.len() - offset {
            break;
        }
        if header.cmsg_level == libc::SOL_SOCKET
            && header.cmsg_type == libc::SCM_TIMESTAMPING
            && cmsg_length >= header_length + size_of::<[libc::timespec; 3]>()
        {
            let timestamps = unsafe {
                ptr::read_unaligned(
                    control
                        .as_ptr()
                        .add(offset + header_length)
                        .cast::<[libc::timespec; 3]>(),
                )
            };
            let seconds = i128::from(timestamps[0].tv_sec);
            let nanoseconds = i128::from(timestamps[0].tv_nsec);
            let total_nanoseconds = seconds
                .checked_mul(1_000_000_000)
                .and_then(|value| value.checked_add(nanoseconds));
            if let Some(total_nanoseconds) = total_nanoseconds
                && let Ok(total_nanoseconds) = u64::try_from(total_nanoseconds)
                && let Some(total_nanoseconds) = NonZeroU64::new(total_nanoseconds)
            {
                return Some(total_nanoseconds);
            }
        }
        offset += align_up(cmsg_length);
    }
    None
}

fn align_up(length: usize) -> usize {
    let alignment = size_of::<usize>();
    (length + alignment - 1) & !(alignment - 1)
}

fn enable_software_receive_timestamps(stream: &TcpStream) -> io::Result<()> {
    let flags =
        (libc::SOF_TIMESTAMPING_RX_SOFTWARE | libc::SOF_TIMESTAMPING_SOFTWARE) as libc::c_int;
    let result = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_TIMESTAMPING,
            (&flags as *const libc::c_int).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn the_kernel_timestamp_precedes_a_delayed_read() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binding a local port is expected to not fail");
        let address = listener
            .local_addr()
            .expect("a bound listener has an address");
        let (client, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
        let client = client.expect("connecting is expected to not fail");
        let (mut server, _) = accepted.expect("the listener is expected to accept");
        let times = Arc::new(TransportTimes::default());
        let mut stream = TimestampedTcpStream::new(client, Arc::clone(&times))
            .expect("Linux enables software receive timestamps");

        server
            .write_all(b"x")
            .await
            .expect("writing is expected to not fail");
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut byte = [0_u8; 1];
        stream
            .read_exact(&mut byte)
            .await
            .expect("reading is expected to not fail");

        let (kernel_receive_time_nanoseconds, user_space_receive_time_nanoseconds) = times.latest();
        assert!(kernel_receive_time_nanoseconds < user_space_receive_time_nanoseconds);
    }

    #[tokio::test]
    async fn a_zero_capacity_read_returns_without_waiting_for_data() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binding a local port is expected to not fail");
        let address = listener
            .local_addr()
            .expect("a bound listener has an address");
        let (client, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
        let client = client.expect("connecting is expected to not fail");
        let _accepted = accepted.expect("the listener is expected to accept");
        let mut stream = TimestampedTcpStream::new(client, Arc::new(TransportTimes::default()))
            .expect("Linux enables software receive timestamps");
        let mut buffer = [];
        let mut read_buf = ReadBuf::new(&mut buffer);

        tokio::time::timeout(
            Duration::from_millis(50),
            poll_fn(|cx| Pin::new(&mut stream).poll_read(cx, &mut read_buf)),
        )
        .await
        .expect("a zero-capacity read must not wait for data")
        .expect("a zero-capacity read is expected to succeed");
        assert!(read_buf.filled().is_empty());
    }
}
