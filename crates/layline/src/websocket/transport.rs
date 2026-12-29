//! The TCP socket under the WebSocket. Every read records when the Linux kernel received the
//! last `skb` delivered by that `recvmsg` call (`SO_TIMESTAMPING`) and when `recvmsg` returned to
//! userspace; readers that do not need the timestamps ignore them.

use std::io::{Error as IoError, ErrorKind, Result as IoResult};
use std::mem::{size_of, zeroed};
use std::num::NonZeroU64;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, Interest, ReadBuf};
use tokio::net::TcpStream;
use tracing::warn;

use crate::time::{
    NANOSECONDS_PER_SECOND, get_current_timestamp_nanoseconds, get_monotonic_timestamp_nanoseconds,
};

/// Timestamps captured on the most recent successful `recvmsg` on a [`TimestampedTcpStream`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadTimestamps {
    /// Wall-clock (`CLOCK_REALTIME`) software receive timestamp from `SO_TIMESTAMPING` (`ts[0]`),
    /// used only to compare against a venue's Unix-epoch `exchange_time_nanoseconds`.
    pub kernel_receive_wall_time_nanoseconds: NonZeroU64,
    /// Monotonic (`CLOCK_MONOTONIC`) kernel receive timestamp, anchored at `recvmsg` return.
    pub kernel_receive_time_nanoseconds: NonZeroU64,
    /// Monotonic (`CLOCK_MONOTONIC`) timestamp taken immediately after `recvmsg` returned.
    pub user_space_receive_time_nanoseconds: NonZeroU64,
}

/// A TCP stream whose every successful read records the kernel receive timestamp and the userspace
/// read time for the bytes it returned.
pub struct TimestampedTcpStream {
    inner: TcpStream,
    last_read_option: Option<ReadTimestamps>,
}

impl TimestampedTcpStream {
    /// Enables software receive timestamps on the socket. Linux is the only supported runtime.
    pub fn new(inner: TcpStream) -> IoResult<Self> {
        enable_software_receive_timestamps(&inner)?;
        Ok(Self {
            inner,
            last_read_option: None,
        })
    }

    /// Timestamps of the read that supplied the bytes just decoded.
    pub fn last_read(&self) -> ReadTimestamps {
        self.last_read_option
            .expect("a WebSocket message follows a socket read")
    }
}

impl AsyncRead for TimestampedTcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<IoResult<()>> {
        let this = self.get_mut();
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let TimestampedTcpStream {
            inner,
            last_read_option,
        } = this;
        loop {
            match inner.poll_read_ready(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => return Poll::Pending,
            }
            let stream: &TcpStream = inner;
            match stream.try_io(Interest::READABLE, || {
                recv_with_timestamp(stream, buf, last_read_option)
            }) {
                Ok(()) => return Poll::Ready(Ok(())),
                Err(error) if error.kind() == ErrorKind::WouldBlock => continue,
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }
}

impl AsyncWrite for TimestampedTcpStream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<IoResult<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<IoResult<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<IoResult<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// One `recvmsg`: the bytes go into `buf`, and the control messages hold the kernel receive time.
/// EOF (`received == 0`) leaves `last_read_option` untouched and returns `Ok(())`.
fn recv_with_timestamp(
    stream: &TcpStream,
    buf: &mut ReadBuf<'_>,
    last_read_option: &mut Option<ReadTimestamps>,
) -> IoResult<()> {
    // The bytes `recvmsg` writes are initialized by the kernel; avoid zeroing the whole read buffer
    // first, which on the hot path would be a 128 KiB memset per socket read.
    let unfilled = unsafe { buf.unfilled_mut() };
    let mut iovec = libc::iovec {
        iov_base: unfilled.as_mut_ptr().cast(),
        iov_len: unfilled.len(),
    };
    let mut control = ControlBuffer::default();
    let mut message: libc::msghdr = unsafe { zeroed() };
    message.msg_iov = &mut iovec;
    message.msg_iovlen = 1;
    message.msg_control = control.bytes.as_mut_ptr().cast();
    message.msg_controllen = control.bytes.len();

    let received = loop {
        let result = unsafe { libc::recvmsg(stream.as_raw_fd(), &mut message, 0) };
        if result >= 0 {
            break result as usize;
        }
        let error = IoError::last_os_error();
        if error.kind() == ErrorKind::Interrupted {
            continue;
        }
        return Err(error);
    };
    if received == 0 {
        return Ok(());
    }
    let user_space_receive_time_nanoseconds = get_monotonic_timestamp_nanoseconds();
    let user_space_wall_time_nanoseconds = get_current_timestamp_nanoseconds();
    if (message.msg_flags & libc::MSG_CTRUNC) != 0 {
        warn!(
            "recvmsg control buffer truncated (MSG_CTRUNC); kernel receive timestamp may be missing"
        );
    }
    let (kernel_receive_wall_time_nanoseconds, kernel_receive_time_nanoseconds) =
        anchor_kernel_receive_times(
            software_receive_timestamp(&message),
            user_space_receive_time_nanoseconds,
            user_space_wall_time_nanoseconds,
        );
    unsafe { buf.assume_init(received) };
    buf.advance(received);
    *last_read_option = Some(ReadTimestamps {
        kernel_receive_wall_time_nanoseconds,
        kernel_receive_time_nanoseconds,
        user_space_receive_time_nanoseconds,
    });
    Ok(())
}

/// Anchors the kernel's wall-clock receive time onto the monotonic clock at the `recvmsg` return
/// boundary, or falls back to the userspace receive time when the kernel sent no timestamp.
fn anchor_kernel_receive_times(
    kernel_receive_wall_time_option: Option<NonZeroU64>,
    user_space_receive_time_nanoseconds: NonZeroU64,
    user_space_wall_time_nanoseconds: NonZeroU64,
) -> (NonZeroU64, NonZeroU64) {
    match kernel_receive_wall_time_option {
        Some(kernel_receive_wall_time_nanoseconds) => {
            // `SO_TIMESTAMPING` (`ts[0]`) is always `CLOCK_REALTIME`. Convert the kernel wait span
            // onto `CLOCK_MONOTONIC` so all internal phases use one monotonic clock across
            // processes.
            let kernel_wait_nanoseconds = user_space_wall_time_nanoseconds
                .get()
                .saturating_sub(kernel_receive_wall_time_nanoseconds.get());
            let kernel_monotonic = NonZeroU64::new(
                user_space_receive_time_nanoseconds
                    .get()
                    .saturating_sub(kernel_wait_nanoseconds)
                    .max(1),
            )
            .expect("clamped to at least 1");
            (kernel_receive_wall_time_nanoseconds, kernel_monotonic)
        }
        None => {
            warn!(
                "missing SO_TIMESTAMPING software receive timestamp; using userspace receive time"
            );
            (
                user_space_wall_time_nanoseconds,
                user_space_receive_time_nanoseconds,
            )
        }
    }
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

/// Extracts the software receive timestamp (`SCM_TIMESTAMPING`, `ts[0]`) using POSIX `CMSG_*`
/// macros so alignment and header sizing always match the platform ABI.
fn software_receive_timestamp(message: &libc::msghdr) -> Option<NonZeroU64> {
    let min_length = unsafe { libc::CMSG_LEN(size_of::<[libc::timespec; 3]>() as libc::c_uint) };
    let mut cmsg = unsafe { libc::CMSG_FIRSTHDR(message) };
    while !cmsg.is_null() {
        let header = unsafe { *cmsg };
        if header.cmsg_level == libc::SOL_SOCKET
            && header.cmsg_type == libc::SCM_TIMESTAMPING
            && header.cmsg_len >= min_length as usize
        {
            let timestamps =
                unsafe { ptr::read_unaligned(libc::CMSG_DATA(cmsg).cast::<[libc::timespec; 3]>()) };
            if let Some(total_nanoseconds) = timespec_to_nonzero_nanoseconds(&timestamps[0]) {
                return Some(total_nanoseconds);
            }
        }
        cmsg = unsafe { libc::CMSG_NXTHDR(message, cmsg) };
    }
    None
}

/// Converts a `CLOCK_REALTIME` timespec to nanoseconds with integer arithmetic on the hot path;
/// negative, non-canonical or overflowing values are rejected.
fn timespec_to_nonzero_nanoseconds(timestamp: &libc::timespec) -> Option<NonZeroU64> {
    let seconds = u64::try_from(timestamp.tv_sec).ok()?;
    let nanoseconds = u64::try_from(timestamp.tv_nsec).ok()?;
    if nanoseconds >= NANOSECONDS_PER_SECOND {
        return None;
    }
    seconds
        .checked_mul(NANOSECONDS_PER_SECOND)?
        .checked_add(nanoseconds)
        .and_then(NonZeroU64::new)
}

fn enable_software_receive_timestamps(stream: &TcpStream) -> IoResult<()> {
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
        Err(IoError::last_os_error())
    }
}

/// Best-effort Linux `SO_BUSY_POLL`: tells the kernel to poll the NIC RX queue for up to
/// `microseconds` before parking a pinned worker in `epoll_wait`. Warns and continues if the host
/// lacks kernel support or privileges.
#[cfg(target_os = "linux")]
pub(crate) fn enable_busy_poll(stream: &TcpStream, microseconds: u32) {
    let value = microseconds as libc::c_int;
    let result = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_BUSY_POLL,
            (&value as *const libc::c_int).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if result != 0 {
        let error = io::Error::last_os_error();
        warn!("failed to enable SO_BUSY_POLL={microseconds}µs (continuing without it): {error}");
    }
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn enable_busy_poll(_stream: &TcpStream, _microseconds: u32) {}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::io::ErrorKind;
    use std::mem::{size_of, zeroed};
    use std::ptr;
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    fn control_buffer_with_timestamp(timestamp: libc::timespec) -> ControlBuffer {
        let mut control = ControlBuffer::default();
        let header_length =
            unsafe { libc::CMSG_LEN(size_of::<[libc::timespec; 3]>() as libc::c_uint) } as usize;
        let mut header: libc::cmsghdr = unsafe { zeroed() };
        header.cmsg_len = header_length;
        header.cmsg_level = libc::SOL_SOCKET;
        header.cmsg_type = libc::SCM_TIMESTAMPING;
        let header_pointer = control.bytes.as_mut_ptr().cast::<libc::cmsghdr>();
        unsafe {
            ptr::write_unaligned(header_pointer, header);
            ptr::write_unaligned(
                libc::CMSG_DATA(header_pointer).cast::<[libc::timespec; 3]>(),
                [timestamp, zeroed(), zeroed()],
            );
        }
        control
    }

    fn message_with_control(control: &mut ControlBuffer) -> libc::msghdr {
        let mut message: libc::msghdr = unsafe { zeroed() };
        message.msg_control = control.bytes.as_mut_ptr().cast();
        message.msg_controllen = control.bytes.len();
        message
    }

    #[test]
    fn a_timespec_converts_without_overflowing() {
        let timestamp = libc::timespec {
            tv_sec: 1_700_000_000,
            tv_nsec: 123,
        };
        assert_eq!(
            Some(
                NonZeroU64::new(1_700_000_000_u64 * NANOSECONDS_PER_SECOND + 123,)
                    .expect("the test timestamp is not zero")
            ),
            timespec_to_nonzero_nanoseconds(&timestamp)
        );
        for invalid_timestamp in [
            libc::timespec {
                tv_sec: -1,
                tv_nsec: 0,
            },
            libc::timespec {
                tv_sec: 0,
                tv_nsec: 1_000_000_000,
            },
            libc::timespec {
                tv_sec: i64::MAX,
                tv_nsec: 0,
            },
        ] {
            assert_eq!(None, timespec_to_nonzero_nanoseconds(&invalid_timestamp));
        }
    }

    #[test]
    fn the_kernel_timestamp_is_read_from_scm_timestamping() {
        let timestamp = libc::timespec {
            tv_sec: 1_700_000_000,
            tv_nsec: 123,
        };
        let mut control = control_buffer_with_timestamp(timestamp);
        let message = message_with_control(&mut control);
        assert_eq!(
            timespec_to_nonzero_nanoseconds(&timestamp),
            software_receive_timestamp(&message)
        );
    }

    #[test]
    fn a_missing_or_zero_timestamp_is_rejected() {
        let message: libc::msghdr = unsafe { zeroed() };
        assert_eq!(None, software_receive_timestamp(&message));

        let zero_timestamp = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let mut control = control_buffer_with_timestamp(zero_timestamp);
        let message = message_with_control(&mut control);
        assert_eq!(None, software_receive_timestamp(&message));
    }

    #[test]
    fn a_kernel_timestamp_is_anchored_onto_the_monotonic_clock() {
        let kernel_wall = NonZeroU64::new(1_000).expect("not zero");
        let user_monotonic = NonZeroU64::new(5_000).expect("not zero");
        let user_wall = NonZeroU64::new(1_050).expect("not zero");
        assert_eq!(
            (kernel_wall, NonZeroU64::new(4_950).expect("not zero")),
            anchor_kernel_receive_times(Some(kernel_wall), user_monotonic, user_wall)
        );
    }

    #[test]
    fn a_missing_kernel_timestamp_falls_back_to_the_userspace_receive_time() {
        let user_monotonic = NonZeroU64::new(2_000).expect("not zero");
        let user_wall = NonZeroU64::new(1_000).expect("not zero");
        assert_eq!(
            (user_wall, user_monotonic),
            anchor_kernel_receive_times(None, user_monotonic, user_wall)
        );
    }

    #[tokio::test]
    async fn a_socket_without_timestamping_falls_back_to_userspace_times() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binding a local port is expected to not fail");
        let address = listener
            .local_addr()
            .expect("a bound listener has an address");
        let (client, accepted) = tokio::join!(TcpStream::connect(address), listener.accept());
        let client = client.expect("connecting is expected to not fail");
        let (mut server, _) = accepted.expect("the listener is expected to accept");
        server
            .write_all(b"x")
            .await
            .expect("writing is expected to not fail");
        client
            .readable()
            .await
            .expect("waiting for the socket to become readable is expected to not fail");

        let mut buffer = [0_u8; 1];
        let mut read_buf = ReadBuf::new(&mut buffer);
        let mut last_read_option = None;
        loop {
            match recv_with_timestamp(&client, &mut read_buf, &mut last_read_option) {
                Ok(()) => break,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    client.readable().await.expect(
                        "waiting for the socket to become readable is expected to not fail",
                    );
                }
                Err(error) => panic!("recvmsg failed: {error}"),
            }
        }
        assert_eq!(b"x".as_slice(), read_buf.filled());
        let timestamps = last_read_option.expect("data read records timestamps");
        assert_eq!(
            timestamps.kernel_receive_time_nanoseconds,
            timestamps.user_space_receive_time_nanoseconds
        );
    }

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
        let mut stream =
            TimestampedTcpStream::new(client).expect("Linux enables software receive timestamps");
        // Allow Linux's asynchronous CONFIG_JUMP_LABEL static key for RX software timestamping to
        // flip on before sending the loopback packet.
        tokio::time::sleep(Duration::from_millis(50)).await;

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

        let times = stream.last_read();
        assert!(times.kernel_receive_time_nanoseconds < times.user_space_receive_time_nanoseconds);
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
        let mut stream =
            TimestampedTcpStream::new(client).expect("Linux enables software receive timestamps");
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
