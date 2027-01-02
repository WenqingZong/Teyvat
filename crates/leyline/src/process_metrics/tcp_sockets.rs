//! Bytes received and sent on each TCP socket of this process, read directly from each open
//! socket file descriptor via `getsockopt(IPPROTO_TCP, TCP_INFO)`.
//!
//! Unlike netlink `sock_diag` (which dumps the entire kernel TCP hash table across the network
//! namespace), querying only this process's own socket FDs is O(open sockets), needs no netlink
//! socket or buffer allocation, and returns in tens of microseconds.

#[cfg(target_os = "linux")]
use std::mem::{offset_of, size_of, zeroed};

/// Cumulative counters of one socket, in bytes and `u64` as the kernel keeps them: a long-lived
/// connection passes 4 GiB within hours. Only the rates derived from them leave the process.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TcpByteCount {
    pub received_bytes: u64,
    /// Bytes the peer acknowledged, so retransmissions are not counted twice. The kernel counts
    /// acknowledged sequence numbers, so the SYN and the FIN add one each.
    pub sent_bytes: u64,
}

/// Reads `tcpi_bytes_received` and `tcpi_bytes_acked` directly from `fd` via `TCP_INFO`.
/// Returns `None` for non-TCP sockets (UDP, Unix domain, netlink), closed FDs, or kernels whose
/// `tcp_info` struct stops before those fields.
#[cfg(target_os = "linux")]
pub(super) fn read_tcp_byte_count(fd: i32) -> Option<TcpByteCount> {
    let mut info = unsafe { zeroed::<libc::tcp_info>() };
    let mut length = size_of::<libc::tcp_info>() as libc::socklen_t;
    let result = unsafe {
        libc::getsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            (&mut info as *mut libc::tcp_info).cast(),
            &mut length,
        )
    };
    if result != 0 {
        return None;
    }
    let min_length = (offset_of!(libc::tcp_info, tcpi_bytes_received) + size_of::<u64>())
        .max(offset_of!(libc::tcp_info, tcpi_bytes_acked) + size_of::<u64>());
    if (length as usize) < min_length {
        return None;
    }
    Some(TcpByteCount {
        received_bytes: info.tcpi_bytes_received,
        sent_bytes: info.tcpi_bytes_acked,
    })
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream, UdpSocket};
    use std::os::fd::AsRawFd;
    use std::time::{Duration, Instant};

    use super::read_tcp_byte_count;

    const PAYLOAD_LENGTH: usize = 5000;
    const TIMING_ITERATIONS: u32 = 1_000;
    const MAXIMUM_AVERAGE_READ_DURATION: Duration = Duration::from_micros(100);

    /// Sends bytes over a loopback connection and reads them directly from both socket FDs.
    #[test]
    fn loopback_connection_counts_bytes_on_both_ends() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("binding a loopback port works");
        let mut client =
            TcpStream::connect(listener.local_addr().expect("the listener has an address"))
                .expect("connecting to the listener works");
        let (mut server, _) = listener.accept().expect("the listener accepts");
        client
            .write_all(&[1; PAYLOAD_LENGTH])
            .expect("writing to the connection works");
        let mut received = vec![0; PAYLOAD_LENGTH];
        server
            .read_exact(&mut received)
            .expect("reading from the connection works");
        // The reply carries the server's ack of the whole payload, so the client counts it as sent
        // once the reply arrives, whatever the delayed ack timer would do.
        server.write_all(&[2]).expect("replying works");
        client
            .read_exact(&mut [0])
            .expect("reading the reply works");

        let client_count =
            read_tcp_byte_count(client.as_raw_fd()).expect("client socket reports TCP_INFO");
        let server_count =
            read_tcp_byte_count(server.as_raw_fd()).expect("server socket reports TCP_INFO");
        assert_eq!(PAYLOAD_LENGTH as u64, server_count.received_bytes);
        let syn_sequence_number = 1;
        assert_eq!(
            PAYLOAD_LENGTH as u64 + syn_sequence_number,
            client_count.sent_bytes
        );
    }

    #[test]
    fn non_tcp_sockets_return_none() {
        let udp = UdpSocket::bind("127.0.0.1:0").expect("binding a UDP socket works");
        assert_eq!(None, read_tcp_byte_count(udp.as_raw_fd()));
    }

    #[test]
    fn reading_tcp_info_through_loopback_averages_under_100_microseconds() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("binding a loopback port works");
        let client =
            TcpStream::connect(listener.local_addr().expect("the listener has an address"))
                .expect("connecting to the listener works");
        let _server = listener.accept().expect("the listener accepts");
        let start = Instant::now();
        for _ in 0..TIMING_ITERATIONS {
            read_tcp_byte_count(client.as_raw_fd()).expect("client socket reports TCP_INFO");
        }
        let average_read_duration = start.elapsed() / TIMING_ITERATIONS;
        assert!(
            average_read_duration < MAXIMUM_AVERAGE_READ_DURATION,
            "reading TCP_INFO averaged {average_read_duration:?} over {TIMING_ITERATIONS} reads"
        );
    }
}
