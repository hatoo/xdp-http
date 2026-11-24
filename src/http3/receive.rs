use super::Client;
use anyhow::Result;
use smoltcp::wire::IpEndpoint;
use std::time::Instant;

// Matches the UDP socket's receive storage in main.rs. A datagram cannot
// exceed that storage. One buffer serves all connections on this worker.
const CAPACITY: usize = 65536;

pub(super) struct DatagramReceiver {
    remote: IpEndpoint,
    bytes: Box<[u8]>,
}

impl DatagramReceiver {
    pub(super) fn new(remote: IpEndpoint) -> Self {
        Self {
            remote,
            bytes: vec![0; CAPACITY].into_boxed_slice(),
        }
    }

    fn copy(&mut self, bytes: &[u8]) -> &mut [u8] {
        let out = &mut self.bytes[..bytes.len()];
        out.copy_from_slice(bytes);
        out
    }

    pub(super) fn receive(
        &mut self,
        client: &mut Client,
        bytes: &[u8],
        endpoint: IpEndpoint,
        now: Instant,
    ) -> Result<()> {
        if endpoint == self.remote {
            // smoltcp owns the immutable input; QUIC decrypts this copy in place.
            client.receive(self.copy(bytes), now)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod interop;
