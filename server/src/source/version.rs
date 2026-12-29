//! The cluster's Kafka version. librdkafka does not expose it, so this sends one ApiVersions (v3) request and
//! reads the finalized `metadata.version` feature. Plaintext listeners only; ZooKeeper clusters do not report it.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(2);

/// Tries each `host:port` in the bootstrap list.
pub fn fetch(bootstrap: &str) -> Option<String> {
    bootstrap.split(',').find_map(|address| ask(address.trim()))
}

fn ask(address: &str) -> Option<String> {
    let address = address.rsplit("://").next()?;
    let mut stream = address.to_socket_addrs().ok()?.find_map(|a| TcpStream::connect_timeout(&a, TIMEOUT).ok())?;
    stream.set_read_timeout(Some(TIMEOUT)).ok()?;
    stream.set_write_timeout(Some(TIMEOUT)).ok()?;

    // Header: api key 18, version 3, correlation id 1, client id, no tags. Body: software name and version, no tags.
    let mut request = vec![0, 18, 0, 3, 0, 0, 0, 1, 0, 9];
    request.extend_from_slice(b"kafka-mat\0\x0akafka-mat\x021\0");
    stream.write_all(&(request.len() as i32).to_be_bytes()).ok()?;
    stream.write_all(&request).ok()?;

    let mut size = [0; 4];
    stream.read_exact(&mut size).ok()?;
    let size = usize::try_from(i32::from_be_bytes(size)).ok().filter(|n| *n <= 1 << 20)?;
    let mut response = vec![0; size];
    stream.read_exact(&mut response).ok()?;
    metadata_level(&response).map(name)
}

fn take<'a>(b: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (head, tail) = b.split_at_checked(n)?;
    *b = tail;
    Some(head)
}

fn varint(b: &mut &[u8]) -> Option<usize> {
    let mut out = 0;
    for shift in (0..35).step_by(7) {
        let byte = take(b, 1)?[0];
        out |= usize::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Some(out);
        }
    }
    None
}

fn skip_tags(b: &mut &[u8]) -> Option<()> {
    for _ in 0..varint(b)? {
        varint(b)?;
        let len = varint(b)?;
        take(b, len)?;
    }
    Some(())
}

fn metadata_level(mut b: &[u8]) -> Option<i16> {
    // Correlation id, then the error code.
    take(&mut b, 4)?;
    if take(&mut b, 2)? != [0, 0] {
        return None;
    }
    for _ in 0..varint(&mut b)?.checked_sub(1)? {
        take(&mut b, 6)?;
        skip_tags(&mut b)?;
    }
    take(&mut b, 4)?; // throttle time
    for _ in 0..varint(&mut b)? {
        let tag = varint(&mut b)?;
        let len = varint(&mut b)?;
        let mut value = take(&mut b, len)?;
        // Tag 2 is the list of finalized features.
        if tag != 2 {
            continue;
        }
        for _ in 0..varint(&mut value)?.checked_sub(1)? {
            let len = varint(&mut value)?.checked_sub(1)?;
            let feature = take(&mut value, len)?;
            let level = i16::from_be_bytes(take(&mut value, 2)?.try_into().ok()?);
            take(&mut value, 2)?; // minimum level
            skip_tags(&mut value)?;
            if feature == b"metadata.version" {
                return Some(level);
            }
        }
    }
    None
}

/// Release that introduced a `metadata.version` level, from Kafka's `MetadataVersion`.
fn name(level: i16) -> String {
    let release = match level {
        7 => "3.3",
        8 => "3.4",
        9..=11 => "3.5",
        12..=14 => "3.6",
        15..=19 => "3.7",
        20 => "3.8",
        21 => "3.9",
        22..=25 => "4.0",
        26..=27 => "4.1",
        28..=29 => "4.2",
        30 => "4.3",
        31.. => "newer than 4.3",
        _ => "older than 3.3",
    };
    release.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_metadata_version_from_a_response() {
        let mut r = vec![0, 0, 0, 1, 0, 0]; // correlation id, no error
        r.extend([2, 0, 18, 0, 0, 0, 3, 0]); // one api key
        r.extend([0, 0, 0, 0]); // throttle time
        r.extend([1, 2, 23, 2, 17]); // one tag: finalized features, one entry
        r.extend(b"metadata.version");
        r.extend([0, 30, 0, 30, 0]);
        assert_eq!(metadata_level(&r).map(name).as_deref(), Some("4.3"));
        assert_eq!(metadata_level(&r[..r.len() - 6]), None);
    }
}
