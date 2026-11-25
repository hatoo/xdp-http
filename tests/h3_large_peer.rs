//! Quinn checks the diagnostic peer without the application's QUIC/H3 parser.
//! This is a narrow static-QPACK HTTP/3 oracle, not another production engine.
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};

const BODY: usize = 2 * 1024 * 1024;
const PARTIAL: usize = 32 * 1024;

struct Peer(Child);
impl Drop for Peer {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn varint(input: &mut &[u8]) -> u64 {
    let width = 1 << (input[0] >> 6);
    assert!(input.len() >= width, "incomplete H3 frame varint");
    let mut n = (input[0] & 63) as u64;
    for byte in &input[1..width] {
        n = (n << 8) | *byte as u64;
    }
    *input = &input[width..];
    n
}

fn verify_frames(mut wire: &[u8], stream: u64, expected: usize) -> usize {
    assert_eq!(varint(&mut wire), 1, "first frame must be HEADERS");
    let n = varint(&mut wire) as usize;
    let (block, rest) = wire.split_at(n);
    // Parse the permitted static response independently; no app QPACK imports.
    assert_eq!(&block[..4], &[0, 0, 0xd9, 0x54]);
    assert_eq!(block[4] as usize, block.len() - 5);
    assert_eq!(
        std::str::from_utf8(&block[5..])
            .unwrap()
            .parse::<usize>()
            .unwrap(),
        BODY
    );
    wire = rest;
    let mut body = 0;
    let mut frames = 0;
    while !wire.is_empty() {
        assert_eq!(varint(&mut wire), 0, "only DATA follows final HEADERS");
        let length = varint(&mut wire) as usize;
        assert!((1..=16 * 1024).contains(&length), "bounded DATA framing");
        let (data, rest) = wire.split_at(length);
        for (offset, byte) in data.iter().enumerate() {
            assert_eq!(*byte, (stream as usize + body + offset) as u8);
        }
        body += length;
        frames += 1;
        wire = rest;
    }
    assert_eq!(body, expected);
    frames
}

#[derive(Debug, PartialEq)]
enum Ending {
    Fin,
    Reset(u64),
    Timeout,
}

async fn read_response(mut recv: quinn::RecvStream, case: &'static str) {
    let id = u64::from(recv.id());
    let mut wire = Vec::new();
    let result = tokio::time::timeout(Duration::from_secs(4), async {
        let mut chunk = [0; 16384];
        loop {
            match recv.read(&mut chunk).await {
                Ok(Some(n)) => {
                    assert!(wire.len() + n <= BODY + 4096, "unbounded response");
                    wire.extend_from_slice(&chunk[..n]);
                }
                Ok(None) => break Ending::Fin,
                Err(quinn::ReadError::Reset(code)) => break Ending::Reset(code.into_inner()),
                Err(error) => panic!("unexpected Quinn read failure: {error}"),
            }
        }
    })
    .await
    .unwrap_or(Ending::Timeout);
    let (expected, ending) = match case {
        "complete" => (BODY, Ending::Fin),
        "truncated" => (BODY - 1, Ending::Fin),
        "no-fin" => (BODY, Ending::Timeout),
        "reset" => (PARTIAL, Ending::Reset(0x10c)),
        "timeout" => (PARTIAL, Ending::Timeout),
        _ => unreachable!(),
    };
    assert_eq!(result, ending, "{case}");
    let frames = verify_frames(&wire, id, expected);
    println!(
        "QUINN_LARGE case={case} stream={id} body={expected} wire={} frames={frames} ending={result:?}",
        wire.len()
    );
}

async fn run_case(output: &Path, case: &'static str) {
    let out = output.join(case);
    fs::create_dir(&out).unwrap();
    let ready = out.join("ready");
    let cert = out.join("cert.der");
    let report = out.join("peer.json");
    let python = std::env::var("XDP_HTTP_H3_PYTHON").unwrap_or_else(|_| "python3".into());
    let mut server = Peer(
        Command::new(python)
            .args([
                "scripts/h3_large_server.py",
                "--host",
                "127.0.0.1",
                "--port",
                "0",
                "--requests",
                "2",
                "--delay",
                "0.1",
                "--ready-file",
            ])
            .arg(&ready)
            .arg("--certificate-file")
            .arg(&cert)
            .arg("--report")
            .arg(&report)
            .stdout(Stdio::from(fs::File::create(out.join("peer.log")).unwrap()))
            .stderr(Stdio::from(fs::File::create(out.join("peer.err")).unwrap()))
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !ready.exists() {
        assert!(server.0.try_wait().unwrap().is_none(), "fixture died");
        assert!(Instant::now() < deadline, "fixture startup deadline");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let port: u16 = fs::read_to_string(&ready).unwrap().parse().unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(
            fs::read(cert).unwrap(),
        ))
        .unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let mut config = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
    ));
    let mut transport = quinn::TransportConfig::default();
    transport.stream_receive_window((64 * 1024u32).into());
    transport.receive_window((256 * 1024u32).into());
    config.transport_config(Arc::new(transport));
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(config);
    let connection = endpoint
        .connect(([127, 0, 0, 1], port).into(), "localhost")
        .unwrap()
        .await
        .unwrap();
    let mut critical = Vec::new();
    for bytes in [&[0, 4, 0][..], &[2][..], &[3][..]] {
        let mut stream = connection.open_uni().await.unwrap();
        stream.write_all(bytes).await.unwrap();
        critical.push(stream);
    }
    let mut readers = tokio::task::JoinSet::new();
    for _ in 0..2 {
        let (mut send, recv) = connection.open_bi().await.unwrap();
        let path = format!("/large/{case}");
        let mut block = vec![0, 0, 0xd1, 0xd7, 0x50, 9];
        block.extend_from_slice(b"localhost");
        block.extend_from_slice(&[0x51, path.len() as u8]);
        block.extend_from_slice(path.as_bytes());
        assert!(block.len() < 64);
        let mut request = vec![1, block.len() as u8];
        request.extend(block);
        send.write_all(&request).await.unwrap();
        send.finish().unwrap();
        readers.spawn(read_response(recv, case));
    }
    while let Some(result) = readers.join_next().await {
        result.unwrap();
    }
    // Let Quinn emit its delayed FIN/data ACKs before application close.
    tokio::time::sleep(Duration::from_millis(100)).await;
    connection.close(0x100u32.into(), b"oracle complete");
    tokio::time::sleep(Duration::from_millis(100)).await;
    // SIGTERM requests a final receipt snapshot, unlike Child::kill (SIGKILL).
    assert_eq!(
        unsafe { libc::kill(server.0.id() as libc::pid_t, libc::SIGTERM) },
        0
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = server.0.try_wait().unwrap() {
            assert!(status.success(), "fixture failed: {out:?}");
            break;
        }
        assert!(Instant::now() < deadline, "fixture shutdown deadline");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(report.exists());
    drop(critical);
}

#[test]
#[ignore = "requires pinned aioquic fixture Python; records independent Quinn wire evidence"]
fn quinn_validates_finite_large_fixture() {
    let output = std::env::var_os("XDP_HTTP_LARGE_OUTPUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            std::env::temp_dir().join(format!("xdp-large-quinn-{}", std::process::id()))
        });
    fs::create_dir(&output).unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            for case in ["complete", "truncated", "no-fin", "reset", "timeout"] {
                tokio::time::timeout(Duration::from_secs(15), run_case(&output, case))
                    .await
                    .unwrap();
            }
        });
    println!("independent peer ledgers: {}", output.display());
}
