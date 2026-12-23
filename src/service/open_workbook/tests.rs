use std::io::Write;
use std::time::Duration;

use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::Code;
use tonic::transport::{Channel, Endpoint, Server};

use super::*;
use crate::proto::v1::calamine_service_client::CalamineServiceClient;
use crate::proto::v1::open_workbook_request::Payload;

/// Far longer than anything here takes, and far shorter than the idle TTL
/// (300 s), which would otherwise clean up what these tests look for.
const PATIENCE: Duration = Duration::from_secs(120);

/// Serve `grpc` on a local port. Returns its address and the store behind it.
async fn listen(grpc: CalamineGrpc) -> (String, Arc<WorkbookStore>) {
    let store = Arc::clone(&grpc.store);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = format!("http://{}", listener.local_addr().expect("bound"));
    tokio::spawn(
        Server::builder()
            .add_service(grpc.into_service())
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    (address, store)
}

async fn connect(address: &str) -> CalamineServiceClient<Channel> {
    let channel = Endpoint::from_shared(address.to_owned())
        .expect("address")
        .connect()
        .await
        .expect("connect");
    CalamineServiceClient::new(channel)
}

/// Serve `grpc` and connect to it.
async fn serve(grpc: CalamineGrpc) -> (CalamineServiceClient<Channel>, Arc<WorkbookStore>) {
    let (address, store) = listen(grpc).await;
    (connect(&address).await, store)
}

/// A workbook that takes a debug build seconds to open: `strings` shared
/// strings, which calamine parses while it opens.
fn slow_workbook(strings: usize) -> Vec<u8> {
    const SHARED_STRINGS: &str = "xl/sharedStrings.xml";
    let mut table =
        String::from(r#"<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">"#);
    for i in 0..strings {
        table.push_str("<si><t>");
        table.push_str(&i.to_string());
        table.push_str("</t></si>");
    }
    table.push_str("</sst>");

    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("demos/sample-data")
        .join("date.xlsx");
    let mut source =
        zip::ZipArchive::new(std::fs::File::open(path).expect("open fixture")).expect("zip");
    let mut package = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for index in 0..source.len() {
        let mut part = source.by_index(index).expect("part");
        let name = part.name().expect("a UTF-8 name").to_string();
        assert_ne!(name, SHARED_STRINGS, "the fixture has no table of its own");
        package
            .start_file(&name, zip::write::SimpleFileOptions::default())
            .expect("start part");
        std::io::copy(&mut part, &mut package).expect("copy part");
    }
    package
        .start_file(SHARED_STRINGS, zip::write::SimpleFileOptions::default())
        .expect("start table");
    package.write_all(table.as_bytes()).expect("write table");
    package.finish().expect("finish").into_inner()
}

fn frames(bytes: &[u8]) -> Vec<pb::OpenWorkbookRequest> {
    std::iter::once(Payload::Options(pb::WorkbookOptions::default()))
        .chain(
            bytes
                .chunks(256 * 1024)
                .map(|chunk| Payload::Chunk(chunk.to_vec())),
        )
        .map(|payload| pb::OpenWorkbookRequest {
            payload: Some(payload),
        })
        .collect()
}

/// Wait until `done`, or fail saying `what` never happened.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let started = std::time::Instant::now();
    while !done() {
        assert!(started.elapsed() < PATIENCE, "never: {what}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// A client that leaves while its workbook is being parsed never learns the
/// id, so the workbook is closed when the parse ends, not at the idle TTL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_leaves_during_the_parse_leaves_nothing_open() {
    let (client, store) = serve(CalamineGrpc::new(WorkbookStore::new())).await;
    let upload = frames(&slow_workbook(200_000));

    let mut leaving = client.clone();
    let sent = upload.clone();
    let call = tokio::spawn(async move { leaving.open_workbook(tokio_stream::iter(sent)).await });
    // The parse takes its room in the store before it reads anything.
    until("the parse starts", || store.held_bytes() > 0).await;
    call.abort();
    let left = call.await;
    assert!(
        left.as_ref()
            .is_err_and(tokio::task::JoinError::is_cancelled),
        "the client was still waiting, not answered: {left:?}"
    );
    assert!(store.is_empty(), "the parse had not finished");
    assert!(store.held_bytes() > 0, "the parse was still running");

    until("the abandoned workbook is closed", || {
        store.held_bytes() == 0
    })
    .await;
    assert!(store.is_empty());

    // The same workbook opens, and stays open, for a client that waits.
    let mut waiting = client;
    let opened = waiting
        .open_workbook(tokio_stream::iter(upload))
        .await
        .expect("a workbook calamine can open")
        .into_inner();
    assert_eq!(store.len(), 1);
    assert!(store.get(&opened.workbook_id).is_some());
}

/// The same when the server gets to see the cancel only together with the
/// finished parse, because its one worker was busy until then.
#[test]
fn a_cancel_that_arrives_with_the_finished_parse_closes_the_workbook() {
    let one_worker = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("runtime")
    };
    let (server, clients) = (one_worker(), one_worker());
    let (address, store) = server.block_on(listen(CalamineGrpc::new(WorkbookStore::new())));
    let mut client = clients.block_on(connect(&address));
    let upload = frames(&slow_workbook(200_000));
    let call = clients.spawn(async move { client.open_workbook(tokio_stream::iter(upload)).await });
    clients.block_on(until("the parse starts", || store.held_bytes() > 0));

    let (busy, is_busy) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    server.spawn(async move {
        busy.send(()).expect("the test waits");
        released.recv().expect("the test releases the worker");
    });
    is_busy.recv_timeout(PATIENCE).expect("the worker is busy");
    assert!(store.is_empty(), "the parse had not finished");
    call.abort();
    clients.block_on(async {
        assert!(call.await.is_err_and(|e| e.is_cancelled()));
        until("the parse ends", || !store.is_empty()).await;
        // Time for the cancel to cross the loopback interface.
        tokio::time::sleep(Duration::from_millis(500)).await;
    });
    assert_eq!(store.len(), 1, "the server has seen neither yet");

    release.send(()).expect("the worker waits");
    clients.block_on(until("the abandoned workbook is closed", || {
        store.is_empty()
    }));
    assert_eq!(store.held_bytes(), 0);
}

/// The client's own deadline ends an upload that has stalled, long before the
/// server's bounds do, and its slot is free again.
#[tokio::test]
async fn a_client_deadline_ends_a_stalled_upload_and_frees_its_slot() {
    let grpc = CalamineGrpc::new(WorkbookStore::new()).with_max_concurrent_uploads(1);
    let slots = Arc::clone(&grpc.upload_slots);
    let (mut client, store) = serve(grpc).await;

    // Options, then nothing, while the stream stays open.
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    let options = frames(&[]).remove(0);
    sender.send(options).await.expect("queued");
    let mut request = tonic::Request::new(ReceiverStream::new(receiver));
    // Whichever side's timer fires first, the server drops the call.
    request
        .metadata_mut()
        .insert("grpc-timeout", "500m".parse().expect("ascii"));
    let ended = tokio::time::timeout(PATIENCE, client.open_workbook(request))
        .await
        .expect("the deadline ends the call")
        .expect_err("nothing was uploaded");
    assert_eq!(ended.code(), Code::Cancelled, "{ended}");

    until("the slot is free", || slots.available_permits() == 1).await;
    assert!(store.is_empty());
    drop(sender);
}
