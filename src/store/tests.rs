use std::sync::Weak;

use super::*;

fn fixture(name: &str) -> Vec<u8> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("demos/sample-data")
        .join(name);
    std::fs::read(path).expect("read fixture")
}

fn open(store: &WorkbookStore, name: &str) -> Result<(String, Arc<WorkbookEntry>), StoreError> {
    store.open(fixture(name), pb::WorkbookFormat::Unspecified, None)
}

fn limits(max_open_workbooks: usize, max_store_bytes: u64, idle_ttl: Duration) -> StoreLimits {
    StoreLimits {
        max_open_workbooks,
        max_store_bytes,
        idle_ttl,
        inflate: InflateLimits::default(),
    }
}

const TTL: Duration = Duration::from_secs(60);

/// A workbook nobody uses for the TTL is closed and its bytes released;
/// one used just inside it stays.
#[test]
fn idle_workbooks_are_closed_after_the_ttl() {
    let store = WorkbookStore::with_limits(limits(8, u64::MAX, TTL));
    let (id, entry) = open(&store, "date.xlsx").expect("open");
    let opened_at = entry.last_used();
    drop(entry);

    let almost = opened_at + TTL - Duration::from_millis(1);
    assert_eq!(store.sweep(&mut store.write(), almost).len(), 0);
    assert!(store.held_bytes() > 0);

    assert_eq!(store.sweep(&mut store.write(), opened_at + TTL).len(), 1);
    assert!(store.get(&id).is_none(), "an expired handle is gone");
    assert_eq!(store.held_bytes(), 0, "and so are its bytes");
}

/// A workbook an RPC still holds is in use however old its last lookup
/// is, and its idle clock restarts from the last sweep that saw it busy.
#[test]
fn a_workbook_in_use_is_never_idle() {
    let store = WorkbookStore::with_limits(limits(8, u64::MAX, TTL));
    let (id, reading) = open(&store, "date.xlsx").expect("open");

    let much_later = reading.last_used() + TTL * 10;
    assert_eq!(store.sweep(&mut store.write(), much_later).len(), 0);

    drop(reading);
    let half = much_later + TTL / 2;
    assert_eq!(
        store.sweep(&mut store.write(), half).len(),
        0,
        "idle only since the read ended"
    );
    assert_eq!(store.sweep(&mut store.write(), much_later + TTL).len(), 1);
    assert!(store.get(&id).is_none());
}

/// Every lookup is a use.
#[test]
fn a_lookup_restarts_the_idle_clock() {
    let store = WorkbookStore::with_limits(limits(8, u64::MAX, TTL));
    let (id, entry) = open(&store, "date.xlsx").expect("open");
    let opened_at = entry.last_used();
    std::thread::sleep(Duration::from_millis(5));
    let _ = store.get(&id).expect("open handle");
    assert!(entry.last_used() > opened_at);
}

/// A zero TTL keeps workbooks until they are closed.
#[test]
fn a_zero_ttl_never_expires() {
    let store = WorkbookStore::with_limits(limits(8, u64::MAX, Duration::ZERO));
    let (id, entry) = open(&store, "date.xlsx").expect("open");
    let far = entry.last_used() + Duration::from_secs(1_000_000);
    drop(entry);
    assert_eq!(store.sweep(&mut store.write(), far).len(), 0);
    assert!(store.get(&id).is_some());
}

/// Past the workbook cap an open is refused, and closing one makes room.
#[test]
fn the_workbook_cap_refuses_the_next_open() {
    let store = WorkbookStore::with_limits(limits(1, u64::MAX, TTL));
    let (id, _) = open(&store, "date.xlsx").expect("first open");

    let refused = open(&store, "date.xlsx").err().expect("the cap is 1");
    assert!(matches!(
        refused,
        StoreError::Limit(LimitExceeded::OpenWorkbooks { max: 1 })
    ));

    assert!(store.close(&id));
    open(&store, "date.xlsx").expect("a closed handle's room is reusable");
}

/// A workbook that would take the open ones past the byte budget is
/// refused, and the budget counts only what is open.
#[test]
fn the_byte_budget_refuses_a_workbook_that_does_not_fit() {
    let size = fixture("date.xlsx").len() as u64;
    let store = WorkbookStore::with_limits(limits(8, size + size / 2, TTL));
    let (id, _) = open(&store, "date.xlsx").expect("first open fits");
    assert_eq!(store.held_bytes(), size);

    let refused = open(&store, "date.xlsx").err().expect("two do not fit");
    assert!(matches!(
        refused,
        StoreError::Limit(LimitExceeded::StoreBytes { needed, held, .. })
            if needed == size && held == size
    ));
    assert!(store.admits(size).is_err(), "the early check agrees");

    assert!(store.close(&id));
    assert_eq!(store.held_bytes(), 0);
    open(&store, "date.xlsx").expect("fits again once closed");
}

/// An open that fails to parse gives back the room it reserved.
#[test]
fn a_failed_open_gives_its_room_back() {
    let store = WorkbookStore::with_limits(limits(1, u64::MAX, TTL));
    let refused = store
        .open(
            b"not a workbook".to_vec(),
            pb::WorkbookFormat::Unspecified,
            None,
        )
        .err()
        .expect("garbage does not parse");
    assert!(matches!(refused, StoreError::Unreadable(_)));
    assert_eq!(store.held_bytes(), 0);
    open(&store, "date.xlsx").expect("the only slot is free again");
}

/// A transient workbook is charged while it is read, never gets an id,
/// and gives everything back when the read returns.
#[test]
fn a_transient_workbook_holds_room_only_while_read() {
    let store = WorkbookStore::with_limits(limits(1, u64::MAX, TTL));
    let bytes = fixture("date.xlsx");
    let sheets = store
        .with_transient(bytes, pb::WorkbookFormat::Unspecified, None, |entry| {
            assert!(store.held_bytes() > 0, "charged while read");
            assert!(store.is_empty(), "never registered");
            let refused = open(&store, "date.xlsx").err().expect("the slot is taken");
            assert!(matches!(refused, StoreError::Limit(_)));
            entry.metadata.sheets.len()
        })
        .expect("opens");
    assert!(sheets > 0);
    assert_eq!(store.held_bytes(), 0);
    open(&store, "date.xlsx").expect("the only slot is free again");
}

/// A format list parses in any case and order, and an unknown or empty
/// one is an error rather than a server that accepts nothing.
#[test]
fn format_lists_parse() {
    let set: FormatSet = " ODS, xlsx ".parse().expect("two formats");
    assert!(set.accepts(pb::WorkbookFormat::Ods));
    assert!(set.accepts(pb::WorkbookFormat::Xlsx));
    assert!(!set.accepts(pb::WorkbookFormat::Xls));
    assert!(!set.accepts(pb::WorkbookFormat::Unspecified));
    assert_eq!(set.to_string(), "xlsx,ods");
    assert_eq!("xlsx,xlsb,xls,ods".parse::<FormatSet>(), Ok(FormatSet::ALL));
    assert!("xlsx,csv".parse::<FormatSet>().is_err());
    assert!(" , ".parse::<FormatSet>().is_err());
}

/// A damaged workbook that auto-detection gives up on still says what each
/// accepted format made of it, so "not accepted" is not the whole answer.
#[test]
fn a_failed_detection_keeps_the_error_of_every_format_it_tried() {
    let store = WorkbookStore::with_limits(limits(8, u64::MAX, TTL))
        .with_formats("xlsx,xlsb".parse().expect("two formats"));
    // A real xlsx cut in half: a zip with no central directory.
    let mut damaged = fixture("date.xlsx");
    damaged.truncate(damaged.len() / 2);
    let err = store
        .open(damaged, pb::WorkbookFormat::Unspecified, None)
        .err()
        .expect("half a workbook does not open");
    let StoreError::NoAcceptedFormat { attempts, .. } = &err else {
        panic!("expected NoAcceptedFormat, got {err}");
    };
    assert_eq!(
        attempts
            .iter()
            .map(|(format, _)| *format)
            .collect::<Vec<_>>(),
        vec![pb::WorkbookFormat::Xlsx, pb::WorkbookFormat::Xlsb],
        "one entry per accepted format, in detection order"
    );
    assert_eq!(attempts[0].1.kind, pb::CalamineErrorKind::Xlsx as i32);
    assert!(!attempts[0].1.message.is_empty());
    let text = err.to_string();
    assert!(
        text.contains(&format!("xlsx: {}", attempts[0].1.message)),
        "the status text carries the cause: {text}"
    );
    assert_eq!(store.held_bytes(), 0);
}

/// A refused format is refused before anything is parsed or reserved.
#[test]
fn a_refused_format_holds_nothing() {
    let store = WorkbookStore::with_limits(limits(8, u64::MAX, TTL))
        .with_formats("xlsx".parse().expect("one format"));
    let named = store
        .open(fixture("date.ods"), pb::WorkbookFormat::Ods, None)
        .err()
        .expect("ods is refused");
    assert!(matches!(named, StoreError::FormatRefused { .. }));
    let detected = open(&store, "date.ods").err().expect("never detected");
    assert!(matches!(detected, StoreError::NoAcceptedFormat { .. }));
    assert_eq!(store.held_bytes(), 0);
    assert!(store.is_empty());
    open(&store, "date.xlsx").expect("xlsx is accepted");
}

/// Idle workbooks are closed to make room for an open that needs it, even
/// with no reaper running.
#[test]
fn idle_workbooks_make_room_for_new_ones() {
    let store = WorkbookStore::with_limits(limits(1, u64::MAX, TTL));
    let (stale, entry) = open(&store, "date.xlsx").expect("first open");
    let Some(long_ago) = Instant::now().checked_sub(TTL * 2) else {
        return; // A clock this close to its epoch cannot express the case.
    };
    entry.touch(long_ago);
    drop(entry);

    assert!(
        store.admits(1).is_ok(),
        "the idle workbook is closed to admit"
    );
    open(&store, "date.xlsx").expect("second open takes its place");
    assert!(store.get(&stale).is_none());
}

/// Reports, when the workbook holding it is freed, on which thread that
/// happened and whether the store's lock could be taken for writing then.
struct FreedWhere {
    store: Weak<WorkbookStore>,
    report: std::sync::mpsc::Sender<(std::thread::ThreadId, bool)>,
}

impl Drop for FreedWhere {
    fn drop(&mut self) {
        let store = self.store.upgrade().expect("the test keeps the store");
        let unlocked = store.inner.try_write().is_ok();
        // The receiver is gone once its test is over.
        let _ = self.report.send((std::thread::current().id(), unlocked));
    }
}

/// Open one workbook that reports how it is freed.
fn open_watched(
    store: &Arc<WorkbookStore>,
) -> (
    String,
    std::sync::mpsc::Receiver<(std::thread::ThreadId, bool)>,
) {
    let (report, freed) = std::sync::mpsc::channel();
    let (id, entry) = open(store, "date.xlsx").expect("open");
    *entry.on_free.lock().expect("unpoisoned") = Some(Box::new(FreedWhere {
        store: Arc::downgrade(store),
        report,
    }));
    (id, freed)
}

/// Freeing a workbook can take tens of milliseconds, so it happens neither
/// under the lock every lookup waits for nor on an async worker thread.
#[tokio::test]
async fn a_closed_workbook_is_freed_off_the_lock_and_off_the_worker() {
    let store = Arc::new(WorkbookStore::new());
    let (id, freed) = open_watched(&store);
    assert!(store.close(&id));
    assert_eq!(store.held_bytes(), 0, "its bytes are given back at once");
    let (thread, unlocked) = freed
        .recv_timeout(Duration::from_secs(60))
        .expect("the workbook is freed");
    assert!(unlocked, "freed under the store lock");
    assert_ne!(thread, std::thread::current().id(), "freed on the worker");
}

/// The same when the reaper closes it, and when an upload that needs its room
/// does.
#[tokio::test]
async fn an_expired_workbook_is_freed_off_the_lock_and_off_the_worker() {
    let limits = limits(1, u64::MAX, Duration::from_millis(1));
    for by_the_reaper in [true, false] {
        let store = Arc::new(WorkbookStore::with_limits(limits));
        let (_, freed) = open_watched(&store);
        std::thread::sleep(Duration::from_millis(5));
        if by_the_reaper {
            assert_eq!(store.evict_idle(), 1);
        } else {
            assert_eq!(store.admits(1), Ok(()));
        }
        assert_eq!(store.held_bytes(), 0);
        let (thread, unlocked) = freed
            .recv_timeout(Duration::from_secs(60))
            .expect("the workbook is freed");
        assert!(unlocked, "freed under the store lock");
        assert_ne!(thread, std::thread::current().id(), "freed on the worker");
    }
}

/// Opening a workbook that needs an expired one's room frees that one first,
/// off the lock.
#[test]
fn an_open_frees_what_it_replaces_off_the_lock() {
    let store = Arc::new(WorkbookStore::with_limits(limits(
        1,
        u64::MAX,
        Duration::from_millis(1),
    )));
    let (_, freed) = open_watched(&store);
    std::thread::sleep(Duration::from_millis(5));
    open(&store, "date.xlsx").expect("the expired workbook makes room");
    let (_, unlocked) = freed.try_recv().expect("already freed");
    assert!(unlocked, "freed under the store lock");
}

/// Closing does not need tokio's blocking pool, whose threads may all be busy,
/// or a runtime at all.
#[test]
fn a_closed_workbook_is_freed_without_the_blocking_pool() {
    let store = Arc::new(WorkbookStore::new());
    let (id, freed) = open_watched(&store);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .expect("runtime");
    let (finish, finished) = std::sync::mpsc::channel::<()>();
    let busy = runtime.spawn_blocking(move || finished.recv());
    assert!(runtime.block_on(async { store.close(&id) }));
    let on_a_runtime = freed.recv_timeout(Duration::from_secs(60));
    finish.send(()).expect("the pool's thread waits for this");
    runtime.block_on(busy).expect("join").expect("received");
    on_a_runtime.expect("freed while the pool was busy");

    let (id, freed) = open_watched(&store);
    assert!(store.close(&id));
    freed
        .recv_timeout(Duration::from_secs(60))
        .expect("freed without a runtime");
}

/// Asks, when the workbook holding it is freed, whether the store has room.
struct RoomWhenFreed {
    store: Weak<WorkbookStore>,
    report: std::sync::mpsc::Sender<Option<Result<(), LimitExceeded>>>,
}

impl Drop for RoomWhenFreed {
    fn drop(&mut self) {
        let store = self.store.upgrade().expect("the test keeps the store");
        // `None` when it is freed under the lock, which waiting would hide.
        let registry = store.inner.try_read().ok();
        let room = registry.map(|registry| store.fits(&registry, 1));
        // The receiver is gone once its test is over.
        let _ = self.report.send(room);
    }
}

/// The room an open makes by closing an idle workbook is its own: nobody else
/// can take it while the idle one is freed.
#[test]
fn an_open_keeps_the_room_it_made() {
    let store = Arc::new(WorkbookStore::with_limits(limits(
        1,
        u64::MAX,
        Duration::from_millis(1),
    )));
    let (report, room) = std::sync::mpsc::channel();
    let (_, entry) = open(&store, "date.xlsx").expect("open");
    *entry.on_free.lock().expect("unpoisoned") = Some(Box::new(RoomWhenFreed {
        store: Arc::downgrade(&store),
        report,
    }));
    drop(entry);
    std::thread::sleep(Duration::from_millis(5));
    open(&store, "date.xlsx").expect("the expired workbook makes room");
    assert_eq!(
        room.try_recv().expect("already freed"),
        Some(Err(LimitExceeded::OpenWorkbooks { max: 1 })),
        "the only place is taken"
    );
}

/// Keeps the thread that frees the workbook holding it busy.
struct SlowToFree {
    started: std::sync::mpsc::Sender<()>,
    finish: std::sync::mpsc::Receiver<()>,
}

impl Drop for SlowToFree {
    fn drop(&mut self) {
        self.started.send(()).expect("the test waits for this");
        self.finish.recv().expect("the test ends this");
    }
}

/// A closed workbook's bytes are given back before it is freed, so closed ones
/// must not pile up: with one being freed and one waiting, the next is freed
/// by whoever closes it, which slows that caller down.
#[test]
fn closed_workbooks_do_not_pile_up_behind_a_slow_free() {
    let store = Arc::new(WorkbookStore::new());
    let (started, has_started) = std::sync::mpsc::channel();
    let (end, finish) = std::sync::mpsc::channel();
    let (slow, entry) = open(&store, "date.xlsx").expect("open");
    *entry.on_free.lock().expect("unpoisoned") = Some(Box::new(SlowToFree { started, finish }));
    drop(entry);
    let (waiting, waiting_freed) = open_watched(&store);
    let (next, next_freed) = open_watched(&store);

    assert!(store.close(&slow));
    has_started
        .recv_timeout(Duration::from_secs(60))
        .expect("the slow one is being freed");
    assert!(store.close(&waiting));
    assert!(store.close(&next));
    let next_freed = next_freed.try_recv();
    let still_waiting = waiting_freed.try_recv().is_err();
    end.send(()).expect("the slow free waits for this");

    let (thread, unlocked) = next_freed.expect("freed before close returned");
    assert_eq!(thread, std::thread::current().id());
    assert!(unlocked, "freed under the store lock");
    assert!(still_waiting, "one may wait");
    waiting_freed
        .recv_timeout(Duration::from_secs(60))
        .expect("freed once the slow one is");
}
