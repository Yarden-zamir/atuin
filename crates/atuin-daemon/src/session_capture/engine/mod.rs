use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use atuin_client::ai_session::{
    Appended, DbError, HarnessKind, HarnessSession, Message, NativeSessionId, Session, SourceId,
};
use atuin_common::harnesstools::AnyHarness;
use atuin_common::harnesstools::session::any::{
    AnySessions, ListenerExt as _, ObservableExt as _, SessionsExt as _,
};
use atuin_common::harnesstools::session::{
    AnyMessage, CaptureError, Checkpoint, RuntimeError, SessionEvent, SessionId, TitleChange,
};
use atuin_common::panic::PanicExt as _;
use atuin_common::sync::BlockingPool;
use futures::{FutureExt, Stream, StreamExt};
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

#[cfg(test)]
use super::hooks::WarmStep;
use super::message_enricher::{MessageEnricher, SYNTHETIC};
use super::{AppendError, CaptureLocks, Sink, StoreState};

/// Backoff bounds for retrying a harness listener. One whose session directory does not exist yet
/// is looked for again at least every [`LISTENER_NOT_FOUND_MAX`].
const LISTENER_RETRY_START: Duration = Duration::from_secs(2);
const LISTENER_RETRY_MAX: Duration = Duration::from_secs(60);
const LISTENER_NOT_FOUND_MAX: Duration = Duration::from_secs(10);

/// How long a live session with rows waiting for a timestamp may stay quiet before they are
/// stored with capture time: a transcript of untimed lines alone (Claude Code title lines)
/// would otherwise hold them until the daemon stops, and never checkpoint past them.
///
/// Quiet means the harness's capture as a whole, not just the session: while it is busy (a
/// backlog of transcripts read in), the session's next, timed, line may be waiting its turn, and
/// would give the rows their time, so they wait. Lines read go first, so through a backlog that
/// always has the next line ready they wait until it drains; through lines that come now and
/// then (other sessions written live), up to [`UNTIMED_GRACE_BUSY`] times as long.
const UNTIMED_GRACE: Duration = Duration::from_secs(5);

/// How many times [`UNTIMED_GRACE`] rows wait for a timestamp at most while lines of other
/// sessions keep coming, when none is waiting to be handled (see [`UNTIMED_GRACE`]).
const UNTIMED_GRACE_BUSY: u32 = 12;

/// How long captured lines wait for more, so that they are stored together. Each store commits to
/// both databases, which writes far more than the rows themselves.
const BATCH_WAIT: Duration = Duration::from_millis(200);

/// How many rows are stored together at most. Shell history waits for the record store while a
/// batch is written.
const BATCH_ROWS: usize = 256;

pub struct SessionCaptureEngine {
    listeners: Vec<JoinHandle<()>>,
}

impl SessionCaptureEngine {
    /// Capture every harness's sessions from `since` on: one with nothing stored yet only once
    /// it changes after, then whole. The rest, sessions nobody touches since, are history, which
    /// is `atuin threads import`'s to bring in.
    pub fn spawn(sink: &Arc<Sink>, pool: &BlockingPool, since: SystemTime) -> Self {
        // Before any listener reads, so no row it catches up on is taken for one written since.
        #[cfg(feature = "octavo")]
        sink.capturing_since(since);
        let mut listeners = Vec::new();

        for harness in AnyHarness::all() {
            let Some(sessions) = harness.sessions(pool) else {
                continue;
            };
            let kind = HarnessKind::from(harness);
            let sink = sink.clone();
            let listen = move || listen(kind, sink.clone(), sessions.clone(), since);
            listeners.push(tokio::spawn(supervise(kind, listen, LISTENER_RETRY_START)));
        }

        Self { listeners }
    }
}

/// Keep one harness's capture running for the life of the engine: `listen` again, after a backoff
/// growing from `retry` (capped at [`LISTENER_RETRY_MAX`]), whenever it ends, fails or panics.
///
/// A harness whose session directory does not exist yet (not installed, or never run) is
/// listened to within [`LISTENER_NOT_FOUND_MAX`] of it appearing, so capture starts without a
/// restart. One whose listener ended
/// (its source gone, or no longer readable) or panicked would otherwise stop capturing until the
/// daemon restarts, and nothing would say so but a log line.
async fn supervise<F, L>(kind: HarnessKind, mut listen: F, retry: Duration)
where
    F: FnMut() -> L,
    L: Future<Output = Result<(), RuntimeError>>,
{
    let mut delay = retry;
    loop {
        let started = Instant::now();
        match AssertUnwindSafe(listen()).catch_unwind().await {
            Ok(Err(RuntimeError::NotFound(_))) => delay = delay.min(LISTENER_NOT_FOUND_MAX),
            Ok(Err(e)) => {
                tracing::warn!(?e, ?kind, ?delay, "ai-session listener failed; retrying");
            }
            Ok(Ok(())) => {
                tracing::warn!(?kind, ?delay, "ai-session listener ended; restarting it");
            }
            Err(panic) => {
                tracing::error!(
                    panic = panic.message(),
                    ?kind,
                    ?delay,
                    "ai-session capture panicked; restarting it"
                );
            }
        }
        // One that ran a good while before it stopped is not failing over and over.
        if started.elapsed() > LISTENER_RETRY_MAX {
            delay = retry;
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(LISTENER_RETRY_MAX);
    }
}

/// Capture what one harness's `sessions` write until its listener ends, those with nothing stored
/// once they change after `since`.
async fn listen(
    kind: HarnessKind,
    sink: Arc<Sink>,
    sessions: AnySessions,
    since: SystemTime,
) -> Result<(), RuntimeError> {
    let listener = sessions.listener()?;
    // Sessions `events()` has just (re)opened, with the checkpoint each was handed: set before
    // the new read yields anything, so its first event finds it here.
    let opened: Opened = Arc::default();
    let waiting = watch::Sender::new(false);
    let checkpoint = {
        let (sink, opened, waiting) = (sink.clone(), opened.clone(), waiting.clone());
        move |id: &SessionId| {
            let (sink, opened, id) = (sink.clone(), opened.clone(), id.clone());
            let waiting = waiting.subscribe();
            async move {
                let from = checkpoint_once_stored(&sink, waiting, kind, &id).await;
                opened.lock().insert(id, from);
                from
            }
        }
    };
    let events = listener.events(since, checkpoint);
    capture(kind, &sink, events, &opened, &waiting, UNTIMED_GRACE).await;
    Ok(())
}

/// The checkpoint of a session that is about to be read, once no lines of `capture` wait to be
/// stored (see [`Batch`]). The checkpoint is behind those lines until then. `capture` still stores
/// them while its listener waits for this.
async fn checkpoint_once_stored(
    sink: &Sink,
    mut waiting: watch::Receiver<bool>,
    kind: HarnessKind,
    id: &SessionId,
) -> Option<Checkpoint> {
    // An error means that `capture` ended, so nothing waits.
    let _ = waiting.wait_for(|waiting| !waiting).await;
    checkpoint_of(sink, kind, id).await
}

/// Capture every event of one harness's listener until it ends. Rows waiting for a timestamp
/// are stored once their session has been quiet for `grace` (see [`UNTIMED_GRACE`]). `waiting` says
/// whether lines wait to be stored (see [`Batch`]).
///
/// A line whose capture panics is passed over, as a malformed one is: the rows of the session's
/// next lines are stored, and checkpointed past it, so a restart doesn't panic on it again (but
/// for the last line of a session, read again each restart, and passed over again).
async fn capture(
    kind: HarnessKind,
    sink: &Sink,
    events: impl Stream<Item = Result<SessionEvent<AnyMessage>, CaptureError>>,
    opened: &Opened,
    waiting: &watch::Sender<bool>,
    grace: Duration,
) {
    futures::pin_mut!(events);
    let mut enricher = MessageEnricher::new(kind).keeping_patches(sink.keeps_patches());
    // Sessions with a failed append: their checkpoint must not move past the line that was
    // lost, or a restart would never re-read it.
    let mut stuck: HashSet<SessionId> = HashSet::new();
    // Rows of a transcript's content before it was replaced whose append failed: no read can
    // bring them back, so they are kept, and retried, and the checkpoint held, until stored.
    let mut held: Held = HashMap::new();
    // Sessions holding rows that wait for a timestamp: when their last line was seen, and the
    // checkpoint past it.
    let mut untimed: HashMap<SessionId, (Instant, Checkpoint)> = HashMap::new();
    // When the listener last yielded anything (see [`UNTIMED_GRACE`]).
    let mut last_event = Instant::now();
    // Which read of its transcript each session's stream is in ([`Checkpoint::generation`]):
    // one that changes under the same stream started over from the beginning of a transcript
    // replaced or cut short under it, which the line reader says, as positions can't (the new
    // content's first line may end past where the old content was read to).
    // ponytail: kept for every session seen, as `events()` keeps its handles.
    let mut reads: HashMap<SessionId, u32> = HashMap::new();
    let mut batch = Batch::default();

    loop {
        waiting.send_if_modified(|waiting| {
            std::mem::replace(waiting, batch.due.is_some()) != batch.due.is_some()
        });
        let batch_due = batch.due;
        // When a session's rows waiting for a timestamp may be stored with capture time.
        let quiet_from = last_event;
        let due_of =
            move |seen: Instant| (quiet_from + grace).min(seen + grace * UNTIMED_GRACE_BUSY);
        let due = untimed.values().map(|(seen, _)| due_of(*seen)).min();
        tokio::select! {
            // A line already read goes first, as it may give them their timestamp.
            biased;
            ev = events.next() => {
                let Some(ev) = ev else { break };
                last_event = Instant::now();
                let SessionEvent { session, checkpoint, message } = match ev {
                    Ok(ev) => ev,
                    Err(e) => {
                        tracing::warn!(?e, "capture error");
                        continue;
                    }
                };
                let line = async {
                    let opened = opened.lock().remove(&session);
                    #[cfg(test)]
                    if sink.hook(super::hooks::Point::Capturing).await == super::hooks::Fault::Panic
                    {
                        std::panic::panic_any(super::hooks::INJECTED_PANIC);
                    }
                    let read = reads.insert(session.clone(), checkpoint.generation);
                    // Setting up a session's bookkeeping reads what is stored of it.
                    if opened.is_some() || read.is_some_and(|read| read != checkpoint.generation) {
                        batch.store(sink, &enricher, &mut stuck, &mut held).await;
                    }
                    if let Some(from) = opened {
                        let start = Start::of(from, checkpoint);
                        // A new read retries whatever a failed append lost.
                        stuck.remove(&session);
                        untimed.remove(&session);
                        warm(sink, &mut enricher, &session, start).await;
                    } else if read.is_some_and(|read| read != checkpoint.generation) {
                        restarted(sink, &mut enricher, &mut stuck, &mut held, &mut untimed, &session)
                            .await;
                    }
                    let rows = enricher.capture(&session, &message);
                    if rows.is_empty() {
                        if enricher.has_untimed(&session) {
                            untimed.insert(session.clone(), (Instant::now(), checkpoint));
                        }
                        return;
                    }
                    untimed.remove(&session);
                    batch.push(session.clone(), rows, checkpoint);
                    if batch.is_due() {
                        batch.store(sink, &enricher, &mut stuck, &mut held).await;
                    }
                };
                if let Err(panic) = AssertUnwindSafe(line).catch_unwind().await {
                    tracing::error!(
                        panic = panic.message(),
                        ?kind,
                        %session,
                        "capturing an ai-session line panicked; passing over it"
                    );
                    // Its bookkeeping may be half set up (not warmed yet, or half captured): set
                    // up again from what the sidecar holds of the session, whichever read of its
                    // transcript this is, as the lines after this one follow what is stored. Rows
                    // waiting for a timestamp are stored first, as on a restart.
                    batch.store(sink, &enricher, &mut stuck, &mut held).await;
                    untimed.remove(&session);
                    let rows = enricher.finish(&session);
                    hold(sink, &mut held, &session, rows).await;
                    warm(sink, &mut enricher, &session, Start::Resumed).await;
                }
            }
            () = tokio::time::sleep_until(batch_due.unwrap_or_else(Instant::now)),
                if batch_due.is_some() =>
            {
                batch.store(sink, &enricher, &mut stuck, &mut held).await;
            }
            () = tokio::time::sleep_until(due.unwrap_or_else(Instant::now)), if due.is_some() => {
                batch.store(sink, &enricher, &mut stuck, &mut held).await;
                let now = Instant::now();
                let quiet: Vec<SessionId> =
                    untimed.iter().filter(|(_, (seen, _))| due_of(*seen) <= now).map(|(s, _)| s.clone()).collect();
                for session in quiet {
                    let Some((_, checkpoint)) = untimed.remove(&session) else { continue };
                    let rows = enricher.finish(&session);
                    store(sink, &enricher, &mut stuck, &mut held, &session, rows, checkpoint).await;
                }
            }
        }
    }
    batch.store(sink, &enricher, &mut stuck, &mut held).await;
}

/// Captured lines that wait to be stored together. A restart reads them again, because the
/// checkpoints of their sessions only move once they are stored.
#[derive(Default)]
struct Batch {
    rows: Vec<Message>,
    /// The session of each line, how many of `rows` it made, and the checkpoint past it.
    lines: Vec<(SessionId, usize, Checkpoint)>,
    /// When to store them. `None` while there are none.
    due: Option<Instant>,
}

impl Batch {
    fn push(&mut self, session: SessionId, rows: Vec<Message>, checkpoint: Checkpoint) {
        self.due.get_or_insert_with(|| Instant::now() + BATCH_WAIT);
        self.lines.push((session, rows.len(), checkpoint));
        self.rows.extend(rows);
    }

    fn is_due(&self) -> bool {
        self.rows.len() >= BATCH_ROWS || self.due.is_some_and(|due| due <= Instant::now())
    }

    /// Store the lines, and leave the batch empty.
    async fn store(
        &mut self,
        sink: &Sink,
        enricher: &MessageEnricher,
        stuck: &mut HashSet<SessionId>,
        held: &mut Held,
    ) {
        let Self { rows, lines, .. } = std::mem::take(self);
        // The rows that a session holds go before its new ones, which `store` sees to.
        if lines.len() > 1 && !lines.iter().any(|(session, ..)| held.contains_key(session)) {
            match append_all(sink, rows.clone()).await {
                Ok(_) => {
                    let checkpoints: HashMap<_, _> = lines
                        .into_iter()
                        .filter(|(session, ..)| !stuck.contains(session))
                        .map(|(session, _, checkpoint)| (enricher.handle(&session), checkpoint))
                        .collect();
                    if let Err(e) = sink.sidecar.set_checkpoints(checkpoints).await {
                        tracing::warn!(?e, "failed to record ai-session checkpoints");
                    }
                    return;
                }
                // One row can be the cause, so find out which sessions it affects.
                Err(e) => {
                    tracing::warn!(?e, "failed to capture ai-session messages; storing each alone");
                }
            }
        }
        let mut rows = rows.into_iter();
        for (session, count, checkpoint) in lines {
            let rows = rows.by_ref().take(count).collect();
            store(sink, enricher, stuck, held, &session, rows, checkpoint).await;
        }
    }
}

/// The read of `session` started over from the beginning of its transcript, which was replaced
/// in place (`atuin threads resume` switching it to another branch writes a new file over it) or cut
/// short: the line reader reads a file whose identity changed, or that shrank below what it had
/// read, again from its first byte, under the same stream, and says so on every line it reads
/// after ([`Checkpoint::generation`]).
///
/// Its bookkeeping is set up as for a read from the beginning: every line replays, so ordinals
/// of the lines keyed on their content count from 0 again, and those already stored resolve to
/// the rows they made (deduplicated by source id) instead of new rows under the next ordinals;
/// and no line of the new content follows a row of the old one. Rows the old content left
/// waiting for a timestamp are stored first with capture time, as a session gone quiet's are
/// ([`MessageEnricher::finish`]); their checkpoint is not, as it named the old content.
///
/// The old content is gone, so no read brings back a row of it whose append fails: such a row is
/// kept, as a failed append holds its line, and the session's checkpoint stays where it is until
/// a later append of the session stores it ([`Held`]). An append of the old content that failed
/// before the restart (its row, not kept, no read can bring back either) no longer holds the
/// checkpoint back: the new read is what a restart would read again.
async fn restarted(
    sink: &Sink,
    enricher: &mut MessageEnricher,
    stuck: &mut HashSet<SessionId>,
    held: &mut Held,
    untimed: &mut HashMap<SessionId, (Instant, Checkpoint)>,
    session: &SessionId,
) {
    tracing::debug!(%session, "ai-session transcript replaced or cut short; reading it again");
    untimed.remove(session);
    let rows = enricher.finish(session);
    hold(sink, held, session, rows).await;
    stuck.remove(session);
    warm(sink, enricher, session, Start::Beginning).await;
}

/// Each session's rows that no read of its transcript can bring back (see [`restarted`]) whose
/// append failed: kept, in order, until an append of them succeeds. While a session has any, its
/// checkpoint doesn't move.
pub(super) type Held = HashMap<SessionId, Vec<Message>>;

/// Append `rows` of `session` after those it holds already ([`Held`]), retrying those first;
/// whichever fails is held (again).
async fn hold(sink: &Sink, held: &mut Held, session: &SessionId, rows: Vec<Message>) {
    let pending = held.remove(session).unwrap_or_default();
    let mut failed = Vec::new();
    for msg in pending.into_iter().chain(rows) {
        if let Err(e) = append(sink, msg.clone()).await {
            tracing::warn!(?e, %session, "failed to capture ai-session message; holding it");
            failed.push(msg);
        }
    }
    if !failed.is_empty() {
        held.insert(session.clone(), failed);
    }
}

/// Append a session's rows, then checkpoint just past the line that completed them unless an
/// append failed, or the session holds rows no read can bring back ([`Held`]), which are retried
/// first.
///
/// A row refused because the store is unavailable (see [`Sink::append_live`]) pauses the listener
/// until the store is ready again (a rebuild succeeding), then is retried, so the line is neither
/// lost nor checkpointed past meanwhile. Should the store stay unavailable, a restart re-reads it
/// from the checkpoint.
pub(super) async fn store(
    sink: &Sink,
    enricher: &MessageEnricher,
    stuck: &mut HashSet<SessionId>,
    held: &mut Held,
    session: &SessionId,
    rows: Vec<Message>,
    checkpoint: Checkpoint,
) {
    if held.contains_key(session) {
        hold(sink, held, session, Vec::new()).await;
    }
    for msg in rows {
        if let Err(e) = append(sink, msg).await {
            tracing::warn!(?e, "failed to capture ai-session message");
            stuck.insert(session.clone());
        }
    }
    if stuck.contains(session) || held.contains_key(session) {
        return;
    }
    if let Err(e) = sink.sidecar.set_checkpoint(&enricher.handle(session), checkpoint).await {
        tracing::warn!(?e, "failed to record ai-session checkpoint");
    }
}

/// Append `msg`, waiting (not retrying hot) for the store to be ready whenever it is refused as
/// unavailable. Gives up only if the store's state can no longer change (the facade is gone).
pub(super) async fn append(sink: &Sink, msg: Message) -> Result<Appended, AppendError> {
    Ok(append_all(sink, vec![msg]).await?[0])
}

/// [`append`] all of `msgs`, or none.
async fn append_all(sink: &Sink, msgs: Vec<Message>) -> Result<Vec<Appended>, AppendError> {
    let mut state = sink.state.clone();
    loop {
        match sink.append_live(msgs.clone()).await {
            Err(AppendError::Unavailable) => {
                tracing::debug!("ai-session store unavailable; capture paused until it is ready");
                if state.wait_for(|state| *state == StoreState::Ready).await.is_err() {
                    return Err(AppendError::Unavailable);
                }
            }
            appended => return appended,
        }
    }
}

/// Where a fresh read of a session starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Start {
    Beginning,
    /// Just past the checkpoint it was handed, which still named its item.
    Resumed,
}

impl Start {
    /// Where a read handed `from` started, told by the checkpoint of the first event it yields.
    ///
    /// A session reads on from `from` only while `from` still names its item, and otherwise from
    /// its beginning; it does not say which. Positions only grow within one read -- a line's end
    /// offset past the line before it, a row's `seq` past the row before it -- so an event of a
    /// resumed read always lies strictly past `from`. A first event at or before `from` is
    /// therefore the beginning, as is any read handed no checkpoint at all.
    ///
    /// The converse is not exact from positions alone: a source rewritten so that its first item
    /// now ends past `from` (a first line longer than the old checkpoint's offset; an opencode
    /// aggregate recreated whose first row with a message has a greater `seq`) is read from its
    /// beginning but would be taken for a resume. A transcript's reader says when it started
    /// over ([`Checkpoint::generation`]: it found `from` no longer naming its line, or the file
    /// replaced or cut short under it), so only opencode's is left to the positions. That errs
    /// on the safe side: the bookkeeping is then warmed from rows of the old content, so a
    /// re-read id-less line that matches one of them is stored again under the next ordinal
    /// rather than deduplicated. The other mistake, a resume taken for the beginning, would
    /// reset the ordinals and silently drop genuinely new repeats of earlier lines, and cannot
    /// happen: a reader only says it started over when it did.
    pub(super) fn of(from: Option<Checkpoint>, first: Checkpoint) -> Self {
        match from {
            Some(from) if first.generation == 0 && first.at > from.at => Self::Resumed,
            _ => Self::Beginning,
        }
    }
}

/// The checkpoint handed to each session `events()` has (re)opened and not yielded from since.
type Opened = Arc<Mutex<HashMap<SessionId, Option<Checkpoint>>>>;

/// Set a session's bookkeeping up for a fresh read of its transcript from what the sidecar holds
/// of it: for one read from the beginning, whose every line replays, only its stored parent
/// ([`MessageEnricher::begin`]); for one resumed past its start, which replays none of the lines
/// before it, everything they set up ([`MessageEnricher::resume`]).
///
/// The sidecar is read as capture's dedup gate reads it: with the store ready, under capture's
/// locks (see [`Sink::lock_ready`]), waiting out a rebuild or a forget of this host's rows, and
/// pausing while the store is unavailable. Read while a wipe had emptied it and no replay had
/// refilled it yet, the bookkeeping would be warmed from a sidecar missing the session's rows:
/// identical id-less lines would count from ordinal 0 again, so a genuinely new one would take
/// the id of one stored before and be dropped as its duplicate, and rows would be pushed (and
/// synced) with the session's title, parent or last timestamp missing. Read whole under the
/// locks, it is also never half from before a wipe and half from after.
///
/// For the same reason a warm-up whose repair or any read fails is not taken as a partial (or
/// empty) view: it releases the locks, waits a backoff and warms up again, until it has every
/// read, as capture waits out an unavailable store rather than read past it. Nothing of the
/// session is captured (or checkpointed) meanwhile, so no line is lost; a sidecar that keeps
/// failing holds this harness's capture, as an unavailable store does.
///
/// A wipe after the warm-up does not make it stale: the replay that ends it restores every row
/// of the session from the record store, which is all the warm-up read, along with the rows
/// capture pushed since, which the enricher has counted itself.
pub(super) async fn warm(
    sink: &Sink,
    enricher: &mut MessageEnricher,
    session: &SessionId,
    start: Start,
) {
    enricher.restart(session);
    let backoff = sink.warm_backoff();
    let mut state = sink.state.clone();
    let mut failures = 0;
    loop {
        let Ok(locks) = sink.lock_ready().await else {
            tracing::debug!(%session, "ai-session store unavailable; warm-up paused until ready");
            if state.wait_for(|state| *state == StoreState::Ready).await.is_err() {
                // The store's state can no longer change: nothing will be appended either.
                return;
            }
            continue;
        };
        match warm_once(sink, enricher, session, start, locks).await {
            Ok(()) => return,
            Err(e) => {
                failures += 1;
                let delay = backoff.delay(failures);
                tracing::warn!(
                    ?e,
                    %session,
                    ?delay,
                    "failed to warm an ai-session up from the sidecar; retrying"
                );
                tokio::time::sleep(delay).await;
            }
        }
    }
}

/// One try of [`warm`], holding capture's `locks`: `session`'s bookkeeping set up in `enricher`
/// for a read starting at `start`, or the error that kept it from being read. An import reads each
/// session from its start this way too, so its rows name the parent capture's would.
pub(super) async fn warm_once(
    sink: &Sink,
    enricher: &mut MessageEnricher,
    session: &SessionId,
    start: Start,
    locks: CaptureLocks,
) -> Result<(), WarmError> {
    let handle = enricher.handle(session);
    let Warmed {
        row,
        titles,
        last,
        synthetic,
    } = read_warm(sink, &handle, locks, start).await?;
    match start {
        Start::Beginning => enricher.begin(session, row.as_ref()),
        Start::Resumed => {
            enricher.resume(session, row.as_ref(), &titles, last.as_ref(), &synthetic);
        }
    }
    Ok(())
}

/// What a resumed session's warm-up reads from the sidecar.
pub(super) struct Warmed {
    pub(super) row: Option<Session>,
    pub(super) titles: Vec<TitleChange>,
    pub(super) last: Option<Message>,
    pub(super) synthetic: Vec<SourceId>,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum WarmError {
    #[error(transparent)]
    Repair(#[from] AppendError),
    #[error(transparent)]
    Read(#[from] DbError),
    #[cfg(test)]
    #[error("injected warm-up failure")]
    Injected,
}

/// Read what [`warm`] needs from the sidecar for a read starting at `start`, holding capture's
/// `locks` (released on return, whether the reads failed or not): for one from the beginning, the
/// session's row alone.
pub(super) async fn read_warm(
    sink: &Sink,
    handle: &HarnessSession,
    (mut pending, local): CaptureLocks,
    start: Start,
) -> Result<Warmed, WarmError> {
    // A row capture pushed but did not project is one of the session's the reads must see.
    #[cfg(test)]
    inject(sink, WarmStep::Repair).await?;
    sink.repair(&mut pending).await?;
    #[cfg(test)]
    inject(sink, WarmStep::Session).await?;
    let row = sink.sidecar.get_session(handle).await?;
    if start == Start::Beginning {
        return Ok(Warmed {
            row,
            titles: Vec::new(),
            last: None,
            synthetic: Vec::new(),
        });
    }
    #[cfg(test)]
    inject(sink, WarmStep::Last).await?;
    let last = sink.sidecar.last_message(handle).await?;
    #[cfg(test)]
    inject(sink, WarmStep::Synthetic).await?;
    let synthetic = sink.sidecar.source_ids_with_prefix(handle, SYNTHETIC).await?;
    #[cfg(test)]
    inject(sink, WarmStep::Titles).await?;
    let titles = sink.sidecar.title_changes(handle).await?;
    drop(local);
    drop(pending);
    Ok(Warmed {
        row,
        titles,
        last,
        synthetic,
    })
}

/// Fail the warm-up's `step` if the test hooks say so.
#[cfg(test)]
async fn inject(sink: &Sink, step: WarmStep) -> Result<(), WarmError> {
    match sink.hook(super::hooks::Point::WarmRead(step)).await {
        super::hooks::Fault::None => Ok(()),
        _ => Err(WarmError::Injected),
    }
}

/// The checkpoint stored for a session, if any; the session checks it against its source itself.
async fn checkpoint_of(sink: &Sink, kind: HarnessKind, session: &SessionId) -> Option<Checkpoint> {
    sink.sidecar.checkpoint(&handle_of(kind, session)).await.unwrap_or_else(|e| {
        tracing::warn!(?e, %session, "failed to read ai-session checkpoint; reading from the start");
        None
    })
}

fn handle_of(kind: HarnessKind, session: &SessionId) -> HarnessSession {
    HarnessSession {
        harness: kind,
        session: NativeSessionId::from(session.to_string()),
    }
}

impl Drop for SessionCaptureEngine {
    fn drop(&mut self) {
        for listener in &self.listeners {
            listener.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use atuin_common::path::PathBufExt as _;
    use rstest::rstest;

    use super::*;

    const fn at(at: u64) -> Checkpoint {
        Checkpoint {
            at,
            digest: 7,
            generation: 0,
        }
    }

    async fn sink() -> Sink {
        use atuin_client::ai_session::{AiSessionDatabase, AiSessionStore};
        use atuin_client::record::sqlite_store::SqliteStore;
        use atuin_common::encryption::paseto_v4::Key;
        use atuin_domain::record::HostId;

        let store = SqliteStore::in_memory(super::super::NOP_STORE_TIMEOUT).await.unwrap();
        let records = AiSessionStore::builder()
            .store(store)
            .host_id(HostId(atuin_common::utils::uuid_v7()))
            .key(Key::generate())
            .build();
        Sink::new(records, AiSessionDatabase::in_memory().await.unwrap())
    }

    /// After a restart the session still knows every source's title: a generated title, then
    /// a name, then the name cleared once capture resumed, shows the generated title again.
    #[rstest]
    #[tokio::test]
    async fn a_resumed_session_falls_back_to_a_title_from_before_the_restart() {
        let sink = sink().await;
        let session = SessionId::from("s1".to_owned());
        let line = |raw: serde_json::Value| AnyMessage::Ccode(serde_json::from_value(raw).unwrap());
        let title = |kind: &str, field: &str, text: &str| {
            line(serde_json::json!({"type": kind, (field): text, "sessionId": "s1"}))
        };

        let mut before = MessageEnricher::new(HarnessKind::ClaudeCode);
        for m in [
            line(serde_json::json!({
                "type": "user", "uuid": "u0", "sessionId": "s1",
                "timestamp": "2026-09-18T10:00:00Z", "message": {"role": "user", "content": "hi"},
            })),
            title("ai-title", "aiTitle", "Draft"),
            title("custom-title", "customTitle", "Mine"),
        ] {
            for row in before.capture(&session, &m) {
                sink.append(row).await.unwrap();
            }
        }

        let mut after = MessageEnricher::new(HarnessKind::ClaudeCode);
        warm(&sink, &mut after, &session, Start::Resumed).await;
        let cleared =
            after.capture(&session, &title("custom-title", "customTitle", "")).pop().unwrap();
        assert_eq!(cleared.session_title.as_deref(), Some("Draft"));
    }

    /// A live transcript of untimed lines alone (a Claude Code title line) is stored, and
    /// checkpointed past, once it has been quiet for the grace period -- not only when the
    /// daemon stops.
    #[rstest]
    #[tokio::test]
    async fn a_quiet_session_of_untimed_lines_is_stored() {
        const GRACE: Duration = Duration::from_millis(300);
        let sink = sink().await;
        let session = SessionId::from("s1".to_owned());
        let handle = handle_of(HarnessKind::ClaudeCode, &session);
        let title = AnyMessage::Ccode(
            serde_json::from_value(serde_json::json!({
                "type": "ai-title", "aiTitle": "Draft", "sessionId": "s1",
            }))
            .unwrap(),
        );
        let (tx, rx) = futures::channel::mpsc::unbounded();
        tx.unbounded_send(Ok(SessionEvent {
            session,
            checkpoint: at(40),
            message: title,
        }))
        .unwrap();

        let sent = Instant::now();

        let opened = Opened::default();
        let waiting = watch::Sender::new(false);
        let run = capture(HarnessKind::ClaudeCode, &sink, rx, &opened, &waiting, GRACE);
        let check = async {
            let row = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    if let Some(row) = sink.sidecar.get_session(&handle).await.unwrap() {
                        return row;
                    }
                    tokio::time::sleep(GRACE / 10).await;
                }
            })
            .await
            .expect("never stored");
            assert!(sent.elapsed() >= GRACE, "flushed early");
            assert_eq!(row.title.as_deref(), Some("Draft"));
            drop(tx);
        };
        tokio::join!(run, check);
        // Checkpointed once the row is stored, by the time capture ends.
        assert_eq!(sink.sidecar.checkpoint(&handle).await.unwrap(), Some(at(40)));
    }

    /// Rows waiting for a timestamp wait while the harness's capture is busy with other
    /// sessions, however long a backlog takes past the grace period: the session's next line,
    /// once it comes, gives them its time, rather than capture time.
    #[rstest]
    #[tokio::test]
    async fn untimed_rows_wait_out_a_busy_capture_for_a_timestamp() {
        const GRACE: Duration = Duration::from_millis(200);
        let sink = sink().await;
        let line = |raw: &str| AnyMessage::Ccode(serde_json::from_str(raw).unwrap());
        let event = |session: &str, end, raw: &str| {
            Ok(SessionEvent {
                session: SessionId::from(session.to_owned()),
                checkpoint: at(end),
                message: line(raw),
            })
        };
        let (tx, rx) = futures::channel::mpsc::unbounded();
        tx.unbounded_send(event("s1", 40, &title("mine"))).unwrap();

        let opened = Opened::default();
        let waiting = watch::Sender::new(false);
        let run = capture(HarnessKind::ClaudeCode, &sink, rx, &opened, &waiting, GRACE);
        let feed = async {
            // Another session's lines, well past the grace period.
            for n in 0..8 {
                tokio::time::sleep(GRACE / 2).await;
                tx.unbounded_send(event("s2", 100 * (n + 1), &turn(&format!("o{n}"), None, 1)))
                    .unwrap();
            }
            tx.unbounded_send(event("s1", 200, &turn("u1", None, 7))).unwrap();
            drop(tx);
        };
        tokio::join!(run, feed);

        let handle = handle_of(HarnessKind::ClaudeCode, &SessionId::from("s1".to_owned()));
        let rows: Vec<Message> =
            futures::TryStreamExt::try_collect(sink.sidecar.messages(&handle)).await.unwrap();
        let u1 = rows.iter().find(|row| row.source_id.as_ref() == "u1").expect("u1 stored");
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.timestamp == u1.timestamp), "{rows:?}");
    }

    /// Counts the pushes to the record store, and panics the first `fail` of them.
    #[derive(Debug, Default)]
    struct Pushes {
        count: AtomicUsize,
        fail: usize,
    }

    impl super::super::hooks::Hooks for Pushes {
        fn at(
            &self,
            point: super::super::hooks::Point,
        ) -> futures::future::BoxFuture<'_, super::super::hooks::Fault> {
            use super::super::hooks::{Fault, Point};

            let panic = point == Point::CapturePushing
                && self.count.fetch_add(1, Ordering::SeqCst) < self.fail;
            Box::pin(async move {
                if panic {
                    Fault::Panic
                } else {
                    Fault::None
                }
            })
        }
    }

    /// Lines that are ready together are stored together. If that fails, each is stored alone, so
    /// that only a line that fails again holds its session's checkpoint back.
    #[rstest]
    #[case::together(0, 2, [Some(at(298)), Some(at(299))])]
    #[case::one_failure(1, 1 + 256 + 1, [Some(at(298)), Some(at(299))])]
    #[case::a_line_that_fails_alone(2, 1 + 256 + 1, [None, Some(at(299))])]
    #[tokio::test]
    async fn a_backlog_is_stored_in_batches(
        #[case] fail: usize,
        #[case] pushes: usize,
        #[case] checkpoints: [Option<Checkpoint>; 2],
    ) {
        const LINES: u64 = 300;
        let mut sink = sink().await;
        let counted = Arc::new(Pushes {
            fail,
            ..Pushes::default()
        });
        sink.hooks = Some(counted.clone());
        let name = |n: u64| SessionId::from(format!("s{}", n % 2));
        let events = (0..LINES).map(|n| {
            Ok(SessionEvent {
                session: name(n),
                checkpoint: at(n),
                message: AnyMessage::Ccode(
                    serde_json::from_str(&turn(&format!("u{n}"), None, 1)).unwrap(),
                ),
            })
        });
        let waiting = watch::Sender::new(false);
        let events = futures::stream::iter(events);
        let opened = Opened::default();
        capture(HarnessKind::ClaudeCode, &sink, events, &opened, &waiting, UNTIMED_GRACE).await;

        assert_eq!(counted.count.load(Ordering::SeqCst), pushes);
        let mut stored = 0;
        for (n, checkpoint) in (0..).zip(checkpoints) {
            let handle = handle_of(HarnessKind::ClaudeCode, &name(n));
            assert_eq!(sink.sidecar.checkpoint(&handle).await.unwrap(), checkpoint);
            let rows: Vec<Message> =
                futures::TryStreamExt::try_collect(sink.sidecar.messages(&handle)).await.unwrap();
            stored += rows.len();
        }
        assert_eq!(stored, 300 - fail.saturating_sub(1));
    }

    /// A line is not held back until another one comes, and a session that is read again meanwhile
    /// starts after it.
    #[rstest]
    #[tokio::test]
    async fn a_session_read_again_starts_after_the_lines_that_waited() {
        let sink = sink().await;
        let session = SessionId::from("s1".to_owned());
        let waiting = watch::Sender::new(false);
        let message = AnyMessage::Ccode(serde_json::from_str(&turn("u1", None, 1)).unwrap());
        let line = futures::stream::iter([Ok(SessionEvent {
            session: session.clone(),
            checkpoint: at(40),
            message,
        })]);
        let from = Mutex::new(None);
        let again = futures::stream::once(async {
            let receiver = waiting.subscribe();
            assert!(*receiver.borrow(), "the line waits");
            let kind = HarnessKind::ClaudeCode;
            *from.lock() = checkpoint_once_stored(&sink, receiver, kind, &session).await;
        })
        .filter_map(|()| futures::future::ready(None));
        let (events, opened) = (line.chain(again), Opened::default());
        let run = capture(HarnessKind::ClaudeCode, &sink, events, &opened, &waiting, UNTIMED_GRACE);
        tokio::time::timeout(Duration::from_secs(30), run).await.expect("capture hangs");
        assert_eq!(*from.lock(), Some(at(40)));
    }

    /// Panics the handling of the first line capture handles.
    #[derive(Debug, Default)]
    struct PanicOnce(std::sync::atomic::AtomicBool);

    impl super::super::hooks::Hooks for PanicOnce {
        fn at(
            &self,
            point: super::super::hooks::Point,
        ) -> futures::future::BoxFuture<'_, super::super::hooks::Fault> {
            use super::super::hooks::{Fault, Point};

            let panic = point == Point::Capturing && !self.0.swap(true, Ordering::SeqCst);
            Box::pin(async move {
                if panic {
                    Fault::Panic
                } else {
                    Fault::None
                }
            })
        }
    }

    /// A line whose capture panics is passed over: the harness's capture goes on, and stores
    /// and checkpoints past it.
    #[rstest]
    #[tokio::test]
    async fn a_line_whose_capture_panics_is_passed_over() {
        let mut sink = sink().await;
        sink.hooks = Some(Arc::new(PanicOnce::default()));
        let session = SessionId::from("s1".to_owned());
        let handle = handle_of(HarnessKind::ClaudeCode, &session);
        let (tx, rx) = futures::channel::mpsc::unbounded();
        for (end, raw) in [(100, turn("u1", None, 1)), (200, turn("u2", Some("u1"), 2))] {
            tx.unbounded_send(Ok(SessionEvent {
                session: session.clone(),
                checkpoint: at(end),
                message: AnyMessage::Ccode(serde_json::from_str(&raw).unwrap()),
            }))
            .unwrap();
        }
        drop(tx);

        let waiting = watch::Sender::new(false);
        capture(HarnessKind::ClaudeCode, &sink, rx, &Opened::default(), &waiting, UNTIMED_GRACE)
            .await;
        assert_eq!(stored(&sink).await, ["u2"]);
        assert_eq!(sink.sidecar.checkpoint(&handle).await.unwrap(), Some(at(200)));
    }

    /// A line whose capture panics before its resumed session is warmed up leaves the session to
    /// be warmed up by the next: an id-less line identical to one stored before the restart is
    /// stored under the next ordinal, not taken for that one and dropped.
    #[rstest]
    #[tokio::test]
    async fn a_session_whose_line_panicked_before_warming_up_is_warmed_up_by_the_next(
        #[values(0, 1)] generation: u32,
    ) {
        let mut sink = sink().await;
        let session = SessionId::from("s1".to_owned());
        let handle = handle_of(HarnessKind::ClaudeCode, &session);
        let line = |raw: &str| AnyMessage::Ccode(serde_json::from_str(raw).unwrap());
        // Captured before the restart: a turn, then a title line.
        let mut before = MessageEnricher::new(HarnessKind::ClaudeCode);
        for raw in [turn("u1", None, 1), title("mine")] {
            for row in
                before.capture(&session, &line(&raw)).into_iter().chain(before.finish(&session))
            {
                sink.append(row).await.unwrap();
            }
        }
        sink.sidecar.set_checkpoint(&handle, at(100)).await.unwrap();
        sink.hooks = Some(Arc::new(PanicOnce::default()));

        let (tx, rx) = futures::channel::mpsc::unbounded();
        for (end, raw) in
            [(150, title("mine")), (200, title("mine")), (300, turn("u2", Some("u1"), 2))]
        {
            tx.unbounded_send(Ok(SessionEvent {
                session: session.clone(),
                // In a read started over (the transcript replaced under it), or not.
                checkpoint: Checkpoint {
                    generation,
                    ..at(end)
                },
                message: line(&raw),
            }))
            .unwrap();
        }
        drop(tx);
        let opened = Opened::default();
        opened.lock().insert(session.clone(), Some(at(100)));
        let waiting = watch::Sender::new(false);
        capture(HarnessKind::ClaudeCode, &sink, rx, &opened, &waiting, UNTIMED_GRACE).await;

        let ids = stored(&sink).await;
        let titles = ids.iter().filter(|id| id.starts_with(SYNTHETIC)).count();
        assert_eq!(titles, 2, "the title line after the panic is a new row: {ids:?}");
    }

    /// A harness's listener is started again, after a backoff, however it stopped: panicked,
    /// failed (its sessions not there yet) or ended.
    #[rstest]
    #[tokio::test]
    async fn a_listener_is_started_again_however_it_stops() {
        let runs = Arc::new(AtomicUsize::new(0));
        let listen = {
            let runs = runs.clone();
            move || {
                let run = runs.fetch_add(1, Ordering::SeqCst);
                async move {
                    match run {
                        0 => panic!("listener panicked"),
                        1 => Err(RuntimeError::NotFound("/nowhere".into())),
                        2 => Ok(()),
                        _ => futures::future::pending().await,
                    }
                }
            }
        };
        let supervised = supervise(HarnessKind::ClaudeCode, listen, Duration::from_millis(1));
        let started = async {
            while runs.load(Ordering::SeqCst) < 4 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                () = supervised => unreachable!("supervision never ends"),
                () = started => {}
            }
        })
        .await
        .expect("the listener was not started again");
    }

    /// Byte offsets and row seqs alike: only a first event strictly past the checkpoint handed
    /// to the read, in the reader's first read of the source, is a resume.
    #[rstest]
    #[case::no_checkpoint(None, at(40), Start::Beginning)]
    #[case::first_item_before_it(Some(at(100)), at(40), Start::Beginning)]
    #[case::first_item_is_it(Some(at(100)), at(100), Start::Beginning)]
    #[case::next_item(Some(at(100)), at(160), Start::Resumed)]
    #[case::first_row_seq_zero(Some(at(0)), at(0), Start::Beginning)]
    #[case::next_row_seq(Some(at(4)), at(5), Start::Resumed)]
    #[case::started_over_by_the_reader(Some(at(100)), Checkpoint { generation: 1, ..at(160) },
        Start::Beginning)]
    fn a_read_resumed_only_when_its_first_event_is_past_its_checkpoint(
        #[case] from: Option<Checkpoint>,
        #[case] first: Checkpoint,
        #[case] expected: Start,
    ) {
        assert_eq!(Start::of(from, first), expected);
    }

    fn line(uuid: &str) -> String {
        serde_json::json!({
            "type": "user", "uuid": uuid, "sessionId": "s1",
            "timestamp": "2026-09-18T10:00:00Z",
            "message": {"role": "user", "content": "hi"},
        })
        .to_string()
            + "\n"
    }

    /// Where a read of the transcript at `path` handed `from` starts, as the engine tells it.
    async fn start_of(path: &std::path::Path, from: Option<Checkpoint>) -> Start {
        use atuin_common::harnesstools::ccode::session::CcodeSession;
        use atuin_common::harnesstools::session::Session as _;

        let session = CcodeSession::open(
            SessionId::from("s1".to_owned()),
            path.to_owned(),
            BlockingPool::new(std::num::NonZeroUsize::MIN),
        );
        let events = session.messages_from(from);
        futures::pin_mut!(events);
        let (first, _) = events.next().await.unwrap().unwrap();
        Start::of(from, first)
    }

    /// Fails the next this many captures, before their push (as a panic does).
    #[derive(Debug)]
    struct FailCaptures(std::sync::atomic::AtomicUsize);

    impl super::super::hooks::Hooks for FailCaptures {
        fn at(
            &self,
            point: super::super::hooks::Point,
        ) -> futures::future::BoxFuture<'_, super::super::hooks::Fault> {
            use std::sync::atomic::Ordering;

            use super::super::hooks::{Fault, Point};

            let fail = point == Point::CapturePushing
                && self
                    .0
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                    .is_ok();
            Box::pin(async move {
                if fail {
                    Fault::Panic
                } else {
                    Fault::None
                }
            })
        }
    }

    /// A transcript replaced under its read leaves rows waiting for a timestamp, stored then;
    /// one whose append fails can't be read again (its line is gone), so it is held, and retried
    /// with the session's next rows, and the checkpoint doesn't move past it until it is stored.
    #[rstest]
    #[tokio::test]
    async fn a_row_of_a_replaced_transcript_that_fails_to_store_is_held_until_stored() {
        let mut sink = sink().await;
        sink.hooks = Some(Arc::new(FailCaptures(2.into())));
        let session = SessionId::from("s1".to_owned());
        let handle = handle_of(HarnessKind::ClaudeCode, &session);
        let line = |raw: &str| AnyMessage::Ccode(serde_json::from_str(raw).unwrap());
        let mut enricher = MessageEnricher::new(HarnessKind::ClaudeCode);
        // A title before any timestamp: it waits for one.
        assert!(enricher.capture(&session, &line(&title("mine"))).is_empty());
        assert!(enricher.has_untimed(&session));
        let (mut stuck, mut held, mut untimed) = (HashSet::new(), Held::new(), HashMap::new());

        restarted(&sink, &mut enricher, &mut stuck, &mut held, &mut untimed, &session).await;
        assert_eq!(held.get(&session).map(Vec::len), Some(1), "held, not dropped");
        assert!(stored(&sink).await.is_empty());

        // Retried first, failing again: the next row is stored, but not checkpointed past.
        let rows = enricher.capture(&session, &line(&turn("u1", None, 1)));
        store(&sink, &enricher, &mut stuck, &mut held, &session, rows, at(100)).await;
        assert_eq!(held.get(&session).map(Vec::len), Some(1));
        assert_eq!(stored(&sink).await, ["u1"]);
        assert_eq!(sink.sidecar.checkpoint(&handle).await.unwrap(), None);

        // Stored at last: the checkpoint moves on.
        let rows = enricher.capture(&session, &line(&turn("u2", Some("u1"), 2)));
        store(&sink, &enricher, &mut stuck, &mut held, &session, rows, at(200)).await;
        assert!(held.is_empty());
        let ids = stored(&sink).await;
        assert_eq!(ids.len(), 3, "{ids:?}");
        assert!(ids.iter().any(|id| id.starts_with(SYNTHETIC)), "the title: {ids:?}");
        assert_eq!(sink.sidecar.checkpoint(&handle).await.unwrap(), Some(at(200)));
    }

    /// The source ids stored for session `s1`, sorted.
    async fn stored(sink: &Sink) -> Vec<String> {
        use futures::TryStreamExt;

        let handle = handle_of(HarnessKind::ClaudeCode, &SessionId::from("s1".to_owned()));
        let rows: Vec<Message> = sink.sidecar.messages(&handle).try_collect().await.unwrap();
        let mut ids: Vec<String> = rows.into_iter().map(|m| m.source_id.to_string()).collect();
        ids.sort();
        ids
    }

    /// A transcript line of session `s1`: `uuid` hanging from `parent`, at second `at`.
    fn turn(uuid: &str, parent: Option<&str>, at: u32) -> String {
        said(uuid, parent, at, &format!("said {uuid}"))
    }

    /// [`turn`], saying `text`.
    fn said(uuid: &str, parent: Option<&str>, at: u32, text: &str) -> String {
        serde_json::json!({
            "type": "user", "uuid": uuid, "parentUuid": parent, "sessionId": "s1",
            "timestamp": format!("2026-09-18T10:00:{at:02}Z"),
            "message": {"role": "user", "content": text},
        })
        .to_string()
            + "\n"
    }

    fn title(text: &str) -> String {
        serde_json::json!({"type": "custom-title", "customTitle": text, "sessionId": "s1"})
            .to_string()
            + "\n"
    }

    /// A captured transcript replaced in place (written out again along another branch, as
    /// `atuin threads resume` switching it does: a new file renamed over it, its title line kept) is
    /// read again from its start while it is followed: the rows already stored are not stored
    /// again (not even its title line, which capture keys on its content and counts), none is
    /// lost, the new branch's rows are stored, and the checkpoint is the new file's end, not a
    /// stale offset past it. Shrunk in place, it is read again from its start too. The line
    /// reader says it started over, so it is told even when the new file's first line ends past
    /// where the old one was read to, which no comparison of positions could tell from lines
    /// appended.
    #[rstest]
    #[case::renamed_over(false, false)]
    #[case::truncated_in_place(true, false)]
    #[case::renamed_over_with_a_first_line_past_what_was_read(false, true)]
    // Written over in place to longer than what was read (pi migrating a transcript on resume):
    // neither the file's identity nor its length tells.
    #[case::rewritten_in_place_past_what_was_read(true, true)]
    #[tokio::test]
    async fn a_followed_transcript_replaced_in_place_is_captured_once(
        #[case] in_place: bool,
        #[case] long_first_line: bool,
    ) {
        use atuin_common::harnesstools::ccode::session::CcodeSessions;
        use atuin_common::harnesstools::session::{Listener, Sessions};

        const WAIT: Duration = Duration::from_secs(20);
        let root = tempfile::tempdir().unwrap();
        let project = root.path().join("-work-proj");
        std::fs::create_dir(&project).unwrap();
        let path = project.joined("s1.jsonl");
        let old = turn("u1", None, 1)
            + &title("mine")
            + &turn("u2", Some("u1"), 2)
            + &turn("u4", Some("u2"), 3);
        std::fs::write(&path, &old).unwrap();

        let sink = Arc::new(sink().await);
        let sessions = CcodeSessions::builder()
            .root(root.path().to_path_buf())
            .pool(BlockingPool::new(std::num::NonZeroUsize::MIN))
            .build();
        let listener = Sessions::listener(&sessions).unwrap();
        let opened: Opened = Arc::default();
        let checkpoint = {
            let (sink, opened) = (sink.clone(), opened.clone());
            move |id: &SessionId| {
                let (sink, opened, id) = (sink.clone(), opened.clone(), id.clone());
                async move {
                    let from = checkpoint_of(&sink, HarnessKind::ClaudeCode, &id).await;
                    opened.lock().insert(id, from);
                    from
                }
            }
        };
        let events = Listener::events(listener, SystemTime::UNIX_EPOCH, checkpoint).map(|ev| {
            ev.map(|ev| SessionEvent {
                session: ev.session,
                checkpoint: ev.checkpoint,
                message: AnyMessage::Ccode(ev.message),
            })
        });
        let waiting = watch::Sender::new(false);
        let run = capture(HarnessKind::ClaudeCode, &sink, events, &opened, &waiting, UNTIMED_GRACE);
        let check = async {
            let settle = |want: usize| {
                let sink = &sink;
                async move {
                    tokio::time::timeout(WAIT, async {
                        while stored(sink).await.len() < want {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    })
                    .await
                    .expect("capture never stored the rows");
                }
            };
            settle(4).await;
            let before = stored(&sink).await;

            // Switched to the branch off u1 that another machine went on with: shorter than
            // what was read, and holding the title line again.
            let first = if long_first_line {
                // The same row (u1), its line now longer than all that was read of the old file.
                said("u1", None, 1, &"said u1 at length ".repeat(old.len()))
            } else {
                turn("u1", None, 1)
            };
            assert_eq!(first.len() > old.len(), long_first_line);
            let new = first + &title("mine") + &turn("u3", Some("u1"), 4);
            if in_place {
                std::fs::write(&path, &new).unwrap();
            } else {
                atuin_common::fs::replace(&path, new.as_bytes(), |_| true).unwrap();
            }
            settle(5).await;
            // Whatever else it would store, it has had the time to.
            tokio::time::sleep(Duration::from_millis(500)).await;

            let after = stored(&sink).await;
            let mut want = before.clone();
            want.push("u3".to_owned());
            want.sort();
            assert_eq!(after, want, "u2 and u4 stay; the title line is not stored twice");
            assert_eq!(after.iter().filter(|id| id.starts_with(SYNTHETIC)).count(), 1);
            let handle = handle_of(HarnessKind::ClaudeCode, &SessionId::from("s1".to_owned()));
            let at = sink.sidecar.checkpoint(&handle).await.unwrap().unwrap().at;
            assert_eq!(at, new.len() as u64, "checkpointed at the new file's end");
        };
        tokio::select! {
            () = run => panic!("capture ended"),
            () = check => {}
        }
    }

    /// Against a real transcript: a checkpoint that still names its line resumes; one the file
    /// was rewritten under, whatever the length of its first line, reads from the beginning.
    #[rstest]
    #[tokio::test]
    async fn a_transcript_read_is_told_resumed_only_past_a_checkpoint_that_holds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s1.jsonl");
        std::fs::write(&path, line("u1") + &line("u2")).unwrap();
        let first = line("u1");
        let from =
            Checkpoint::new(u64::try_from(first.len()).unwrap(), first.trim_end().as_bytes());

        assert_eq!(start_of(&path, None).await, Start::Beginning);
        assert_eq!(start_of(&path, Some(from)).await, Start::Resumed);

        std::fs::write(&path, line("v1") + &line("v2")).unwrap();
        assert_eq!(start_of(&path, Some(from)).await, Start::Beginning, "rewritten");

        std::fs::write(&path, line("x") + &line("u2")).unwrap();
        assert_eq!(start_of(&path, Some(from)).await, Start::Beginning, "shorter first line");

        // Its first line ends past the checkpoint, which no position could tell from a resume:
        // the reader says it started over.
        std::fs::write(&path, line(&"w".repeat(first.len())) + &line("u2")).unwrap();
        assert_eq!(start_of(&path, Some(from)).await, Start::Beginning, "longer first line");
    }
}
