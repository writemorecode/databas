//! Single-threaded deterministic execution. The only runnable events are
//! explicitly woken tasks, pending device operations and virtual timers.
//! No Tokio runtime, wall-clock timers or I/O workers are used. A seed
//! reproduces choices for the same program and initial state. Workloads must
//! not start external threads, consult real time or depend on hash iteration.
//!
//! Use `execute` to bootstrap a database with `io()`, `spawn` to submit
//! sessions and checkpoints, and `step` or `drain` to drive them. `restart`
//! forks the stable image *at that event*, so the old timeline can safely
//! finish and run destructors without affecting recovery in the new one.
//! Dropping the driver drops pending futures; it never drives asynchronous cleanup.
use crate::io::{Completion, Device, IoEngine, IoFuture, MemoryFs, Request};
use std::{
    cell::OnceCell,
    io,
    pin::Pin,
    rc::Rc,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};
use thiserror::Error;
use tokio::sync::oneshot;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    Open,
    Exists,
    Rename,
    SyncParent,
    Lock,
    Identity,
    Len,
    SetLen,
    Read,
    Write,
    Sync,
}
impl From<&Request> for Operation {
    fn from(request: &Request) -> Self {
        match request {
            Request::Open(..) => Self::Open,
            Request::Exists(..) => Self::Exists,
            Request::Rename(..) => Self::Rename,
            Request::SyncParent(..) => Self::SyncParent,
            Request::Lock(..) => Self::Lock,
            Request::Identity(..) => Self::Identity,
            Request::Len(..) => Self::Len,
            Request::SetLen(..) => Self::SetLen,
            Request::ReadAt(..) => Self::Read,
            Request::WriteAt(..) => Self::Write,
            Request::Sync(..) => Self::Sync,
        }
    }
}

/// One-shot fault on the next matching device event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    Fail(Operation, io::ErrorKind),
    /// A prefix reaches stable storage, then the write reports failure.
    TearWrite(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    Poll(usize),
    Io { id: u64, operation: Operation, fault: Option<Fault> },
    Timer { id: u64, tick: u64 },
}

#[derive(Debug, Error)]
pub enum SimulationError {
    #[error("simulation stalled at event {step} (seed {seed})")]
    Stalled { seed: u64, step: usize },
    #[error("simulation reached event limit at {step} (seed {seed})")]
    Limit { seed: u64, step: usize },
}

#[derive(Debug)]
struct Pending {
    id: u64,
    request: Request,
    reply: oneshot::Sender<io::Result<Completion>>,
}
#[derive(Debug)]
struct Timer {
    id: u64,
    tick: u64,
    reply: oneshot::Sender<()>,
}

#[derive(Debug, Default)]
struct Queue {
    next_id: u64,
    tick: u64,
    pending: Vec<Pending>,
    timers: Vec<Timer>,
    polling: Option<std::thread::ThreadId>,
}
impl Queue {
    fn id(&mut self) -> io::Result<u64> {
        if self.polling != Some(std::thread::current().id()) {
            return Err(io::Error::other("simulated I/O outside its driver"));
        }
        self.next_id += 1;
        Ok(self.next_id)
    }
}

#[derive(Debug, Default)]
pub struct SimulatedIoEngine(Mutex<Queue>);
impl SimulatedIoEngine {
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Delay a driver task without sleeping on the host. One tick normally
    /// elapses per action; idle simulations jump to the earliest timer.
    pub async fn sleep(&self, ticks: u64) -> io::Result<()> {
        let (reply, rx) = oneshot::channel();
        {
            let mut queue = self.queue();
            let tick = queue.tick.saturating_add(ticks);
            let id = queue.id()?;
            queue.timers.push(Timer { id, tick, reply });
        }
        rx.await.map_err(|_closed| io::Error::other("simulated timer canceled"))
    }
}
impl IoEngine for SimulatedIoEngine {
    fn submit(&self, request: Request) -> IoFuture<'_> {
        Box::pin(async move {
            let (reply, rx) = oneshot::channel();
            {
                let mut queue = self.queue();
                let id = queue.id()?;
                queue.pending.push(Pending { id, request, reply });
            }
            rx.await.map_err(|_closed| io::Error::other("simulated request canceled"))?
        })
    }
}

struct Ready(AtomicBool);
impl Wake for Ready {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}
struct Task {
    ready: Arc<Ready>,
    future: Pin<Box<dyn Future<Output = ()>>>,
}

/// SplitMix64 with fixed constants, independent of host RNG and library versions.
/// Use separate streams for scheduling, client scripts and fault selection.
pub struct Random(u64);

impl Random {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
        x ^ (x >> 31)
    }
}

pub struct Simulation {
    seed: u64,
    random: Random,
    tasks: Vec<Option<Task>>,
    io: Arc<SimulatedIoEngine>,
    fs: MemoryFs,
    trace: Vec<Event>,
    fault: Option<Fault>,
}

impl Simulation {
    pub fn new(seed: u64) -> Self {
        Self::with_files(seed, MemoryFs::simulated())
    }
    fn with_files(seed: u64, fs: MemoryFs) -> Self {
        Self {
            seed,
            random: Random(seed),
            tasks: Vec::new(),
            io: Arc::default(),
            fs,
            trace: Vec::new(),
            fault: None,
        }
    }
    /// No handles, outstanding operations or task state cross the power cut.
    pub fn restart(&self, seed: u64) -> Self {
        Self::with_files(seed, self.fs.restart())
    }
    pub fn io(&self) -> Arc<SimulatedIoEngine> {
        Arc::clone(&self.io)
    }
    pub fn trace(&self) -> &[Event] {
        &self.trace
    }
    pub fn inject(&mut self, fault: Fault) {
        self.fault = Some(fault);
    }
    pub fn spawn(&mut self, work: impl Future<Output = ()> + 'static) {
        self.tasks.push(Some(Task {
            ready: Arc::new(Ready(AtomicBool::new(true))),
            future: Box::pin(work),
        }));
    }
    /// Submit work and drive the entire workload to quiescence.
    pub fn execute<T: 'static>(
        &mut self,
        limit: usize,
        work: impl Future<Output = T> + 'static,
    ) -> Result<T, SimulationError> {
        let result = Rc::new(OnceCell::new());
        let output = Rc::clone(&result);
        self.spawn(async move {
            let _ = output.set(work.await);
        });
        self.drain(limit)?;
        Rc::into_inner(result).and_then(OnceCell::into_inner).ok_or_else(|| self.stalled())
    }
    fn stalled(&self) -> SimulationError {
        SimulationError::Stalled { seed: self.seed, step: self.trace.len() }
    }
    pub fn drain(&mut self, limit: usize) -> Result<(), SimulationError> {
        for _ in 0..limit {
            if self.step()?.is_none() {
                return Ok(());
            }
        }
        if self.idle() {
            return Ok(());
        }
        Err(SimulationError::Limit { seed: self.seed, step: self.trace.len() })
    }
    fn idle(&self) -> bool {
        let queue = self.io.queue();
        self.tasks.iter().all(Option::is_none)
            && queue.pending.is_empty()
            && queue.timers.is_empty()
    }

    /// Choose an action in stable task/submission order. Device effects are
    /// applied on this step, not when the request was first polled.
    pub fn step(&mut self) -> Result<Option<Event>, SimulationError> {
        if self.idle() {
            return Ok(None);
        }
        let ready: Vec<_> = self
            .tasks
            .iter()
            .enumerate()
            .filter_map(|(id, task)| task.as_ref()?.ready.0.load(Ordering::Acquire).then_some(id))
            .collect();
        let (requests, timers) = {
            let mut queue = self.io.queue();
            queue.tick = queue.tick.saturating_add(1);
            if ready.is_empty()
                && queue.pending.is_empty()
                && let Some(next) = queue.timers.iter().map(|t| t.tick).min()
            {
                queue.tick = queue.tick.max(next);
            }
            let due: Vec<_> = queue
                .timers
                .iter()
                .enumerate()
                .filter_map(|(i, t)| (t.tick <= queue.tick).then_some(i))
                .collect();
            (queue.pending.len(), due)
        };
        let count = ready.len() + requests + timers.len();
        if count == 0 {
            return Err(self.stalled());
        }
        let index = usize::try_from(self.random.next_u64() % count as u64).unwrap_or_default();
        let event = if let Some(&id) = ready.get(index) {
            let Some(task) = self.tasks[id].as_mut() else {
                return Err(self.stalled());
            };
            task.ready.0.store(false, Ordering::Release);
            let waker = Waker::from(Arc::clone(&task.ready));
            self.io.queue().polling = Some(std::thread::current().id());
            let result = task.future.as_mut().poll(&mut Context::from_waker(&waker));
            self.io.queue().polling = None;
            if result == Poll::Ready(()) {
                self.tasks[id] = None;
            }
            Event::Poll(id)
        } else if index < ready.len() + requests {
            let pending = self.io.queue().pending.remove(index - ready.len());
            self.complete(pending)
        } else {
            let mut queue = self.io.queue();
            let timer = queue.timers.remove(timers[index - ready.len() - requests]);
            let _ = timer.reply.send(());
            Event::Timer { id: timer.id, tick: queue.tick }
        };
        self.trace.push(event);
        Ok(Some(event))
    }
    fn complete(&mut self, pending: Pending) -> Event {
        let Pending { id, request, reply } = pending;
        let operation = Operation::from(&request);
        let fault = self.fault.take_if(|f| match f {
            Fault::Fail(target, _) => *target == operation,
            Fault::TearWrite(_) => operation == Operation::Write,
        });
        let result = match fault {
            None => Device::Memory(self.fs.clone()).execute(request),
            Some(Fault::Fail(_, kind)) => Err(kind.into()),
            Some(Fault::TearWrite(prefix)) => request.tear(prefix).map(|()| Completion::Done),
        };
        let _ = reply.send(result);
        Event::Io { id, operation, fault }
    }
}
