// Internal Implementation Details:
//
// Since mixing send and receive operations is rare, and the waker types for senders and receivers
// are different, we only implement `select` for receive operations.
//
// In `shared.rs`, `ChannelSharedSelect` is implemented for `ChannelShare<F>`
//
// ## SelectWaker
//
// `SelectWaker` is wrapped in an `Arc<SelectWaker>`, holding the actual waker
//
// ### RegistryMultiRecv
// - Requires `reg_waker()` to be called only once, so the `registered` flag is saved as `true`.
// - Provides `cancel_waker()`.
// - `RegistryMultiInner` maintains a `Vec<(channel_id, Arc<SelectWaker>)>`.
//   It does not remove the waker after waking it up.
// - When waking up `SelectWaker`, it saves its own `channel_id` into the `SelectWaker`'s hint.
// - The `is_empty` flag in `RegistryMulti` can be extended from `bool` to `u8` to represent three states:
//   `empty`, `has select`, and `without select`.
//
// ### RegistrySingle
// - Needs to re-register in every select loop, so `RecvHandle` saves `registered` as `false`.
// - `cancel_waker` is an empty implementation.
// - During registration, it clones the `ArcWaker` (generated at the start of the select flow inside `Arc<SelectWaker>`)
//   into `RegistrySingle`. A new method can be added to abstract this process.
//
// ### Select::drop
// - Unregister using `cancel_waker()` for all handles.
//
// ## Safety and Validation
// - `SelectResult` is returned to the user and contains a pointer of receiver to the slot.
// - If the user incorrectly uses a `SelectResult` from one channel on a different receiver,
//   this pointer address is checked, causing a panic to ensure safety.

use crate::flavor::{ChannelSharedSelect, Flavor, Token};
use crate::shared::{check_timeout, ChannelShared};
use crate::trace_log;
use crate::waker::WakerState;
use crate::waker_registry::SelectWaker;
use crate::{RecvError, RecvTimeoutError, Rx, TryRecvError};
use crossfire_utils::backoff::*;
use smallvec::SmallVec;
use std::cell::{Cell, UnsafeCell};
use std::fmt;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::marker::PhantomData;
use std::ops::Add;
use std::ptr::NonNull;
use std::sync::{atomic::Ordering::SeqCst, Arc};
use std::thread;
use std::time::{Duration, Instant};

/// The select interface only support select from receivers.
///
/// Tree Modes:
/// - [RR]
/// - [Biased]
/// - [Rand]
///
/// Usage:
/// - Adding: Call [Select::add] to wrap [Rx](crate::Rx) with [SelectEndpoint] to subscription events.
/// - Remove:
///   - Dropping a `SelectEndpoint` will remove subscription from `Select`, and close the original `Rx`
///   - You can also use `into()` to detach it from `Select` and convert back to original `Rx`
/// - call [Select::select] or [Select::select_timeout] and get [SelectResult]
///   - You can compare `SelectResult` with `SelectEndpoint` to match the channel ready to read
///   - Use [SelectEndpoint::read_result] to consume `SelectResult`, return the message on Ok.
///     - If all senders has dropped, it return RecvError, you should drop [SelectEndpoint], which will ubsuscribe from `Select`.
///     - **Warning**: If you don't remove disconnected receivers, the next select() will immediately return the same `SelectResult` again (which make cpu in busy loop).
///   - Will raise a panic if A `SelectResult` dropped without `read_result()`, because it is a logical error
///     that message would be lost and forever block the channel.
/// - `Select` object can be reused in a loop, if you keep its SelectEndpoint.
///
/// ## Example (casual select)
///
/// ```rust
///
/// use std::thread;
/// use crossfire::{mpsc, mpmc, Rx, select::Select};
///
/// let (tx1, rx1) = mpmc::bounded_blocking::<i32>(10);
/// let (tx2, rx2) = mpsc::unbounded_blocking::<usize>();
///
/// let _tx1 = tx1.clone();
/// thread::spawn(move || {
///     _tx1.send(100).expect("send");
/// });
///
/// let _tx2 = tx2.clone();
/// thread::spawn(move || {
///     _tx2.send(200).expect("send");
/// });
///
/// let select = Select::new_rand();
/// let rx1 = select.add(rx1);
/// let rx2 = select.add(rx2);
/// let res = select.select().unwrap();
/// if res == rx1 {
///     assert_eq!(rx1.read_result(res).unwrap(), 100i32);
/// } else if res == rx2 {
///     let v = rx2.read_result(res).unwrap();
///     assert!(v == 200 || v == 300);
/// }
///
/// drop(rx1);
///
/// // get the original rx
/// let rx2: Rx<_> = rx2.into();
///
/// // the registration in Select is now empty
/// assert!(select.select().is_err());
/// assert!(tx1.is_disconnected());
///
/// tx2.send(300).expect("send");
/// let v = rx2.try_recv().unwrap();
/// assert!(v == 200 || v == 300);
/// ```
///
/// ## Example (select in a loop)
///
/// ```rust
/// use crossfire::{mpmc, mpsc, RecvError};
/// use crossfire::select::Select;
///
/// let (tx1, rx1) = mpmc::bounded_blocking::<i32>(10);
/// let (tx2, rx2) = mpsc::bounded_blocking::<i32>(10);
///
/// // Send some messages
/// tx1.send(100).unwrap();
/// tx2.send(200).unwrap();
///
/// // Drop senders to simulate disconnection after messages are sent
/// drop(tx1);
/// drop(tx2);
///
/// let mut select = Select::new_rr();
/// let mut o_rx1 = Some(select.add(rx1));
/// let mut o_rx2 = Some(select.add(rx2));
///
/// // Loop until all channels are disconnected and removed from select
/// loop {
///     // When `select()` returns `Err(RecvError)`, it means all channels
///     // previously added to `select` have been disconnected or removed.
///     // In such a case, there's nothing left to select from, so we break.
///     match select.select() {
///         Ok(res) => {
///             // We have impl PartialEq for `Option<SelectEndpoint>`
///             if res == o_rx1 {
///                 match o_rx1.as_ref().unwrap().read_result(res) {
///                     Ok(val) => println!("Received from rx1: {}", val),
///                     Err(RecvError) => { // Now RecvError
///                         println!("rx1 disconnected, removing from select.");
///                         let _ = o_rx1.take(); // Remove disconnected receiver
///                     },
///                 }
///             } else {
///                 debug_assert_eq!(res, o_rx2);
///                 match o_rx2.as_ref().unwrap().read_result(res) {
///                     Ok(val) => println!("Received from rx2: {}", val),
///                     Err(RecvError) => { // Now RecvError
///                         println!("rx2 disconnected, removing from select.");
///                         let _ = o_rx2.take(); // Remove disconnected receiver
///                     }
///                 }
///             }
///         }
///         Err(RecvError) => {
///             println!("All channels disconnected or removed from select. Breaking loop.");
///             break;
///         },
///     };
///
///
/// }
/// ```
pub struct Select<M: SelectMode = RR> {
    _handlers: UnsafeCell<SmallVec<[RecvHandle<M::Slot>; 8]>>,
    waker: Arc<SelectWaker>,
    mode: M,
    // use a flag to check that whether there's unconsumed SelectResult.
    // because select() / try_select() cannot have `&mut self`
    clean: Cell<bool>,
}

unsafe impl<M: SelectMode> Send for Select<M> {}

pub trait SelectMode: SelectModePriv + fmt::Debug {
    fn new() -> Self;
}

trait SelectModePriv {
    type Slot: Default;

    fn begin(&self, limit: usize) -> usize;

    fn got(&self, rx: &RecvHandle<Self::Slot>, limit: usize);
}

/// Biased SelectMode, always try the first channel
pub struct Biased();

impl fmt::Debug for Biased {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Biased")
    }
}

impl SelectMode for Biased {
    #[inline(always)]
    fn new() -> Self {
        Self()
    }
}

impl SelectModePriv for Biased {
    type Slot = ();

    #[inline(always)]
    fn begin(&self, _limit: usize) -> usize {
        0
    }

    #[inline(always)]
    fn got(&self, _rx: &RecvHandle<Self::Slot>, _limit: usize) {}
}

/// Round-robin select mode with randomized initialization (suitable for loop)
///
/// It use weighted round-robin (which switch to next channel after 16 success)
pub struct RR {
    next: Cell<usize>,
}

impl fmt::Debug for RR {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RR")
    }
}

impl SelectMode for RR {
    #[inline(always)]
    fn new() -> Self {
        let mut hasher = DefaultHasher::new();
        Instant::now().hash(&mut hasher);
        thread::current().id().hash(&mut hasher);
        let mut seed = hasher.finish();
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        Self { next: Cell::new(seed as usize) }
    }
}

impl SelectModePriv for RR {
    type Slot = Cell<usize>;

    #[inline]
    fn begin(&self, limit: usize) -> usize {
        let idx = self.next.get();
        if idx < limit {
            idx
        } else {
            self.next.set(0);
            0
        }
    }

    #[inline]
    fn got(&self, rx: &RecvHandle<Self::Slot>, limit: usize) {
        let count = rx.slot_info.get().wrapping_add(1);
        rx.slot_info.set(count);
        if count & 15 > 0 {
        } else {
            let idx = self.next.get().wrapping_add(1);
            if idx < limit {
                self.next.set(idx);
            } else {
                self.next.set(0);
            }
        }
    }
}

/// Random SelectMode (suitable for oneshot select)
///
/// whhich generate a seed on each call
pub struct Rand();

impl fmt::Debug for Rand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Rand")
    }
}

impl SelectMode for Rand {
    #[inline(always)]
    fn new() -> Self {
        Self()
    }
}

impl SelectModePriv for Rand {
    type Slot = Cell<usize>;

    #[inline]
    fn begin(&self, limit: usize) -> usize {
        let mut hasher = DefaultHasher::new();
        Instant::now().hash(&mut hasher);
        thread::current().id().hash(&mut hasher);
        let mut seed = hasher.finish() as usize;
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % limit
    }

    #[inline]
    fn got(&self, _rx: &RecvHandle<Self::Slot>, _limit: usize) {}
}

impl Select<Biased> {
    #[inline]
    pub fn new_bised() -> Self {
        Self::new_with(Biased::new())
    }
}

impl Select<RR> {
    #[inline]
    pub fn new() -> Self {
        Self::new_with(RR::new())
    }

    #[inline]
    pub fn new_rr() -> Self {
        Self::new_with(RR::new())
    }
}

impl Select<Rand> {
    #[inline]
    pub fn new_rand() -> Self {
        Self::new_with(Rand::new())
    }
}

impl<M: SelectMode> Select<M> {
    #[inline]
    pub fn new_with(mode: M) -> Self {
        Self {
            mode,
            _handlers: UnsafeCell::new(SmallVec::new()),
            waker: Arc::new(SelectWaker::new()),
            clean: Cell::new(true),
        }
    }

    #[inline]
    fn handlers(&self) -> &mut SmallVec<[RecvHandle<M::Slot>; 8]> {
        unsafe { &mut *self._handlers.get() }
    }

    /// Add a channel receiver for watch, and return a [SelectEndpoint]
    ///
    /// # Panic
    ///
    /// Panic if there's previous unconsumed `SelectResult` exists.
    #[inline]
    pub fn add<'a, F: Flavor, R: Into<Rx<F>>>(&'a self, rx: R) -> SelectEndpoint<'a, F, M>
    where
        ChannelShared<F>: ChannelSharedSelect,
    {
        let rx: Rx<F> = rx.into();
        let shared_p = rx._shared;
        let shared = NonNull::from(rx.shared() as &dyn ChannelSharedSelect);
        std::mem::forget(rx);
        self.handlers().push(RecvHandle {
            registered: false,
            shared,
            channel: shared_p.as_ptr() as *const u8,
            slot_info: <M::Slot as Default>::default(),
        });
        SelectEndpoint { _shared: shared_p, _phan: Default::default(), sel: self }
    }

    /// Remove a channel receiver from watch
    #[inline]
    fn _remove<F: Flavor>(&self, channel_shared: NonNull<ChannelShared<F>>) -> Rx<F> {
        let channel_p = channel_shared.as_ptr() as *const u8;
        let handlers = self.handlers();
        if let Some(index) = handlers.iter().position(|h| h.channel == channel_p) {
            unsafe { channel_shared.as_ref().cancel_waker(&self.waker) };
            // Safety: recover Rx instance here, to avoid leak report during panic
            let rx = Rx::new(channel_shared);
            if self.clean.get() {
            } else {
                if !thread::panicking() {
                    panic!("Should not drop channel before existing SelectResult is consumed");
                }
            }
            handlers.remove(index);
            if !handlers.is_empty() {
                // unregister all to avoid wrong hint within SelectWaker
                for handler in handlers {
                    handler.registered = false;
                    unsafe { handler.shared.as_ref().cancel_waker(&self.waker) };
                }
            }
            rx
        } else {
            unreachable!();
        }
    }

    /// Attempts to select a message from any of the registered receivers without blocking.
    ///
    /// # Panic
    ///
    /// Panic if there's previous unconsumed `SelectResult` exists.
    ///
    /// # Return Value
    /// - `Ok(SelectResult)` if a message or close event is immediately available from any channel.
    ///    - NOTE: If a closed channel not removed from the registration, it will trigger an Ok
    ///      result immediately on the next select.
    /// - `Err(TryRecvError::Empty)` if no messages are ready, but at least one channel is still connected.
    /// - `Err(TryRecvError::Disconnected)` if all registered channels are removed from select.
    pub fn try_select<'a>(&'a self) -> Result<SelectResult<'a>, TryRecvError> {
        match self._try_select_begin() {
            Ok(idx) => {
                if let Some((token, channel)) = self._try_select(idx, true) {
                    return Ok(SelectResult { token, channel, _phan: Default::default() });
                }
                self.clean.set(true);
                Err(TryRecvError::Empty)
            }
            Err(()) => Err(TryRecvError::Disconnected),
        }
    }

    #[inline(always)]
    fn _try_select(&self, mut idx: usize, final_check: bool) -> Option<(Token, *const u8)> {
        let handlers = self.handlers();
        let len = handlers.len();
        debug_assert!(len > 0);
        for _ in 0..len {
            // Ensure idx is within bounds for the current iteration.
            if idx >= len {
                idx = 0;
            }
            // final_check=true also check if any channel is closed.
            if let Ok(res) = handlers[idx].try_select(final_check) {
                trace_log!("select ok idx={}", idx);
                self.mode.got(&handlers[idx], len);
                return Some(res);
            } else if final_check {
                trace_log!("select: final_check {}", idx);
            }
            idx += 1;
        }
        None
    }

    /// return Err(()) if there's no SelectEndpoint in it
    #[inline(always)]
    fn _try_select_begin(&self) -> Result<usize, ()> {
        let handlers = self.handlers();
        if !handlers.is_empty() {
            let clean = self.clean.take();
            assert!(clean, "cannot select again if previous SelectResult is not consumed");
            Ok(self.mode.begin(handlers.len()))
        } else {
            Err(())
        }
    }

    /// Blocking current thread and wait for message from multiple receivers or close event
    ///
    /// See [crate::select] document for usage
    ///
    /// # Panic
    ///
    /// Panic if there's previous unconsumed `SelectResult` exists.
    ///
    /// # Return conditions:
    ///
    /// - Return Ok(SelectResult) when one of the channel has result or close.
    /// - For closed channel, you have to remove the receiver from select, otherwise the select
    ///   will already return immediately.
    /// - If there's no handler left in it, will return RecvError
    pub fn select<'a>(&'a self) -> Result<SelectResult<'a>, RecvError> {
        match self._select_blocking(None) {
            Ok(res) => Ok(res),
            Err(true) => {
                self.clean.set(true);
                Err(RecvError)
            }
            _ => unreachable!(),
        }
    }

    /// Blocking current thread and wait with a timeout, for message from multiple receivers or close event
    ///
    /// See [crate::select] document for usage
    ///
    /// # Panic
    ///
    /// Panic if there's previous unconsumed `SelectResult` exists.
    ///
    /// # Return conditions:
    ///
    /// - Return Ok(SelectResult) when one of the channel has result or close.
    /// - For closed channel, you have to remove the receiver from select, otherwise the select
    ///   will already return immediately.
    /// - For Timeout returns RecvTimeoutError::Timeout;
    /// - If there's no handler left in it, will return RecvTimeoutError::Disconnected.
    pub fn select_timeout<'a>(
        &'a self, timeout: Duration,
    ) -> Result<SelectResult<'a>, RecvTimeoutError> {
        let deadline = Instant::now().add(timeout);
        match self._select_blocking(Some(deadline)) {
            Ok(res) => Ok(res),
            Err(true) => {
                self.clean.set(true);
                Err(RecvTimeoutError::Disconnected)
            }
            Err(false) => {
                self.clean.set(true);
                Err(RecvTimeoutError::Timeout)
            }
        }
    }

    #[inline(always)]
    fn _select_blocking<'a>(&'a self, deadline: Option<Instant>) -> Result<SelectResult<'a>, bool> {
        // Initial non-blocking check, respecting SelectMode
        match self._try_select_begin() {
            Ok(mut idx) => {
                if let Some((token, channel)) = self._try_select(idx, false) {
                    return Ok(SelectResult { token, channel, _phan: Default::default() });
                }
                let mut backoff = Backoff::from(BackoffConfig::detect());
                backoff.snooze();
                // If try_select returned None, we check if all handlers are gone.
                loop {
                    loop {
                        if let Some((token, channel)) = self._try_select(idx, false) {
                            return Ok(SelectResult { token, channel, _phan: Default::default() });
                        }
                        if backoff.snooze() {
                            break;
                        }
                    }
                    // init SelectWaker
                    self.waker.init_blocking();
                    // Register all handlers (handlers with `registered=true` may be skipped).
                    {
                        let handlers = self.handlers();
                        for (i, handler) in handlers.iter_mut().enumerate() {
                            handler.reg_waker(i, &self.waker);
                        }
                    }
                    // After registration, do another check, this time with final_check=true
                    if let Some((token, channel)) = self._try_select(idx, true) {
                        return Ok(SelectResult { token, channel, _phan: Default::default() });
                    }
                    trace_log!("select: park");
                    let mut state = WakerState::Init as u8;
                    while state < WakerState::Woken as u8 {
                        match check_timeout(deadline) {
                            Ok(None) => {
                                std::thread::park();
                            }
                            Ok(Some(dur)) => {
                                std::thread::park_timeout(dur);
                            }
                            Err(_) => {
                                return Err(false);
                            }
                        }
                        state = self.waker.get_waker_state(SeqCst);
                        trace_log!("select: unpark state={}", state);
                    }
                    // NOTE: there may be spurious wakeup, but since the SelectWaker is registered in
                    // wake up, first check the one with hint
                    idx = self.waker.get_hint();
                    trace_log!("select: hint idx {}", idx);
                }
            }
            Err(()) => return Err(true),
        }
    }
}

impl<M: SelectMode> fmt::Debug for Select<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Select{:?}", self.mode)
    }
}

struct RecvHandle<T> {
    shared: NonNull<dyn ChannelSharedSelect>,
    // If multi is true, the registration is persistent until cancel
    registered: bool,
    // for validate against unsafe usage
    channel: *const u8,
    slot_info: T,
}

impl<T> RecvHandle<T> {
    /// return Token and channel pointer, without the lifetime
    #[inline(always)]
    fn try_select(&self, final_check: bool) -> Result<(Token, *const u8), ()> {
        if let Some(token) = unsafe { self.shared.as_ref().try_select(final_check) } {
            return Ok((token, self.channel));
        }
        Err(())
    }

    #[inline(always)]
    fn reg_waker(&mut self, index: usize, global_waker: &Arc<SelectWaker>) {
        if !self.registered & unsafe { self.shared.as_ref().reg_waker(index, global_waker) } {
            trace_log!("select: reg waker");
            self.registered = true;
        }
    }
}

/// The result from [Select::select], use for calling `read_result()` on the receiver type, may contains event to receive or disconnected event
///
/// # Panics
///
/// Dropping a `SelectResult` without passing it to `read_result()` panics, because the message (or
/// the close event) would be lost.
///
/// See the example of select interface.
pub struct SelectResult<'a> {
    // for validation
    channel: *const u8,
    token: Token,
    _phan: PhantomData<&'a ()>,
}

impl<'a> fmt::Debug for SelectResult<'a> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SelectResult(from {:p})", self.channel)
    }
}

impl<'a> Drop for SelectResult<'a> {
    #[inline]
    fn drop(&mut self) {
        if !thread::panicking() {
            panic!("{:?} is dropped without read_result()", self);
        }
    }
}

impl<'a> SelectResult<'a> {
    /// Take the token without running the drop check.
    #[inline(always)]
    pub(crate) fn into_token(self) -> Token {
        let token = self.token.clone();
        std::mem::forget(self);
        token
    }

    /// Check if the result is for specified receiver
    #[inline]
    pub fn is_from<F: Flavor, M: SelectMode>(&'a self, rx: &SelectEndpoint<'_, F, M>) -> bool {
        self.channel == rx._shared.as_ptr() as *const u8
    }
}

impl<'a, F: Flavor, M: SelectMode> PartialEq<SelectEndpoint<'a, F, M>> for SelectResult<'a> {
    /// Short cut for [SelectResult::is_from()]
    #[inline]
    fn eq(&self, other: &SelectEndpoint<'_, F, M>) -> bool {
        self.is_from::<F, M>(other)
    }
}

impl<'a, F: Flavor, M: SelectMode> PartialEq<&SelectEndpoint<'a, F, M>> for SelectResult<'a> {
    /// Short cut for [SelectResult::is_from()]
    #[inline]
    fn eq(&self, other: &&SelectEndpoint<'_, F, M>) -> bool {
        self.is_from::<F, M>(other)
    }
}

impl<'a, F: Flavor, M: SelectMode> PartialEq<Option<SelectEndpoint<'a, F, M>>>
    for SelectResult<'a>
{
    /// Short cut for [SelectResult::is_from()]
    #[inline]
    fn eq(&self, other: &Option<SelectEndpoint<'_, F, M>>) -> bool {
        if let Some(ent) = other.as_ref() {
            self.is_from::<F, M>(ent)
        } else {
            false
        }
    }
}

/// A wrapper for Rx added into Select
///
/// Lifetime 'a holds immutable reference on Select
///
/// User cannot call try_recv on original channel.
/// On mpsc/spsc, this will prevent a double read from the same position
/// if user call try_recv before consuming SelectResult with read_result().
pub struct SelectEndpoint<'a, F: Flavor, M: SelectMode> {
    _shared: NonNull<ChannelShared<F>>,
    sel: &'a Select<M>,
    _phan: PhantomData<fn(&'a ())>,
}

unsafe impl<'a, F: Flavor, M: SelectMode> Send for SelectEndpoint<'a, F, M> where F::Item: Send {}

impl<'a, F: Flavor, M: SelectMode> SelectEndpoint<'a, F, M> {
    /// Read the message from `SelectResult`.
    ///
    /// use in comibination with [Select](crate::select::Select), guarantee non-blocking.
    ///
    /// # Panics
    ///
    /// Panics if SelectResult from other receiver is passed.
    #[inline(always)]
    pub fn read_result(&self, result: SelectResult<'_>) -> Result<F::Item, RecvError> {
        // NOTE: It's ok the SelectResult is null, read_with_token will return RecvError.
        // Because select we cannot remove the channel from Select
        assert_eq!(
            self._shared.as_ptr() as *const u8,
            result.channel,
            "invalid use select with another channel"
        );
        self.sel.clean.set(true);
        unsafe { self._shared.as_ref().read_with_token(result.into_token()) }
    }
}

impl<'a, F: Flavor, M: SelectMode> From<SelectEndpoint<'a, F, M>> for Rx<F> {
    fn from(this: SelectEndpoint<'a, F, M>) -> Rx<F> {
        let rx = this.sel._remove(this._shared);
        std::mem::forget(this);
        rx
    }
}

impl<'a, F: Flavor, M: SelectMode> fmt::Debug for SelectEndpoint<'a, F, M> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Rx{:p}", self._shared.as_ptr())
    }
}

impl<'a, F: Flavor, M: SelectMode> Drop for SelectEndpoint<'a, F, M> {
    #[inline]
    fn drop(&mut self) {
        let _rx = self.sel._remove(self._shared);
    }
}
