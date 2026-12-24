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

use super::SelectMode;
use crate::flavor::{ChannelSharedSelect, Flavor, Token};
use crate::shared::{check_timeout, ChannelShared};
use crate::trace_log;
use crate::waker::WakerState;
use crate::waker_registry::SelectWaker;
use crate::{RecvError, RecvTimeoutError, Rx, TryRecvError};
use crossfire_utils::backoff::*;
use smallvec::SmallVec;
use std::cell::UnsafeCell;
use std::fmt;
use std::marker::PhantomData;
use std::ops::Add;
use std::ptr::NonNull;
use std::sync::{
    atomic::{
        AtomicUsize,
        Ordering::{Relaxed, SeqCst},
    },
    Arc,
};
use std::thread;
use std::time::{Duration, Instant};

/// The select interface only support select from receivers.
///
/// - The user add receivers for subscription.
/// - call [Select::select] or [Select::select_timeout] and get [SelectResult]
/// - Use [read_select](crate::Rx::read_select) to handle [SelectResult]. (A `SelectResult` that is
///   dropped without `read_select()` panics, because its message would be lost.)
/// - Although the `Select` object has a lifecycle and should live inside a function scope, it can be reused in a loop.
/// - On drop it will automatically cancel all registration.
///
/// ## Example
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
/// let mut select = Select::new();
/// select.add(&rx1);
/// select.add(&rx2);
///
/// // Loop until all channels are disconnected and removed from select
/// loop {
///     // When `select()` returns `Err(RecvError)`, it means all channels
///     // previously added to `select` have been disconnected or removed.
///     // In such a case, there's nothing left to select from, so we break.
///     let res = match select.select() {
///         Ok(res) => res,
///         Err(RecvError) => {
///             println!("All channels disconnected or removed from select. Breaking loop.");
///             break;
///         },
///     };
///
///     // Handle the result from the ready receiver
///     if res == rx1 {
///         match rx1.read_select(res) {
///             Ok(val) => println!("Received from rx1: {}", val),
///             Err(RecvError) => { // Now RecvError
///                 println!("rx1 disconnected, removing from select.");
///                 select.remove(&rx1); // Remove disconnected receiver
///             },
///         }
///     } else if res == rx2 {
///         match rx2.read_select(res) {
///             Ok(val) => println!("Received from rx2: {}", val),
///             Err(RecvError) => { // Now RecvError
///                 println!("rx2 disconnected, removing from select.");
///                 select.remove(&rx2); // Remove disconnected receiver
///             },
///         }
///     }
/// }
/// ```
pub struct Select<'a> {
    _handlers: UnsafeCell<SmallVec<[RecvHandle; 8]>>,
    waker: Arc<SelectWaker>,
    mode: SelectMode,
    next_index: AtomicUsize,
    _phan: PhantomData<&'a ()>,
}

impl<'a> Select<'a> {
    /// Initialize Select with fair, round-robin strategy
    pub fn new() -> Self {
        Self::new_with(SelectMode::RR)
    }

    /// Initialize Select with bias strategy (check according to the order of `add()`)
    #[inline]
    pub fn new_bias() -> Self {
        Self::new_with(SelectMode::Bias)
    }

    #[inline]
    pub fn new_with(mode: SelectMode) -> Self {
        Self {
            mode,
            _handlers: UnsafeCell::new(SmallVec::new()),
            waker: Arc::new(SelectWaker::new()),
            next_index: AtomicUsize::new(0),
            _phan: Default::default(),
        }
    }

    #[inline]
    fn handlers(&self) -> &mut SmallVec<[RecvHandle; 8]> {
        unsafe { &mut *self._handlers.get() }
    }

    /// Add a channel receiver for watch
    #[inline]
    pub fn add<'b: 'a, F: Flavor>(&self, rx: &'b mut Rx<F>) -> SelectEndpoint<'a, 'b, F>
    where
        ChannelShared<F>: ChannelSharedSelect,
    {
        let shared_p = rx._shared;
        let shared = NonNull::from(rx.shared() as &dyn ChannelSharedSelect);
        self.handlers().push(RecvHandle {
            registered: false,
            shared,
            channel: shared_p.as_ptr() as *const u8,
        });
        SelectEndpoint { _shared: shared_p, _phan: Default::default() }
    }

    /// Remove a channel receiver from watch
    pub fn remove<F: Flavor>(&self, rx: SelectEndpoint<'a, '_, F>) {
        let channel_p = rx._shared.as_ptr() as *const u8;
        let handlers = self.handlers();
        if let Some(index) = handlers.iter().position(|h| h.channel == channel_p) {
            unsafe { handlers[index].shared.as_ref().cancel_waker(&self.waker) };
            handlers.remove(index);
            if !handlers.is_empty() {
                if self.next_index.load(Relaxed) >= handlers.len() {
                    self.next_index.store(0, Relaxed);
                }
                // unregister all to avoid wrong hint within SelectWaker
                for handler in handlers {
                    handler.registered = false;
                    unsafe { handler.shared.as_ref().cancel_waker(&self.waker) };
                }
            }
        }
    }

    /// Attempts to select a message from any of the registered receivers without blocking.
    ///
    /// # Safety
    ///
    /// Do not try_select/select twice without consume the SelectResult with read_select,
    /// otherwise will double read.
    /// ( This interface might change in the future).
    ///
    /// # Return Value
    /// - `Ok(SelectResult)` if a message or close event is immediately available from any channel.
    ///    - NOTE: If a closed channel not removed from the registration, it will trigger an Ok
    ///      result immediately on the next select.
    /// - `Err(TryRecvError::Empty)` if no messages are ready, but at least one channel is still connected.
    /// - `Err(TryRecvError::Disconnected)` if all registered channels are removed from select.
    pub fn try_select(&self) -> Result<SelectResult<'a>, TryRecvError> {
        match self._try_select_begin() {
            Ok(idx) => {
                if let Some(res) = self._try_select(idx, true) {
                    return Ok(res);
                }
                Err(TryRecvError::Empty)
            }
            Err(()) => Err(TryRecvError::Disconnected),
        }
    }

    #[inline(always)]
    fn _try_select(&self, mut idx: usize, final_check: bool) -> Option<SelectResult<'a>> {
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
                if self.mode == SelectMode::RR {
                    self.next_index.store(idx + 1, Relaxed);
                }
                return Some(res);
            } else if final_check {
                trace_log!("select: final_check {}", idx);
            }
            idx += 1;
        }
        None
    }

    #[inline(always)]
    fn _try_select_begin(&self) -> Result<usize, ()> {
        let handlers = self.handlers();
        if !handlers.is_empty() {
            match self.mode {
                SelectMode::Bias => Ok(0),
                SelectMode::RR => {
                    let next_idx = self.next_index.load(Relaxed);
                    if next_idx < handlers.len() {
                        Ok(next_idx)
                    } else {
                        Ok(0)
                    }
                }
            }
        } else {
            Err(())
        }
    }

    /// Blocking current thread and wait for message from multiple receivers or close event
    ///
    /// See [crate::select] document for usage
    ///
    /// # Safety
    ///
    /// Do not try_select/select twice without consume the SelectResult with read_select,
    /// otherwise will double read.
    /// ( This interface might change in the future).
    ///
    /// # Return conditions:
    ///
    /// - Return Ok(SelectResult) when one of the channel has result or close.
    /// - For closed channel, you have to remove the receiver from select, otherwise the select
    ///   will already return immediately.
    /// - If there's no handler left in it, will return RecvError
    pub fn select(&mut self) -> Result<SelectResult<'a>, RecvError> {
        match self._select_blocking(None) {
            Ok(res) => Ok(res),
            Err(true) => Err(RecvError),
            _ => unreachable!(),
        }
    }

    /// Blocking current thread and wait with a timeout, for message from multiple receivers or close event
    ///
    /// See [crate::select] document for usage
    ///
    /// # Return conditions:
    ///
    /// - Return Ok(SelectResult) when one of the channel has result or close.
    /// - For closed channel, you have to remove the receiver from select, otherwise the select
    ///   will already return immediately.
    /// - For Timeout returns RecvTimeoutError::Timeout;
    /// - If there's no handler left in it, will return RecvTimeoutError::Disconnected.
    pub fn select_timeout(&self, timeout: Duration) -> Result<SelectResult<'a>, RecvTimeoutError> {
        let deadline = Instant::now().add(timeout);
        match self._select_blocking(Some(deadline)) {
            Ok(res) => Ok(res),
            Err(true) => Err(RecvTimeoutError::Disconnected),
            Err(false) => Err(RecvTimeoutError::Timeout),
        }
    }

    #[inline(always)]
    fn _select_blocking(&self, deadline: Option<Instant>) -> Result<SelectResult<'a>, bool> {
        // Initial non-blocking check, respecting SelectMode
        match self._try_select_begin() {
            Ok(mut idx) => {
                if let Some(res) = self._try_select(idx, false) {
                    return Ok(res);
                }
                let mut backoff = Backoff::from(BackoffConfig::detect());
                backoff.snooze();
                // If try_select returned None, we check if all handlers are gone.
                loop {
                    loop {
                        if let Some(res) = self._try_select(idx, false) {
                            return Ok(res);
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
                    if let Some(res) = self._try_select(idx, true) {
                        return Ok(res);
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

impl<'a> Drop for Select<'a> {
    #[inline(always)]
    fn drop(&mut self) {
        for handler in self.handlers() {
            unsafe { handler.shared.as_ref().cancel_waker(&self.waker) };
        }
    }
}

impl<'a> std::fmt::Debug for Select<'a> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Select")
    }
}

struct RecvHandle {
    shared: NonNull<dyn ChannelSharedSelect>,
    // If multi is true, the registration is persistent until cancel
    registered: bool,
    // for validate against unsafe usage
    channel: *const u8,
}

impl RecvHandle {
    #[inline(always)]
    fn try_select<'a>(&self, final_check: bool) -> Result<SelectResult<'a>, ()> {
        if let Some(token) = unsafe { self.shared.as_ref().try_select(final_check) } {
            return Ok(SelectResult {
                channel: self.channel,
                token,
                _phan: PhantomData::default(),
            });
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

/// The result from [Select::select], use for calling `read_select()` on the receiver type, may contains event to receive or disconnected event
///
/// # Panics
///
/// Dropping a `SelectResult` without passing it to `read_select()` panics, because the message (or
/// the close event) would be lost.
///
/// See the example of select interface.
pub struct SelectResult<'a> {
    // for validation
    pub(crate) channel: *const u8,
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
            panic!("{:?} is dropped without read_select()", self);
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
    pub fn is_from<F: Flavor>(&'a self, rx: &SelectEndpoint<'_, '_, F>) -> bool {
        self.channel == rx._shared.as_ptr() as *const u8
    }
}

impl<'a, F: Flavor> PartialEq<SelectEndpoint<'_, '_, F>> for SelectResult<'a> {
    /// Short cut for [SelectResult::is_from()]
    #[inline]
    fn eq(&self, other: &SelectEndpoint<'_, '_, F>) -> bool {
        self.is_from::<F>(other)
    }
}

pub struct SelectEndpoint<'a, 'b, F: Flavor> {
    pub(crate) _shared: NonNull<ChannelShared<F>>,
    _phan: PhantomData<fn(&'a (), &'b ())>,
}

impl<'a, 'b, F: Flavor> SelectEndpoint<'a, 'b, F> {
    /// This method use with [select](crate::select::Select), guarantee non-blocking
    ///
    /// # Panics
    ///
    /// Panics if SelectResult from other receiver is passed.
    #[inline(always)]
    pub fn read_select(&self, result: SelectResult<'_>) -> Result<F::Item, RecvError> {
        assert_eq!(
            self as *const Self as *const u8, result.channel,
            "invalid use select with another channel"
        );
        unsafe { self._shared.as_ref().read_with_token(result.into_token()) }
    }
}
