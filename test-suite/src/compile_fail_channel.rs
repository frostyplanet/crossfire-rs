///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::mpmc;
/// let (_tx, rx) = mpmc::unbounded_blocking::<Rc<u32>>();
/// let h = thread::spawn(move || drop(rx));
/// h.join().unwrap();
///```
fn test_send_rx() {}

///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::mpmc;
/// let (tx, _rx) = mpmc::bounded_blocking::<Rc<u32>>(1);
/// let h = thread::spawn(move || drop(tx));
/// h.join().unwrap();
///```
fn test_send_tx() {}

///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::mpmc;
/// let (_tx, rx) = mpmc::unbounded_async::<Rc<u32>>();
/// let h = thread::spawn(move || drop(rx));
/// h.join().unwrap();
///```
fn test_send_async_rx() {}

///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::mpmc;
/// let (tx, _rx) = mpmc::bounded_async::<Rc<u32>>(1);
/// let h = thread::spawn(move || drop(tx));
/// h.join().unwrap();
///```
fn test_send_async_tx() {}

///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::oneshot;
/// let (tx, _rx) = oneshot::oneshot::<Rc<u32>>();
/// let h = thread::spawn(move || drop(tx));
/// h.join().unwrap();
///```
fn test_send_oneshot_tx() {}

///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::oneshot;
/// let (_tx, rx) = oneshot::oneshot::<Rc<u32>>();
/// let h = thread::spawn(move || drop(rx));
/// h.join().unwrap();
///```
fn test_send_oneshot_rx() {}
