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

///```compile_fail
/// let (tx, rx) = mpsc::bounded_blocking::<String>(4);
/// tx.try_send(String::from("payload")).expect("send");
///
/// let mut sel = Select::new();
/// sel.add(&rx);
///
///    log::trace!("try_select 1");
///    let a = sel.try_select().expect("select1");
///    log::trace!("try_select 2");
///    let b = sel.try_select().expect("select2");
///
///    // Two tokens name the same slot. Each read_select moves a String out of it.
///    let v1 = rx.read_select(a).expect("read1");
///    let v2 = rx.read_select(b).expect("read2");
///
///    // Put one owner back into the queue, free the buffer with the other,
///    // then let the queue destructor free that buffer again.
///    drop(sel);
///    tx.try_send(v1).expect("send back");
///    drop(v2);
///    drop(tx);
///    drop(rx);
fn test_double_select(setup_log: ()) {}
