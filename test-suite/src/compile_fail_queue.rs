///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::flavor::{List, Queue};
/// let q = List::<Rc<u32>>::new();
/// let h = thread::spawn(move || drop(q));
/// h.join().unwrap();
///```
fn test_send_list() {}

///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::flavor::{Array, Queue};
/// let q = Array::<Rc<u32>>::new(1);
/// let h = thread::spawn(move || drop(q));
/// h.join().unwrap();
///```
fn test_send_array() {}

///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::flavor::{ArrayMpsc, Queue};
/// let q = ArrayMpsc::<Rc<u32>>::new(1);
/// let h = thread::spawn(move || drop(q));
/// h.join().unwrap();
///```
fn test_send_array_mpsc() {}

///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::flavor::{ArraySpsc, Queue};
/// let q = ArraySpsc::<Rc<u32>>::new(1);
/// let h = thread::spawn(move || drop(q));
/// h.join().unwrap();
///```
fn test_send_array_spsc() {}

///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::flavor::{One, Queue};
/// let q = One::<Rc<u32>>::new();
/// let h = thread::spawn(move || drop(q));
/// h.join().unwrap();
///```
fn test_send_one() {}

///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::flavor::{OneMpsc, Queue};
/// let q = OneMpsc::<Rc<u32>>::new();
/// let h = thread::spawn(move || drop(q));
/// h.join().unwrap();
///```
fn test_send_one_mpsc() {}

///```compile_fail
/// use std::rc::Rc;
/// use std::thread;
///
/// use crossfire::flavor::{OneSpsc, Queue};
/// let q = OneSpsc::<Rc<u32>>::new();
/// let h = thread::spawn(move || drop(q));
/// h.join().unwrap();
///```
fn test_send_one_spsc() {}
