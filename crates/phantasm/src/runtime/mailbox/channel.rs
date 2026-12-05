use std::cell::{Cell, UnsafeCell};
use std::mem::MaybeUninit;
use std::ptr::{self, NonNull};
use std::sync::Arc;
use std::sync::atomic::{AtomicPtr, AtomicU64, AtomicUsize, Ordering};

pub(super) fn channel<M>(segment_capacity: usize) -> (Producer<M>, Consumer<M>) {
    assert!(segment_capacity.is_power_of_two(), "通道每段容量取 2 的幂");
    let initial = Segment::allocate(segment_capacity);
    let shared = Arc::new(SharedState {
        read_segment: CachePadded(AtomicPtr::new(initial.as_ptr())),
        sent: CachePadded(AtomicU64::new(0)),
        reclaim_head: UnsafeCell::new(initial),
        read_index: UnsafeCell::new(0),
        segment_capacity,
    });
    let producer = Producer {
        shared: Arc::clone(&shared),
        tail_segment: Cell::new(initial),
        write_index: Cell::new(0),
        spare_segment: Cell::new(None),
        allocated_segments: Cell::new(1),
        sent: Cell::new(0),
    };
    let consumer = Consumer {
        shared,
        read_segment: Cell::new(initial),
        read_index: Cell::new(0),
        cached_write_len: Cell::new(0),
        received: Cell::new(0),
    };
    (producer, consumer)
}

struct Segment<M> {
    write_len: CachePadded<AtomicUsize>,
    next: AtomicPtr<Self>,
    slots: Box<[UnsafeCell<MaybeUninit<M>>]>,
}

impl<M> Segment<M> {
    fn allocate(capacity: usize) -> NonNull<Self> {
        let segment = Box::new(Self {
            write_len: CachePadded(AtomicUsize::new(0)),
            next: AtomicPtr::new(ptr::null_mut()),
            slots: (0..capacity)
                .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
                .collect(),
        });
        NonNull::from(Box::leak(segment))
    }

    fn slot(&self, index: usize) -> *mut MaybeUninit<M> {
        self.slots[index].get()
    }
}

struct SharedState<M> {
    read_segment: CachePadded<AtomicPtr<Segment<M>>>,
    sent: CachePadded<AtomicU64>,
    reclaim_head: UnsafeCell<NonNull<Segment<M>>>,
    read_index: UnsafeCell<usize>,
    segment_capacity: usize,
}

unsafe impl<M: Send> Send for SharedState<M> {}
unsafe impl<M: Send> Sync for SharedState<M> {}

pub(super) struct Producer<M> {
    shared: Arc<SharedState<M>>,
    tail_segment: Cell<NonNull<Segment<M>>>,
    write_index: Cell<usize>,
    spare_segment: Cell<Option<NonNull<Segment<M>>>>,
    allocated_segments: Cell<usize>,
    sent: Cell<u64>,
}

unsafe impl<M: Send> Send for Producer<M> {}

pub(super) struct Consumer<M> {
    shared: Arc<SharedState<M>>,
    read_segment: Cell<NonNull<Segment<M>>>,
    read_index: Cell<usize>,
    cached_write_len: Cell<usize>,
    received: Cell<u64>,
}

unsafe impl<M: Send> Send for Consumer<M> {}

impl<M> Producer<M> {
    pub(super) fn push(&self, message: M) {
        let index = self.write_index.get();
        if index < self.shared.segment_capacity {
            let tail = unsafe { self.tail_segment.get().as_ref() };
            unsafe { (*tail.slot(index)).write(message) };
            let next_index = index + 1;
            self.write_index.set(next_index);
            tail.write_len.0.store(next_index, Ordering::Release);
        } else {
            let next_segment = self.acquire_next_segment();
            let fresh = unsafe { next_segment.as_ref() };
            unsafe { (*fresh.slot(0)).write(message) };
            fresh.write_len.0.store(1, Ordering::Release);

            let previous = unsafe { self.tail_segment.get().as_ref() };
            previous
                .next
                .store(next_segment.as_ptr(), Ordering::Release);
            self.tail_segment.set(next_segment);
            self.write_index.set(1);
        }
        let sent = self.sent.get().wrapping_add(1);
        self.sent.set(sent);
        self.shared.sent.0.store(sent, Ordering::Relaxed);
    }

    pub(super) fn allocated_segments(&self) -> usize {
        self.reclaim_consumed_segments();
        self.allocated_segments.get()
    }

    fn acquire_next_segment(&self) -> NonNull<Segment<M>> {
        self.reclaim_consumed_segments();
        if let Some(spare) = self.spare_segment.take() {
            let segment = unsafe { spare.as_ref() };
            segment.write_len.0.store(0, Ordering::Relaxed);
            segment.next.store(ptr::null_mut(), Ordering::Relaxed);
            return spare;
        }
        self.allocated_segments
            .set(self.allocated_segments.get() + 1);
        Segment::allocate(self.shared.segment_capacity)
    }

    fn reclaim_consumed_segments(&self) {
        let reader_at = self.shared.read_segment.0.load(Ordering::Acquire);
        let mut head = unsafe { *self.shared.reclaim_head.get() };
        while head.as_ptr() != reader_at {
            let next_ptr = unsafe { head.as_ref() }.next.load(Ordering::Relaxed);
            let next = NonNull::new(next_ptr).expect("接收端已越过的段必有后继段");
            if self.spare_segment.get().is_none() {
                self.spare_segment.set(Some(head));
            } else {
                unsafe { drop(Box::from_raw(head.as_ptr())) };
                self.allocated_segments
                    .set(self.allocated_segments.get() - 1);
            }
            head = next;
        }
        unsafe { *self.shared.reclaim_head.get() = head };
    }
}

impl<M> Drop for Producer<M> {
    fn drop(&mut self) {
        if let Some(spare) = self.spare_segment.take() {
            unsafe { drop(Box::from_raw(spare.as_ptr())) };
        }
    }
}

impl<M> Consumer<M> {
    pub(super) fn pop(&self) -> Option<M> {
        if !self.has_message() {
            return None;
        }
        let segment = unsafe { self.read_segment.get().as_ref() };
        let index = self.read_index.get();
        let message = unsafe { (*segment.slot(index)).assume_init_read() };
        self.read_index.set(index + 1);
        self.received.set(self.received.get().wrapping_add(1));
        Some(message)
    }

    pub(super) fn has_message(&self) -> bool {
        let index = self.read_index.get();
        if index < self.cached_write_len.get() {
            return true;
        }
        let segment = unsafe { self.read_segment.get().as_ref() };
        if index < self.shared.segment_capacity {
            let write_len = segment.write_len.0.load(Ordering::Acquire);
            self.cached_write_len.set(write_len);
            return index < write_len;
        }
        let Some(next) = NonNull::new(segment.next.load(Ordering::Acquire)) else {
            return false;
        };
        let next_ref = unsafe { next.as_ref() };
        let write_len = next_ref.write_len.0.load(Ordering::Acquire);
        self.read_segment.set(next);
        self.read_index.set(0);
        self.cached_write_len.set(write_len);
        self.shared
            .read_segment
            .0
            .store(next.as_ptr(), Ordering::Release);
        write_len > 0
    }

    pub(super) fn pending(&self) -> usize {
        let sent = self.shared.sent.0.load(Ordering::Relaxed);
        usize::try_from(sent.wrapping_sub(self.received.get())).unwrap_or(usize::MAX)
    }
}

impl<M> Drop for Consumer<M> {
    fn drop(&mut self) {
        unsafe { *self.shared.read_index.get() = self.read_index.get() };
        self.shared
            .read_segment
            .0
            .store(self.read_segment.get().as_ptr(), Ordering::Release);
    }
}

impl<M> Drop for SharedState<M> {
    fn drop(&mut self) {
        let reader_at = *self.read_segment.0.get_mut();
        let mut read_index = *self.read_index.get_mut();
        let mut current = Some(*self.reclaim_head.get_mut());
        let mut reached_reader = false;

        while let Some(mut segment_ptr) = current {
            let segment = unsafe { segment_ptr.as_mut() };
            let next = NonNull::new(*segment.next.get_mut());
            if segment_ptr.as_ptr() == reader_at {
                reached_reader = true;
            }
            if reached_reader {
                let write_len = *segment.write_len.0.get_mut();
                for slot in &mut segment.slots[read_index..write_len] {
                    unsafe { slot.get_mut().assume_init_drop() };
                }
                read_index = 0;
            }
            unsafe { drop(Box::from_raw(segment_ptr.as_ptr())) };
            current = next;
        }
    }
}

#[repr(align(128))]
struct CachePadded<T>(T);

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use super::channel;

    #[test]
    fn grows_across_segments_and_delivers_all_messages_in_fifo_order() {
        let (producer, consumer) = channel(4);
        for message in 0..25 {
            producer.push(message);
        }
        assert_eq!(consumer.pending(), 25);
        assert_eq!(producer.allocated_segments(), 7);

        let drained: Vec<_> = std::iter::from_fn(|| consumer.pop()).collect();
        assert_eq!(drained, (0..25).collect::<Vec<_>>());
        assert!(!consumer.has_message());
        assert_eq!(consumer.pending(), 0);
        assert_eq!(producer.allocated_segments(), 2);
    }

    #[test]
    fn steady_ping_pong_reuses_two_segments_and_shrinks_burst_excess() {
        let (producer, consumer) = channel(4);
        for message in 0..40 {
            producer.push(message);
        }
        assert_eq!(producer.allocated_segments(), 10);

        while consumer.pop().is_some() {}
        for round in 0..32 {
            for offset in 0..4 {
                producer.push(round * 4 + offset);
            }
            for _ in 0..4 {
                assert!(consumer.pop().is_some());
            }
        }
        assert_eq!(producer.allocated_segments(), 2);
        assert_eq!(consumer.pending(), 0);
    }

    struct Counted(Rc<Cell<usize>>);

    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }

    #[test]
    fn untaken_messages_across_segments_drop_exactly_once_with_channel() {
        let dropped = Rc::new(Cell::new(0));
        let (producer, consumer) = channel(2);
        for _ in 0..7 {
            producer.push(Counted(Rc::clone(&dropped)));
        }
        drop(consumer.pop());
        drop(consumer.pop());
        drop(consumer.pop());
        assert_eq!(dropped.get(), 3);

        drop(producer);
        assert_eq!(dropped.get(), 3);
        drop(consumer);
        assert_eq!(dropped.get(), 7);
    }

    #[test]
    fn consumer_dropped_first_still_cleans_up_later_pushed_messages() {
        let dropped = Rc::new(Cell::new(0));
        let (producer, consumer) = channel(2);
        producer.push(Counted(Rc::clone(&dropped)));
        drop(consumer.pop());
        assert_eq!(dropped.get(), 1);

        drop(consumer);
        for _ in 0..5 {
            producer.push(Counted(Rc::clone(&dropped)));
        }
        assert_eq!(dropped.get(), 1);
        drop(producer);
        assert_eq!(dropped.get(), 6);
    }
}
