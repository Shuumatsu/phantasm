//! 一个核发往另一个核的有界通道：单生产者单消费者的环，消息按发送次序到达。

use std::cell::{Cell, UnsafeCell};
use std::mem::MaybeUninit;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

pub(super) fn new_inbound<M>(capacity: usize) -> (Arc<Ring<M>>, Consumer<M>) {
    let ring = Ring::new(capacity, 0);
    let consumer = Consumer {
        ring: Arc::clone(&ring),
        head: Cell::new(0),
        cached_tail: Cell::new(0),
    };
    (ring, consumer)
}

#[cfg(test)]
fn channel<M>(capacity: usize) -> (Producer<M>, Consumer<M>) {
    channel_from(capacity, 0)
}

#[cfg(test)]
fn channel_from<M>(capacity: usize, start: usize) -> (Producer<M>, Consumer<M>) {
    let ring = Ring::new(capacity, start);
    let producer = Producer {
        ring: Arc::clone(&ring),
        tail: Cell::new(start),
        cached_head: Cell::new(start),
    };
    let consumer = Consumer {
        ring,
        head: Cell::new(start),
        cached_tail: Cell::new(start),
    };
    (producer, consumer)
}

/// 发送端，归发送核独占。
pub(super) struct Producer<M> {
    ring: Arc<Ring<M>>,
    /// 与 `ring.tail` 相同，只有本端写它。
    tail: Cell<usize>,
    /// 最近一次读到的接收进度，只在环看上去已满时重读。
    cached_head: Cell<usize>,
}

/// 接收端，归接收核独占。
pub(super) struct Consumer<M> {
    ring: Arc<Ring<M>>,
    /// 与 `ring.head` 相同，只有本端写它。
    head: Cell<usize>,
    /// 最近一次读到的发送进度，只在环看上去为空时重读。
    cached_tail: Cell<usize>,
}

/// 单生产者单消费者的环。`[head, tail)` 里的槽位装着消息、归接收端，其余槽位归发送端；归属经
/// `tail` 与 `head` 的 Release/Acquire 交接。序号只增不减，按容量取模定位槽位，回绕时以回绕
/// 减法计算占用。
pub(super) struct Ring<M> {
    /// 接收端取走的消息数。
    head: CachePadded<AtomicUsize>,
    /// 发送端放入的消息数。
    tail: CachePadded<AtomicUsize>,
    /// 发送方的溢出队列非空：接收方取走消息之后要让它继续刷出。只由发送方写。
    congested: CachePadded<AtomicBool>,
    slots: Box<[UnsafeCell<MaybeUninit<M>>]>,
    mask: usize,
}

// SAFETY: 每个槽位同一时刻只归一端，归属经 `head` 与 `tail` 的 Release/Acquire 交接；消息随之在
// 线程之间移动，所以要求 `M: Send`。
unsafe impl<M: Send> Send for Ring<M> {}
// SAFETY: 同上。
unsafe impl<M: Send> Sync for Ring<M> {}

impl<M> Ring<M> {
    fn new(capacity: usize, start: usize) -> Arc<Self> {
        assert!(capacity.is_power_of_two(), "通道容量取 2 的幂");
        Arc::new(Self {
            head: CachePadded(AtomicUsize::new(start)),
            tail: CachePadded(AtomicUsize::new(start)),
            congested: CachePadded(AtomicBool::new(false)),
            slots: (0..capacity)
                .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
                .collect(),
            mask: capacity - 1,
        })
    }

    fn capacity(&self) -> usize {
        self.slots.len()
    }

    fn slot(&self, index: usize) -> *mut MaybeUninit<M> {
        self.slots[index & self.mask].get()
    }
}

impl<M> Producer<M> {
    pub(super) fn new(ring: Arc<Ring<M>>) -> Self {
        Self {
            ring,
            tail: Cell::new(0),
            cached_head: Cell::new(0),
        }
    }

    /// 环满时交还消息。
    pub(super) fn try_push(&self, message: M) -> Result<(), M> {
        let tail = self.tail.get();
        if tail.wrapping_sub(self.cached_head.get()) == self.ring.capacity() && !self.has_room() {
            return Err(message);
        }
        // SAFETY: 槽位在 `[head, tail)` 之外，归发送端：接收端读完它之后才以 Release 推进 `head`，
        // 发现环未满的那次 Acquire 读到了这次推进。
        unsafe { (*self.ring.slot(tail)).write(message) };
        let tail = tail.wrapping_add(1);
        self.tail.set(tail);
        self.ring.tail.0.store(tail, Ordering::Release);
        Ok(())
    }

    /// 重读接收进度：环里还有空位。
    pub(super) fn has_room(&self) -> bool {
        let head = self.ring.head.0.load(Ordering::Acquire);
        self.cached_head.set(head);
        self.tail.get().wrapping_sub(head) < self.ring.capacity()
    }

    pub(super) fn set_congested(&self, congested: bool) {
        self.ring.congested.0.store(congested, Ordering::Relaxed);
    }
}

impl<M> Consumer<M> {
    pub(super) fn pop(&self) -> Option<M> {
        let head = self.head.get();
        if !self.has_message() {
            return None;
        }
        // SAFETY: 槽位在 `[head, tail)` 之内，归接收端：发送端写完它之后才以 Release 推进 `tail`，
        // 发现环非空的那次 Acquire 读到了这次推进。每个槽位只读一次，随即推进 `head` 交还发送端。
        let message = unsafe { (*self.ring.slot(head)).assume_init_read() };
        let head = head.wrapping_add(1);
        self.head.set(head);
        self.ring.head.0.store(head, Ordering::Release);
        Some(message)
    }

    /// 环里有消息待取；上次读到的发送进度说明有消息时不再重读。
    pub(super) fn has_message(&self) -> bool {
        let head = self.head.get();
        if head != self.cached_tail.get() {
            return true;
        }
        let tail = self.ring.tail.0.load(Ordering::Acquire);
        self.cached_tail.set(tail);
        head != tail
    }

    pub(super) fn sender_congested(&self) -> bool {
        self.ring.congested.0.load(Ordering::Relaxed)
    }
}

impl<M> Drop for Ring<M> {
    fn drop(&mut self) {
        let tail = *self.tail.0.get_mut();
        let mut index = *self.head.0.get_mut();
        while index != tail {
            // SAFETY: 两端都已析构；`[head, tail)` 里的消息没有被取走，每条恰好析构一次。
            unsafe { self.slots[index & self.mask].get_mut().assume_init_drop() };
            index = index.wrapping_add(1);
        }
    }
}

/// 独占缓存行（连同相邻行预取）的值：两端各自频繁写的原子量不在同一行上，互不失效。
#[repr(align(128))]
struct CachePadded<T>(T);

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::rc::Rc;

    use super::{channel, channel_from};

    #[test]
    fn a_full_channel_rejects_until_the_receiver_takes_a_message() {
        let (producer, consumer) = channel(4);
        for message in 0..4 {
            assert_eq!(producer.try_push(message), Ok(()));
        }
        assert_eq!(producer.try_push(4), Err(4), "满了的通道交还消息");
        assert!(!producer.has_room());

        assert_eq!(consumer.pop(), Some(0));
        assert!(producer.has_room(), "取走一条腾出一个空位");
        assert_eq!(producer.try_push(4), Ok(()));
        assert_eq!(producer.try_push(5), Err(5));

        let drained: Vec<_> = std::iter::from_fn(|| consumer.pop()).collect();
        assert_eq!(drained, [1, 2, 3, 4]);
        assert!(!consumer.has_message());
    }

    #[test]
    fn indices_wrap_around_in_order() {
        let (producer, consumer) = channel_from(2, usize::MAX - 2);
        let mut received = Vec::new();
        for message in 0..10 {
            producer.try_push(message).unwrap();
            if message % 2 == 1 {
                received.extend(std::iter::from_fn(|| consumer.pop()));
            }
        }
        assert_eq!(
            received,
            (0..10).collect::<Vec<_>>(),
            "序号回绕前后次序不变"
        );
    }

    /// 析构时计数的消息。
    struct Counted(Rc<Cell<usize>>);

    impl Drop for Counted {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }

    #[test]
    fn untaken_messages_are_dropped_with_the_channel() {
        let dropped = Rc::new(Cell::new(0));
        let (producer, consumer) = channel(4);
        for _ in 0..3 {
            assert!(producer.try_push(Counted(Rc::clone(&dropped))).is_ok());
        }
        drop(consumer.pop());
        assert_eq!(dropped.get(), 1);

        drop(producer);
        assert_eq!(dropped.get(), 1, "接收端还在，消息留在环里");
        drop(consumer);
        assert_eq!(dropped.get(), 3, "没取走的消息随通道析构，各一次");
    }
}
