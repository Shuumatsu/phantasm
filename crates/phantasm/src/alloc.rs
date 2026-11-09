use std::alloc::{GlobalAlloc, Layout};
use std::cell::Cell;
use std::ffi::{c_int, c_void};
use std::ptr::{self, NonNull};
use std::sync::{Once, OnceLock};

const MAX_NUMA_NODES: usize = 256;

#[repr(C)]
struct MiHeap {
    _private: [u8; 0],
}

unsafe extern "C" {
    fn mi_heap_new() -> *mut MiHeap;
    fn mi_heap_set_numa_affinity(heap: *mut MiHeap, numa_node: c_int);
    fn mi_heap_malloc_aligned(heap: *mut MiHeap, size: usize, alignment: usize) -> *mut c_void;
    fn mi_heap_zalloc_aligned(heap: *mut MiHeap, size: usize, alignment: usize) -> *mut c_void;
    fn mi_heap_realloc_aligned(
        heap: *mut MiHeap,
        p: *mut c_void,
        newsize: usize,
        alignment: usize,
    ) -> *mut c_void;
    fn phantasm_mimalloc_enable_numa_local_arenas();
    fn phantasm_mimalloc_arena_reserve_size() -> usize;
    fn mi_reserve_os_memory(size: usize, commit: bool, allow_large: bool) -> c_int;
    #[cfg(test)]
    fn mi_heap_of(p: *const c_void) -> *mut MiHeap;
}

thread_local! {
    static THREAD_HEAP: Cell<*mut MiHeap> = const { Cell::new(ptr::null_mut()) };
}

pub(crate) struct Allocator;

unsafe impl GlobalAlloc for Allocator {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let heap = THREAD_HEAP.with(Cell::get);
        let ptr = if heap.is_null() {
            unsafe { libmimalloc_sys::mi_malloc_aligned(layout.size(), layout.align()) }
        } else {
            unsafe { mi_heap_malloc_aligned(heap, layout.size(), layout.align()) }
        };
        ptr.cast()
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let heap = THREAD_HEAP.with(Cell::get);
        let ptr = if heap.is_null() {
            unsafe { libmimalloc_sys::mi_zalloc_aligned(layout.size(), layout.align()) }
        } else {
            unsafe { mi_heap_zalloc_aligned(heap, layout.size(), layout.align()) }
        };
        ptr.cast()
    }

    #[inline]
    unsafe fn dealloc(&self, ptr: *mut u8, _layout: Layout) {
        unsafe { libmimalloc_sys::mi_free(ptr.cast()) };
    }

    #[inline]
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let heap = THREAD_HEAP.with(Cell::get);
        let next = if heap.is_null() {
            unsafe { libmimalloc_sys::mi_realloc_aligned(ptr.cast(), new_size, layout.align()) }
        } else {
            unsafe { mi_heap_realloc_aligned(heap, ptr.cast(), new_size, layout.align()) }
        };
        next.cast()
    }
}

struct NodeHeap {
    raw: Option<NonNull<MiHeap>>,
    arena_reserved: Once,
}

unsafe impl Send for NodeHeap {}
unsafe impl Sync for NodeHeap {}

impl NodeHeap {
    fn new(node: usize) -> Self {
        static OPTIONS: Once = Once::new();
        OPTIONS.call_once(|| {
            unsafe { phantasm_mimalloc_enable_numa_local_arenas() };
        });
        let raw = c_int::try_from(node).ok().and_then(|numa_node| unsafe {
            let heap = NonNull::new(mi_heap_new())?;
            mi_heap_set_numa_affinity(heap.as_ptr(), numa_node);
            Some(heap)
        });
        Self {
            raw,
            arena_reserved: Once::new(),
        }
    }

    fn ensure_local_arena(&self) {
        if self.raw.is_none() {
            return;
        }
        self.arena_reserved.call_once(|| unsafe {
            let size = phantasm_mimalloc_arena_reserve_size();
            if size > 0 {
                let _ = mi_reserve_os_memory(size, false, false);
            }
        });
    }

    #[cfg(test)]
    fn bind(&self) -> ThreadHeapGuard {
        match self.raw {
            Some(heap) => bind_raw(heap),
            None => ThreadHeapGuard::unchanged(),
        }
    }

    #[cfg(test)]
    fn id(&self) -> usize {
        self.raw.expect("node heap initialized").as_ptr() as usize
    }
}

static NODE_HEAPS: [OnceLock<NodeHeap>; MAX_NUMA_NODES] =
    [const { OnceLock::new() }; MAX_NUMA_NODES];

pub(crate) fn bind_current_thread(node: usize, multi_node: bool) -> ThreadHeapGuard {
    let Some(slot) = NODE_HEAPS.get(node) else {
        return ThreadHeapGuard::unchanged();
    };
    let node_heap = slot.get_or_init(|| NodeHeap::new(node));
    let guard = match node_heap.raw {
        Some(heap) => bind_raw(heap),
        None => ThreadHeapGuard::unchanged(),
    };
    if multi_node {
        node_heap.ensure_local_arena();
    }
    guard
}

fn bind_raw(heap: NonNull<MiHeap>) -> ThreadHeapGuard {
    let previous = THREAD_HEAP.with(|slot| slot.replace(heap.as_ptr()));
    ThreadHeapGuard {
        previous: Some(previous),
    }
}

pub(crate) struct ThreadHeapGuard {
    previous: Option<*mut MiHeap>,
}

impl ThreadHeapGuard {
    fn unchanged() -> Self {
        Self { previous: None }
    }
}

impl Drop for ThreadHeapGuard {
    fn drop(&mut self) {
        if let Some(previous) = self.previous {
            THREAD_HEAP.with(|slot| slot.set(previous));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::c_void;
    use std::thread;

    use super::{NodeHeap, mi_heap_of};

    fn owning_heap<T: ?Sized>(value: &T) -> usize {
        let ptr: *const T = value;
        unsafe { mi_heap_of(ptr.cast::<c_void>()) as usize }
    }

    #[test]
    fn threads_bound_to_distinct_node_heaps_allocate_separately_and_free_across_heaps() {
        let first_heap: &'static NodeHeap = Box::leak(Box::new(NodeHeap::new(0)));
        let second_heap: &'static NodeHeap = Box::leak(Box::new(NodeHeap::new(1)));
        assert_ne!(first_heap.id(), second_heap.id());

        let from_first = thread::spawn(move || {
            let _guard = first_heap.bind();
            let mut payload = Vec::with_capacity(16);
            payload.extend_from_slice(&[7_u64; 64]);
            assert_eq!(owning_heap(payload.as_slice()), first_heap.id());
            payload.into_boxed_slice()
        })
        .join()
        .unwrap();

        thread::spawn(move || {
            let _guard = second_heap.bind();
            let local = Box::new([3_u64; 32]);
            assert_eq!(owning_heap(&*local), second_heap.id());
            assert_eq!(owning_heap(&*from_first), first_heap.id());
            drop(from_first);
        })
        .join()
        .unwrap();
    }

    #[test]
    fn guard_drop_restores_the_previous_heap_and_supports_zeroed_and_realloc() {
        let node_heap: &'static NodeHeap = Box::leak(Box::new(NodeHeap::new(0)));
        let baseline = Box::new(1_u64);
        let main_heap = owning_heap(&*baseline);
        assert_ne!(main_heap, node_heap.id());

        {
            let _guard = node_heap.bind();
            let mut bytes = vec![0_u8; 256];
            assert!(bytes.iter().all(|&byte| byte == 0));
            assert_eq!(owning_heap(bytes.as_slice()), node_heap.id());
            bytes.resize(4096, 0xab);
            assert_eq!(owning_heap(bytes.as_slice()), node_heap.id());
        }

        let after = Box::new(2_u64);
        assert_eq!(owning_heap(&*after), main_heap);
    }

    #[test]
    fn worker_event_loop_and_mailbox_allocate_on_each_workers_own_node_heap() {
        use phantasm_cores::CoreId;
        use phantasm_runtime::EventLoop;
        use phantasm_runtime::group::group;
        use phantasm_runtime::mailbox::CoreMailbox;
        use phantasm_runtime::uring::IoUringConfig;

        let heaps: [&'static NodeHeap; 2] = [
            Box::leak(Box::new(NodeHeap::new(0))),
            Box::leak(Box::new(NodeHeap::new(1))),
        ];
        let (members, _shutdown) = group(2);
        let mailboxes = CoreMailbox::network(2, 4);

        let handles: Vec<_> = members
            .into_iter()
            .zip(mailboxes)
            .zip(heaps)
            .map(|((member, mailbox), heap)| {
                thread::spawn(move || {
                    let _guard = heap.bind();
                    let core = member.core();
                    let mut event_loop =
                        EventLoop::join(&IoUringConfig::default(), member).unwrap();
                    let (outbound, mut inbox) = mailbox.attach(&mut event_loop);
                    assert_eq!(owning_heap(&*outbound), heap.id());
                    let peer = CoreId::new(1 - core.index());
                    for item in 0..16_u64 {
                        outbound.send(peer, 42 + item);
                    }
                    event_loop
                        .block_on(async move {
                            let mut received = 0;
                            while received < 16 {
                                inbox.ready().await;
                                while let Some((from, value)) = inbox.try_receive() {
                                    assert_eq!((from, value), (peer, 42 + received));
                                    received += 1;
                                }
                            }
                        })
                        .unwrap();
                })
            })
            .collect();

        for handle in handles {
            handle.join().unwrap();
        }
    }
}
