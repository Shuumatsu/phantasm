//! provided buffer 池（io_uring 的 buf_ring）。
//!
//! 读缓冲归池所有而不是归连接所有：内核在数据到达时才从池里挑一块写入，内存占用
//! 因此与活跃流量成正比，而不是与连接数成正比。池的容量限定池内的接收数据总量。
//!
//! # 所有权
//!
//! 每块 buffer 在两态之间轮转：
//!
//! * **在环上**：内核随时可能写入，用户态不得读。
//! * **租出**：完成事件把它交给一份 [`ProvidedBuffer`] 租约，内核不再碰它。
//!
//! 租约 drop 时 buffer 写回环尾。用户态对内容的每个引用都借用租约，所以"归还之后
//! 还在读"在编译期就不可能；reactor 在收割到完成事件的那一刻立即立约，所以也不
//! 存在游离在租约之外、可能泄漏的 buffer id。

use std::cell::Cell;
use std::fmt;
use std::future::Future;
use std::io;
use std::ops::Deref;
use std::ptr::{self, NonNull};
use std::rc::Rc;
use std::sync::atomic::{AtomicU16, Ordering};

use io_uring::types::BufRingEntry;

use crate::config::Watermarks;
use crate::runtime::watermark_gate::WatermarkGate;

/// 本线程 reactor 唯一的 buffer 组号，选 buffer 的 SQE 用它指定从哪个池取。
pub const PROVIDED_BUFFER_GROUP: u16 = 0;

/// 内核允许的最大环长。
const MAX_BUFFER_COUNT: u16 = 1 << 15;

pub(crate) struct ProvidedBufferPool {
    /// 描述符环，内核从这里取 buffer。
    ring: MappedMemory,
    /// 所有 buffer 的内容，第 `id` 块从 `id * buffer_size` 开始。
    contents: MappedMemory,
    buffer_size: u32,
    /// 环长减一。环长是 2 的幂，取模即按位与。
    index_mask: u16,
    /// 下一个要写入的环位置。共享内存里的 tail 只写不读，这里是它的权威副本。
    tail: Cell<u16>,
    /// 租出的 buffer 数。池耗尽时连接在这里按 FIFO 等 buffer 归还。
    leases: WatermarkGate,
}

impl ProvidedBufferPool {
    pub(crate) fn new(buffer_count: u16, buffer_size: usize) -> io::Result<Self> {
        if !buffer_count.is_power_of_two() || buffer_count > MAX_BUFFER_COUNT {
            return Err(invalid_input(format!(
                "provided buffer 个数必须是不超过 {MAX_BUFFER_COUNT} 的 2 的幂，实际为 {buffer_count}"
            )));
        }
        let buffer_size = u32::try_from(buffer_size)
            .ok()
            .filter(|&size| size > 0)
            .ok_or_else(|| {
                invalid_input(format!(
                    "provided buffer 大小必须在 1..=u32::MAX 之内，实际为 {buffer_size}"
                ))
            })?;

        let count = usize::from(buffer_count);
        // 耗尽之后先攒回八分之一再放行等待者。每还一块就放行一条连接的话，它重新
        // 提交后立刻又把这一块吃掉，池就一直在耗尽的边缘抖动。
        let reserve = (count / 8).max(1);
        let pool = Self {
            ring: MappedMemory::new(count * size_of::<BufRingEntry>())?,
            contents: MappedMemory::new(count * buffer_size as usize)?,
            buffer_size,
            index_mask: buffer_count - 1,
            tail: Cell::new(0),
            leases: WatermarkGate::new(
                Watermarks::new(count, count - reserve)
                    .expect("buffer 个数为正，reserve 在 1..=count 之内"),
            ),
        };
        for id in 0..buffer_count {
            pool.put_on_ring(id);
        }
        pool.publish_tail();
        Ok(pool)
    }

    /// 描述符环的地址，注册给内核用。
    pub(crate) fn ring_address(&self) -> u64 {
        self.ring.start.as_ptr() as u64
    }

    pub(crate) fn buffer_count(&self) -> u16 {
        self.index_mask + 1
    }

    /// 租出的 buffer 数。全部归还时为 0，据此检查泄漏。
    pub(crate) fn in_use(&self) -> usize {
        self.leases.used()
    }

    /// 等到池里攒回足够的 buffer。
    pub(crate) fn wait_for_free_buffers(&self) -> impl Future<Output = ()> + '_ {
        self.leases.wait_open()
    }

    /// 内核通过完成事件交回第 `id` 块 buffer，其中前 `len` 字节是它写入的数据。
    pub(crate) fn lease(self: &Rc<Self>, id: u16, len: u32) -> ProvidedBuffer {
        debug_assert!(id <= self.index_mask, "内核交回了池外的 buffer id {id}");
        debug_assert!(len <= self.buffer_size, "写入长度 {len} 超过 buffer 大小");
        self.leases.charge(1);
        ProvidedBuffer {
            pool: Rc::clone(self),
            id,
            len,
        }
    }

    fn recycle(&self, id: u16) {
        self.put_on_ring(id);
        self.publish_tail();
        self.leases.release(1);
    }

    /// 把第 `id` 块 buffer 写进环尾的描述符。要等 [`publish_tail`] 之后内核才看得到。
    ///
    /// [`publish_tail`]: Self::publish_tail
    fn put_on_ring(&self, id: u16) {
        let tail = self.tail.get();
        let slot = usize::from(tail & self.index_mask);
        // SAFETY: 下标经过掩码，落在环内。环上最多同时有 `buffer_count` 块 buffer，
        // 而这一块此前是租出的，所以 tail 这一格不在内核可取的范围里，内核不会同时
        // 读它。
        let entry = unsafe { &mut *self.entries().add(slot) };
        entry.set_addr(self.buffer_start(id) as u64);
        entry.set_len(self.buffer_size);
        entry.set_bid(id);
        self.tail.set(tail.wrapping_add(1));
    }

    fn publish_tail(&self) {
        // SAFETY: 传入的是环的第一个描述符，内核把它的保留字段当作 tail。
        let shared_tail = unsafe { BufRingEntry::tail(self.entries()) }.cast_mut();
        // SAFETY: tail 字段按 u16 对齐，且用户态只以原子操作访问它。
        let shared_tail = unsafe { AtomicU16::from_ptr(shared_tail) };
        // 与内核读 tail 的 acquire 配对：内核看到新 tail 时，一定也看到了描述符。
        shared_tail.store(self.tail.get(), Ordering::Release);
    }

    fn entries(&self) -> *mut BufRingEntry {
        self.ring.start.as_ptr().cast()
    }

    fn buffer_start(&self, id: u16) -> *mut u8 {
        let offset = usize::from(id) * self.buffer_size as usize;
        // SAFETY: `id` 不超过环长，偏移落在 contents 之内。
        unsafe { self.contents.start.as_ptr().add(offset) }
    }
}

/// 一块租出的 provided buffer：内核写入的数据，只读。drop 时归还缓冲池。
pub struct ProvidedBuffer {
    pool: Rc<ProvidedBufferPool>,
    id: u16,
    len: u32,
}

impl Deref for ProvidedBuffer {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: 租约期间 buffer 不在环上，内核不会写它；前 `len` 字节是内核在
        // 交出之前写好的。
        unsafe { std::slice::from_raw_parts(self.pool.buffer_start(self.id), self.len as usize) }
    }
}

impl Drop for ProvidedBuffer {
    fn drop(&mut self) {
        self.pool.recycle(self.id);
    }
}

impl fmt::Debug for ProvidedBuffer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProvidedBuffer")
            .field("id", &self.id)
            .field("len", &self.len)
            .finish()
    }
}

/// 一段匿名映射内存：页对齐（buf_ring 的要求），按页惰性提交，所以池的名义容量
/// 不等于常驻内存。
///
/// 内核与用户态共享这段内存，因此只以裸指针暴露——对整段建立 `&[u8]` 会与内核的
/// 写入重叠。
struct MappedMemory {
    start: NonNull<u8>,
    len: usize,
}

impl MappedMemory {
    fn new(len: usize) -> io::Result<Self> {
        // SAFETY: 匿名映射不触碰任何已有内存。
        let address = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if address == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let start =
            NonNull::new(address.cast()).ok_or_else(|| io::Error::other("mmap 返回了空地址"))?;
        Ok(Self { start, len })
    }
}

impl Drop for MappedMemory {
    fn drop(&mut self) {
        // SAFETY: 映射由 `new` 建立，只在这里解除。
        unsafe { libc::munmap(self.start.as_ptr().cast(), self.len) };
    }
}

fn invalid_input(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::rc::Rc;
    use std::task::{Context, Waker};

    use super::ProvidedBufferPool;

    fn pool(count: u16) -> Rc<ProvidedBufferPool> {
        Rc::new(ProvidedBufferPool::new(count, 64).expect("合法尺寸"))
    }

    /// 读出第 `slot` 格描述符里的 buffer id。
    fn buffer_id_at(pool: &ProvidedBufferPool, slot: usize) -> u16 {
        // SAFETY: 测试里没有内核参与，读描述符不会与任何写入竞争。
        unsafe { (*pool.entries().add(slot)).bid() }
    }

    #[test]
    fn every_buffer_starts_on_the_ring() {
        let pool = pool(4);
        assert_eq!(pool.tail.get(), 4);
        assert_eq!(pool.in_use(), 0);
        for slot in 0..4 {
            assert_eq!(buffer_id_at(&pool, slot), slot as u16);
        }
    }

    #[test]
    fn a_dropped_lease_puts_its_buffer_back_at_the_tail() {
        let pool = pool(4);
        let lease = pool.lease(2, 10);
        assert_eq!(lease.len(), 10);
        assert_eq!(pool.in_use(), 1);

        drop(lease);
        assert_eq!(pool.in_use(), 0);
        assert_eq!(pool.tail.get(), 5);
        // tail 回绕：第 5 次写入落在第 0 格。
        assert_eq!(buffer_id_at(&pool, 0), 2);
    }

    #[test]
    fn sizes_the_kernel_would_reject_are_refused_up_front() {
        for count in [0, 3, 1 << 15 | 1] {
            assert!(ProvidedBufferPool::new(count, 64).is_err(), "{count} 块");
        }
        assert!(ProvidedBufferPool::new(4, 0).is_err());
        assert!(ProvidedBufferPool::new(4, u32::MAX as usize + 1).is_err());
    }

    #[test]
    fn an_exhausted_pool_waits_for_one_eighth_to_be_returned() {
        let pool = pool(64);
        let mut leases: Vec<_> = (0..64).map(|id| pool.lease(id, 1)).collect();
        drop(leases.pop());
        assert_eq!(pool.in_use(), 63);
        let mut wait = Box::pin(pool.wait_for_free_buffers());
        let mut context = Context::from_waker(Waker::noop());
        assert!(wait.as_mut().poll(&mut context).is_pending());
        for remaining in (57..=62).rev() {
            drop(leases.pop());
            assert_eq!(pool.in_use(), remaining);
            assert!(wait.as_mut().poll(&mut context).is_pending());
        }
        drop(leases.pop());
        assert_eq!(pool.in_use(), 56);
        assert!(wait.as_mut().poll(&mut context).is_ready());
        drop(leases);
        assert_eq!(pool.in_use(), 0);
    }

    #[test]
    fn small_pools_resume_after_one_buffer_returns() {
        for count in [1, 2, 4] {
            let pool = pool(count);
            let mut leases: Vec<_> = (0..count).map(|id| pool.lease(id, 1)).collect();
            let mut wait = Box::pin(pool.wait_for_free_buffers());
            let mut context = Context::from_waker(Waker::noop());
            assert!(wait.as_mut().poll(&mut context).is_pending());
            drop(leases.pop());
            assert!(wait.as_mut().poll(&mut context).is_ready());
        }
    }
}
