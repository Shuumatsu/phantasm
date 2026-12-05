use std::cell::Cell;
use std::fmt;
use std::future::Future;
use std::io;
use std::ops::Deref;
use std::ptr::{self, NonNull};
use std::rc::Rc;
use std::sync::atomic::{AtomicU16, Ordering};

use io_uring::types::BufRingEntry;

use crate::runtime::watermark_gate::{WatermarkGate, Watermarks};

pub(crate) const PROVIDED_BUFFER_GROUP: u16 = 0;

pub const MAX_PROVIDED_BUFFER_COUNT: u16 = 1 << 15;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ProvidedBufferConfigError {
    #[error(
        "provided buffer 个数必须是不超过 {MAX_PROVIDED_BUFFER_COUNT} 的 2 的幂，实际为 {count}"
    )]
    InvalidCount { count: u16 },
    #[error("provided buffer 大小必须在 1..=u32::MAX 之内，实际为 {size}")]
    InvalidSize { size: usize },
    #[error("provided buffer 总字节数（{count} × {size}）超出地址空间上限")]
    PoolBytesOverflow { count: u16, size: usize },
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ValidatedPoolDimensions {
    count: u16,
    size: u32,
    total_bytes: usize,
}

pub(super) fn validate_pool_dimensions(
    buffer_count: u16,
    buffer_size: usize,
) -> Result<ValidatedPoolDimensions, ProvidedBufferConfigError> {
    if !buffer_count.is_power_of_two() || buffer_count > MAX_PROVIDED_BUFFER_COUNT {
        return Err(ProvidedBufferConfigError::InvalidCount {
            count: buffer_count,
        });
    }
    let size = u32::try_from(buffer_size)
        .ok()
        .filter(|&size| size > 0)
        .ok_or(ProvidedBufferConfigError::InvalidSize { size: buffer_size })?;
    let total_bytes = usize::from(buffer_count).checked_mul(buffer_size).ok_or(
        ProvidedBufferConfigError::PoolBytesOverflow {
            count: buffer_count,
            size: buffer_size,
        },
    )?;
    Ok(ValidatedPoolDimensions {
        count: buffer_count,
        size,
        total_bytes,
    })
}

pub(super) struct ProvidedBufferPool {
    ring: MappedMemory,
    contents: MappedMemory,
    buffer_size: u32,
    index_mask: u16,
    tail: Cell<u16>,
    leased: WatermarkGate,
}

impl ProvidedBufferPool {
    pub(super) fn new(buffer_count: u16, buffer_size: usize) -> io::Result<Self> {
        let ValidatedPoolDimensions {
            count: buffer_count,
            size: buffer_size,
            total_bytes,
        } = validate_pool_dimensions(buffer_count, buffer_size)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

        let count = usize::from(buffer_count);
        let reserve = (count / 8).max(1);
        let pool = Self {
            ring: MappedMemory::new(count * size_of::<BufRingEntry>())?,
            contents: MappedMemory::new(total_bytes)?,
            buffer_size,
            index_mask: buffer_count - 1,
            tail: Cell::new(0),
            leased: WatermarkGate::new(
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

    pub(super) fn ring_address(&self) -> u64 {
        self.ring.start.as_ptr() as u64
    }

    pub(super) fn buffer_count(&self) -> u16 {
        self.index_mask + 1
    }

    pub(super) fn leased_count(&self) -> usize {
        self.leased.used()
    }

    pub(super) fn wait_for_admission(&self) -> impl Future<Output = ()> + '_ {
        self.leased.wait_for_admission()
    }

    pub(super) fn lease(self: &Rc<Self>, id: u16, len: u32) -> ProvidedBufferLease {
        debug_assert!(id <= self.index_mask, "内核交回了池外的 buffer id {id}");
        debug_assert!(len <= self.buffer_size, "写入长度 {len} 超过 buffer 大小");
        self.leased.charge(1);
        ProvidedBufferLease {
            pool: Rc::clone(self),
            id,
            len,
        }
    }

    fn recycle(&self, id: u16) {
        self.put_on_ring(id);
        self.publish_tail();
        self.leased.release(1);
    }

    /// 要等 [`Self::publish_tail`] 之后内核才看得到。
    fn put_on_ring(&self, id: u16) {
        let tail = self.tail.get();
        let slot = usize::from(tail & self.index_mask);
        // SAFETY: 下标经过掩码，落在环内。环上最多同时有 `buffer_count` 块 buffer，而这一块
        // 此前是租出的，所以 tail 这一格不在内核可取的范围里。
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

pub(crate) struct ProvidedBufferLease {
    pool: Rc<ProvidedBufferPool>,
    id: u16,
    len: u32,
}

impl Deref for ProvidedBufferLease {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: 租约期间 buffer 不在环上，内核不会写它；前 `len` 字节是内核在
        // 交出之前写好的。
        unsafe { std::slice::from_raw_parts(self.pool.buffer_start(self.id), self.len as usize) }
    }
}

impl Drop for ProvidedBufferLease {
    fn drop(&mut self) {
        self.pool.recycle(self.id);
    }
}

impl fmt::Debug for ProvidedBufferLease {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProvidedBufferLease")
            .field("id", &self.id)
            .field("len", &self.len)
            .finish()
    }
}

/// 页对齐是 buf_ring 的要求。内核与用户态共享这段内存，所以只以裸指针暴露：对整段
/// 建立 `&[u8]` 会与内核的写入重叠。
struct MappedMemory {
    start: NonNull<u8>,
    len: usize,
}

impl MappedMemory {
    fn new(len: usize) -> io::Result<Self> {
        let address = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE,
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
        unsafe { libc::munmap(self.start.as_ptr().cast(), self.len) };
    }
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

    #[test]
    fn an_exhausted_pool_waits_for_one_eighth_to_be_returned() {
        let pool = pool(64);
        let mut leases: Vec<_> = (0..64).map(|id| pool.lease(id, 1)).collect();
        drop(leases.pop());
        assert_eq!(pool.leased_count(), 63);
        let mut wait = Box::pin(pool.wait_for_admission());
        let mut context = Context::from_waker(Waker::noop());
        assert!(wait.as_mut().poll(&mut context).is_pending());
        for remaining in (57..=62).rev() {
            drop(leases.pop());
            assert_eq!(pool.leased_count(), remaining);
            assert!(wait.as_mut().poll(&mut context).is_pending());
        }
        drop(leases.pop());
        assert_eq!(pool.leased_count(), 56);
        assert!(wait.as_mut().poll(&mut context).is_ready());
        drop(leases);
        assert_eq!(pool.leased_count(), 0);
    }
}
