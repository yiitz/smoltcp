use core::fmt;

use managed::ManagedSlice;

#[cfg(feature = "alloc")]
use alloc::sync::Arc;

use crate::storage::RingBuffer;
#[cfg(feature = "alloc")]
use crate::storage::{BlockPool, PooledRingBuffer};

/// A TCP socket buffer.
///
/// 默认使用连续字节环形缓冲（`new`）；`lazy` 在首次写入时才分配整块环形存储；
/// `pooled` 使用基于 2KB 内存块的有界队列，按需从内存池借出并在消费后归还。
pub struct SocketBuffer<'a> {
    kind: SocketBufferKind<'a>,
}

enum SocketBufferKind<'a> {
    Ring(RingBuffer<'a, u8>),
    #[cfg(feature = "alloc")]
    Pooled(PooledRingBuffer),
}

impl<'a> SocketBuffer<'a> {
    /// Create a ring buffer with the given storage.
    pub fn new<S>(storage: S) -> SocketBuffer<'a>
    where
        S: Into<ManagedSlice<'a, u8>>,
    {
        SocketBuffer {
            kind: SocketBufferKind::Ring(RingBuffer::new(storage)),
        }
    }

    /// Create a ring buffer with a logical capacity but no backing storage.
    #[cfg(feature = "alloc")]
    pub fn lazy(capacity: usize) -> SocketBuffer<'a> {
        SocketBuffer {
            kind: SocketBufferKind::Ring(RingBuffer::lazy(capacity)),
        }
    }

    /// Create a block-queue buffer backed by `pool`.
    ///
    /// 逻辑容量立即用于窗口协商，物理存储按 2KB 块从内存池按需借出并有界持有。
    #[cfg(feature = "alloc")]
    pub fn pooled(capacity: usize, pool: Arc<dyn BlockPool>) -> SocketBuffer<'a> {
        SocketBuffer {
            kind: SocketBufferKind::Pooled(PooledRingBuffer::new(capacity, pool)),
        }
    }

    pub fn clear(&mut self) {
        match &mut self.kind {
            SocketBufferKind::Ring(ring) => ring.clear(),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.clear(),
        }
    }

    pub fn capacity(&self) -> usize {
        match &self.kind {
            SocketBufferKind::Ring(ring) => ring.capacity(),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.capacity(),
        }
    }

    pub fn len(&self) -> usize {
        match &self.kind {
            SocketBufferKind::Ring(ring) => ring.len(),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.len(),
        }
    }

    pub fn window(&self) -> usize {
        match &self.kind {
            SocketBufferKind::Ring(ring) => ring.window(),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.window(),
        }
    }

    pub fn contiguous_window(&self) -> usize {
        match &self.kind {
            SocketBufferKind::Ring(ring) => ring.contiguous_window(),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.contiguous_window(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_full(&self) -> bool {
        self.window() == 0
    }

    pub fn enqueue_many_with<'b, R, F>(&'b mut self, f: F) -> (usize, R)
    where
        F: FnOnce(&'b mut [u8]) -> (usize, R),
    {
        match &mut self.kind {
            SocketBufferKind::Ring(ring) => ring.enqueue_many_with(f),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.enqueue_many_with(f),
        }
    }

    pub fn enqueue_slice(&mut self, data: &[u8]) -> usize {
        match &mut self.kind {
            SocketBufferKind::Ring(ring) => ring.enqueue_slice(data),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.enqueue_slice(data),
        }
    }

    pub fn get_unallocated(&mut self, offset: usize, size: usize) -> &mut [u8] {
        match &mut self.kind {
            SocketBufferKind::Ring(ring) => ring.get_unallocated(offset, size),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.get_unallocated(offset, size),
        }
    }

    pub fn write_unallocated(&mut self, offset: usize, data: &[u8]) -> usize {
        match &mut self.kind {
            SocketBufferKind::Ring(ring) => ring.write_unallocated(offset, data),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.write_unallocated(offset, data),
        }
    }

    pub fn enqueue_unallocated(&mut self, count: usize) {
        match &mut self.kind {
            SocketBufferKind::Ring(ring) => ring.enqueue_unallocated(count),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.enqueue_unallocated(count),
        }
    }

    pub fn get_allocated(&self, offset: usize, size: usize) -> &[u8] {
        match &self.kind {
            SocketBufferKind::Ring(ring) => ring.get_allocated(offset, size),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.get_allocated(offset, size),
        }
    }

    pub fn read_allocated(&mut self, offset: usize, data: &mut [u8]) -> usize {
        match &mut self.kind {
            SocketBufferKind::Ring(ring) => ring.read_allocated(offset, data),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.read_allocated(offset, data),
        }
    }

    pub fn dequeue_many_with<'b, R, F>(&'b mut self, f: F) -> (usize, R)
    where
        F: FnOnce(&'b mut [u8]) -> (usize, R),
    {
        match &mut self.kind {
            SocketBufferKind::Ring(ring) => ring.dequeue_many_with(f),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.dequeue_many_with(f),
        }
    }

    pub fn dequeue_many(&mut self, size: usize) -> &mut [u8] {
        match &mut self.kind {
            SocketBufferKind::Ring(ring) => ring.dequeue_many(size),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.dequeue_many(size),
        }
    }

    pub fn dequeue_slice(&mut self, data: &mut [u8]) -> usize {
        match &mut self.kind {
            SocketBufferKind::Ring(ring) => ring.dequeue_slice(data),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.dequeue_slice(data),
        }
    }

    pub fn dequeue_allocated(&mut self, count: usize) {
        match &mut self.kind {
            SocketBufferKind::Ring(ring) => ring.dequeue_allocated(count),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => buffer.dequeue_allocated(count),
        }
    }
}

impl<'a> From<ManagedSlice<'a, u8>> for SocketBuffer<'a> {
    fn from(storage: ManagedSlice<'a, u8>) -> SocketBuffer<'a> {
        SocketBuffer::new(storage)
    }
}

#[cfg(feature = "alloc")]
impl<'a> From<alloc::vec::Vec<u8>> for SocketBuffer<'a> {
    fn from(storage: alloc::vec::Vec<u8>) -> SocketBuffer<'a> {
        SocketBuffer::new(ManagedSlice::Owned(storage))
    }
}

impl fmt::Debug for SocketBuffer<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            SocketBufferKind::Ring(ring) => f.debug_tuple("Ring").field(ring).finish(),
            #[cfg(feature = "alloc")]
            SocketBufferKind::Pooled(buffer) => f.debug_tuple("Pooled").field(buffer).finish(),
        }
    }
}
