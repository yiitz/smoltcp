//! 基于固定 2KB 内存块的有界循环缓冲。
//!
//! 逻辑窗口容量保持不变（用于 TCP 窗口协商），物理存储按逻辑偏移按需从
//! [`BlockPool`] 借出 2KB 块；块的数量与窗口相交的块数一致，因此有界；
//! 数据消费越过块边界、清空缓冲或 socket 关闭时，块立即归还给提供者（内存池）。

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::fmt;

/// 默认块大小：2KB（对应内存池最小档位）。
pub const BLOCK_SIZE: usize = 2048;

/// 一块拥有底层存储的固定大小缓冲。
pub trait PoolBlock: Send + Sync {
    fn as_slice(&self) -> &[u8];
    fn as_mut_slice(&mut self) -> &mut [u8];
}

/// 块提供者；通常由上层用 `tunnel-buffer::BufferPool` 实现。
pub trait BlockPool: Send + Sync {
    /// 借出一块至少 `size` 字节的缓冲（当前实现固定 `BLOCK_SIZE`）。
    fn acquire_block(&self, size: usize) -> Box<dyn PoolBlock>;
}

struct BlockEntry {
    /// 该块对应的绝对逻辑块序号（字节绝对偏移 / BLOCK_SIZE）。
    block_index: usize,
    block: Box<dyn PoolBlock>,
}

/// 槽位按块序号取模复用；窗口最多跨 `ceil(capacity / BLOCK_SIZE) + 1` 个块。
pub struct PooledRingBuffer {
    capacity: usize,
    block_size: usize,
    slot_count: usize,
    /// 逻辑头部已消费的绝对字节偏移。
    front: usize,
    /// 连续已分配字节数。
    length: usize,
    /// 已回收到的绝对块序号（早于它的块都已归还内存池）。
    reclaimed_before: usize,
    slots: Vec<Option<BlockEntry>>,
    pool: Arc<dyn BlockPool>,
}

impl fmt::Debug for PooledRingBuffer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PooledRingBuffer")
            .field("capacity", &self.capacity)
            .field("block_size", &self.block_size)
            .field("front", &self.front)
            .field("length", &self.length)
            .field(
                "allocated_blocks",
                &self.slots.iter().filter(|slot| slot.is_some()).count(),
            )
            .finish()
    }
}

impl PooledRingBuffer {
    pub fn new(capacity: usize, pool: Arc<dyn BlockPool>) -> Self {
        Self::with_block_size(capacity, BLOCK_SIZE, pool)
    }

    pub fn with_block_size(capacity: usize, block_size: usize, pool: Arc<dyn BlockPool>) -> Self {
        assert!(block_size > 0, "block size must be > 0");
        let slot_count = if capacity == 0 {
            0
        } else {
            capacity.div_ceil(block_size) + 1
        };
        Self {
            capacity,
            block_size,
            slot_count,
            front: 0,
            length: 0,
            reclaimed_before: 0,
            // 槽位数组延迟到首次需要块时再分配，保持空闲连接零额外分配。
            slots: Vec::new(),
            pool,
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.length
    }

    pub fn window(&self) -> usize {
        self.capacity - self.length
    }

    pub fn contiguous_window(&self) -> usize {
        if self.window() == 0 || self.capacity == 0 {
            return 0;
        }
        let tail = self.front + self.length;
        let in_block = tail % self.block_size;
        self.window().min(self.block_size - in_block)
    }

    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    pub fn is_full(&self) -> bool {
        self.window() == 0
    }

    /// 当前持有的块数（测试/调试用）。
    pub fn allocated_blocks(&self) -> usize {
        self.slots.iter().filter(|slot| slot.is_some()).count()
    }

    pub fn clear(&mut self) {
        self.slots.clear();
        self.front = 0;
        self.length = 0;
        self.reclaimed_before = 0;
    }

    /// 归还已经完全消费（早于逻辑头部所在块）的块。
    fn reclaim_consumed(&mut self) {
        if self.slot_count == 0 || self.slots.is_empty() {
            return;
        }
        let threshold = self.front / self.block_size;
        while self.reclaimed_before < threshold {
            let block_index = self.reclaimed_before;
            let slot = self.block_slot(block_index);
            if let Some(entry) = &self.slots[slot]
                && entry.block_index == block_index
            {
                self.slots[slot] = None;
            }
            self.reclaimed_before += 1;
        }
    }

    fn ensure_slots(&mut self) {
        if self.slots.is_empty() && self.slot_count > 0 {
            self.slots.resize_with(self.slot_count, || None);
        }
    }

    fn block_slot(&self, block_index: usize) -> usize {
        block_index % self.slot_count
    }

    /// 确保 `block_index` 对应的块已分配，返回其槽位下标。
    fn ensure_block(&mut self, block_index: usize) -> usize {
        self.ensure_slots();
        let slot = self.block_slot(block_index);
        let need_alloc = match &self.slots[slot] {
            Some(entry) => entry.block_index != block_index,
            None => true,
        };
        if need_alloc {
            let mut block = self.pool.acquire_block(self.block_size);
            let bytes = block.as_mut_slice();
            debug_assert!(bytes.len() >= self.block_size);
            bytes[..self.block_size].fill(0);
            // 槽位被新的块序号复用时，旧块应由 dequeue/clear 释放；此处兜底丢弃。
            self.slots[slot] = Some(BlockEntry { block_index, block });
        }
        slot
    }

    fn unallocated_range(&self, offset: usize, requested: usize) -> Option<(usize, usize)> {
        if offset > self.window() || requested == 0 || self.capacity == 0 {
            return None;
        }
        let available = self.window() - offset;
        let size = requested.min(available);
        Some((self.front + self.length + offset, size))
    }

    fn copy_into_unallocated(&mut self, mut abs: usize, mut data: &[u8]) {
        while !data.is_empty() {
            let block_index = abs / self.block_size;
            let in_block = abs % self.block_size;
            let slot = self.ensure_block(block_index);
            let take = data.len().min(self.block_size - in_block);
            let block = self.slots[slot]
                .as_mut()
                .expect("block allocated")
                .block
                .as_mut_slice();
            block[in_block..in_block + take].copy_from_slice(&data[..take]);
            abs += take;
            data = &data[take..];
        }
    }

    /// 在已分配尾部之后偏移 `offset` 处写入数据，返回写入字节数。
    pub fn write_unallocated(&mut self, offset: usize, data: &[u8]) -> usize {
        self.reclaim_consumed();
        let Some((abs, size)) = self.unallocated_range(offset, data.len()) else {
            return 0;
        };
        self.copy_into_unallocated(abs, &data[..size]);
        size
    }

    /// 返回未分配区域从 `offset` 起、单块内连续的可写切片。
    pub fn get_unallocated(&mut self, offset: usize, size: usize) -> &mut [u8] {
        self.reclaim_consumed();
        let Some((abs, size)) = self.unallocated_range(offset, size) else {
            return &mut [];
        };
        let block_index = abs / self.block_size;
        let in_block = abs % self.block_size;
        let take = size.min(self.block_size - in_block);
        let slot = self.ensure_block(block_index);
        let block = self.slots[slot]
            .as_mut()
            .expect("block allocated")
            .block
            .as_mut_slice();
        &mut block[in_block..in_block + take]
    }

    /// 把前 `count` 个未分配字节标记为连续已分配。
    pub fn enqueue_unallocated(&mut self, count: usize) {
        self.reclaim_consumed();
        assert!(count <= self.window());
        if count == 0 {
            return;
        }
        let start = self.front + self.length;
        let end = start + count;
        let mut block_index = start / self.block_size;
        let last_block = (end - 1) / self.block_size;
        while block_index <= last_block {
            self.ensure_block(block_index);
            block_index += 1;
        }
        self.length += count;
    }

    /// 写入并分配一段连续数据（不超过剩余窗口），返回实际写入字节数。
    pub fn enqueue_slice(&mut self, data: &[u8]) -> usize {
        self.reclaim_consumed();
        let size = data.len().min(self.window());
        if size == 0 {
            return 0;
        }
        let abs = self.front + self.length;
        self.copy_into_unallocated(abs, &data[..size]);
        self.length += size;
        size
    }

    pub fn enqueue_many_with<'b, R, F>(&'b mut self, f: F) -> (usize, R)
    where
        F: FnOnce(&'b mut [u8]) -> (usize, R),
    {
        self.reclaim_consumed();
        let window = self.window();
        if window == 0 {
            let (size, result) = f(&mut []);
            assert!(size == 0);
            return (0, result);
        }
        let tail = self.front + self.length;
        let block_index = tail / self.block_size;
        let in_block = tail % self.block_size;
        let max_size = window.min(self.block_size - in_block);
        let slot = self.ensure_block(block_index);
        let block = self.slots[slot]
            .as_mut()
            .expect("block allocated")
            .block
            .as_mut_slice();
        let (size, result) = f(&mut block[in_block..in_block + max_size]);
        assert!(size <= max_size);
        self.length += size;
        (size, result)
    }

    /// 返回从逻辑头部偏移 `offset` 起的连续已分配切片（单块范围内）。
    pub fn get_allocated(&self, offset: usize, size: usize) -> &[u8] {
        if offset >= self.length || self.slots.is_empty() {
            return &[];
        }
        let limit = (self.length - offset).min(size);
        if limit == 0 {
            return &[];
        }
        let abs = self.front + offset;
        let block_index = abs / self.block_size;
        let in_block = abs % self.block_size;
        let slot = self.block_slot(block_index);
        let Some(entry) = &self.slots[slot] else {
            return &[];
        };
        if entry.block_index != block_index {
            return &[];
        }
        let available = self.block_size - in_block;
        let take = limit.min(available);
        let bytes = entry.block.as_slice();
        if bytes.len() < in_block + take {
            return &[];
        }
        &bytes[in_block..in_block + take]
    }

    pub fn read_allocated(&self, offset: usize, data: &mut [u8]) -> usize {
        let mut cursor = offset;
        let mut copied = 0;
        while copied < data.len() && cursor < self.length {
            let slice = self.get_allocated(cursor, data.len() - copied);
            if slice.is_empty() {
                break;
            }
            data[copied..copied + slice.len()].copy_from_slice(slice);
            copied += slice.len();
            cursor += slice.len();
        }
        copied
    }

    pub fn dequeue_many_with<'b, R, F>(&'b mut self, f: F) -> (usize, R)
    where
        F: FnOnce(&'b mut [u8]) -> (usize, R),
    {
        self.reclaim_consumed();
        if self.length == 0 || self.slots.is_empty() {
            let (size, result) = f(&mut []);
            assert!(size == 0);
            return (0, result);
        }
        let abs = self.front;
        let block_index = abs / self.block_size;
        let in_block = abs % self.block_size;
        let max_size = self.length.min(self.block_size - in_block);
        let slot = self.block_slot(block_index);
        let available = match &mut self.slots[slot] {
            Some(entry) if entry.block_index == block_index => {
                let bytes = entry.block.as_mut_slice();
                &mut bytes[in_block..in_block + max_size]
            }
            _ => {
                let (size, result) = f(&mut []);
                assert!(size == 0);
                return (0, result);
            }
        };
        let (size, result) = f(available);
        assert!(size <= max_size);
        // 返回的 R 可能借用该块切片，因此这里只推进逻辑偏移，块回收留到
        // 下一次 dequeue_allocated/clear/drop（此时借用已经结束）。
        self.front += size;
        self.length -= size;
        (size, result)
    }

    /// 取出最多 `size` 字节的连续已分配切片并出队。
    pub fn dequeue_many(&mut self, size: usize) -> &mut [u8] {
        self.dequeue_many_with(|buf| {
            let size = size.min(buf.len());
            (size, &mut buf[..size])
        })
        .1
    }

    pub fn dequeue_slice(&mut self, data: &mut [u8]) -> usize {
        self.reclaim_consumed();
        let read = self.read_allocated(0, data);
        self.dequeue_allocated(read);
        read
    }

    pub fn dequeue_allocated(&mut self, count: usize) {
        self.reclaim_consumed();
        assert!(count <= self.length);
        if count == 0 {
            return;
        }
        self.front += count;
        self.length -= count;
        self.reclaim_consumed();
    }
}

#[cfg(all(test, feature = "std"))]
mod tests {
    use super::*;
    use alloc::sync::Arc;
    use core::sync::atomic::{AtomicUsize, Ordering};

    struct SharedTestPool {
        acquired: AtomicUsize,
        released: Arc<AtomicUsize>,
    }

    struct SharedTestBlock {
        data: Vec<u8>,
        released: Arc<AtomicUsize>,
    }

    impl PoolBlock for SharedTestBlock {
        fn as_slice(&self) -> &[u8] {
            &self.data
        }

        fn as_mut_slice(&mut self) -> &mut [u8] {
            &mut self.data
        }
    }

    impl Drop for SharedTestBlock {
        fn drop(&mut self) {
            self.released.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl BlockPool for SharedTestPool {
        fn acquire_block(&self, size: usize) -> Box<dyn PoolBlock> {
            self.acquired.fetch_add(1, Ordering::Relaxed);
            Box::new(SharedTestBlock {
                data: alloc::vec![0; size],
                released: Arc::clone(&self.released),
            })
        }
    }

    fn test_pool() -> (Arc<SharedTestPool>, Arc<AtomicUsize>) {
        let released = Arc::new(AtomicUsize::new(0));
        let pool = Arc::new(SharedTestPool {
            acquired: AtomicUsize::new(0),
            released: Arc::clone(&released),
        });
        (pool, released)
    }

    #[test]
    fn allocates_blocks_on_demand_and_returns_on_dequeue() {
        let (pool, released) = test_pool();
        let mut ring = PooledRingBuffer::new(64 * 1024, pool.clone());
        assert_eq!(ring.allocated_blocks(), 0);
        assert_eq!(ring.len(), 0);

        let data = alloc::vec![7u8; 5000];
        assert_eq!(ring.enqueue_slice(&data), 5000);
        assert_eq!(ring.len(), 5000);
        assert_eq!(ring.allocated_blocks(), 3);
        let mut out = alloc::vec![0u8; 5000];
        assert_eq!(ring.read_allocated(0, &mut out), 5000);
        assert!(out.iter().all(|&b| b == 7));
        ring.dequeue_allocated(2048);
        assert_eq!(ring.len(), 2952);
        // 第一个块越过块边界后归还。
        assert_eq!(released.load(Ordering::Relaxed), 1);
        assert_eq!(ring.allocated_blocks(), 2);
        ring.clear();
        assert_eq!(ring.allocated_blocks(), 0);
        assert_eq!(released.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn out_of_order_writes_are_committed_by_enqueue_unallocated() {
        let (pool, _released) = test_pool();
        let mut ring = PooledRingBuffer::new(8192, pool);
        // 先写后面的数据（偏移 3），再写前面数据并提交。
        assert_eq!(ring.write_unallocated(3, b"def"), 3);
        assert_eq!(ring.write_unallocated(0, b"abc"), 3);
        ring.enqueue_unallocated(6);
        let mut out = alloc::vec![0u8; 6];
        assert_eq!(ring.read_allocated(0, &mut out), 6);
        assert_eq!(&out, b"abcdef");
        assert_eq!(ring.allocated_blocks(), 1);
    }

    #[test]
    fn enqueue_many_and_dequeue_many_respect_block_boundaries() {
        let (pool, _released) = test_pool();
        let mut ring = PooledRingBuffer::new(4096, pool);
        let (size, ()) = ring.enqueue_many_with(|buf| {
            let n = buf.len().min(3000);
            buf[..n].fill(1);
            (n, ())
        });
        assert_eq!(size, 2048);
        let (size, ()) = ring.enqueue_many_with(|buf| {
            let n = buf.len().min(952);
            buf[..n].fill(2);
            (n, ())
        });
        assert_eq!(size, 952);
        assert_eq!(ring.len(), 3000);
        let mut first = alloc::vec![0u8; 2048];
        let (n, ()) = ring.dequeue_many_with(|buf| {
            first.copy_from_slice(buf);
            (buf.len(), ())
        });
        assert_eq!(n, 2048);
        assert!(first.iter().all(|&b| b == 1));
        assert_eq!(ring.len(), 952);
    }

    #[test]
    fn block_count_is_bounded_by_window() {
        let (pool, _released) = test_pool();
        let mut ring = PooledRingBuffer::new(4096, pool);
        // 窗口 4096 字节最多跨 3 个块槽位；乱序写入不会无限增加块。
        ring.write_unallocated(0, &[1]);
        ring.write_unallocated(2048, &[2]);
        ring.write_unallocated(1, &[3]);
        ring.write_unallocated(2049, &[4]);
        ring.enqueue_unallocated(2050);
        assert_eq!(ring.allocated_blocks(), 2);
        let mut out = alloc::vec![0u8; 2050];
        assert_eq!(ring.read_allocated(0, &mut out), 2050);
        assert_eq!(out[0], 1);
        assert_eq!(out[1], 3);
        assert_eq!(out[2048], 2);
        assert_eq!(out[2049], 4);
        ring.dequeue_allocated(2048);
        // 块 0 完全消费后归还，只剩包含未消费字节的块 1。
        assert_eq!(ring.allocated_blocks(), 1);
    }

    #[test]
    fn get_unallocated_returns_block_contiguous_view() {
        let (pool, _released) = test_pool();
        let mut ring = PooledRingBuffer::new(4096, pool);
        let first = ring.get_unallocated(0, 3000);
        assert_eq!(first.len(), 2048);
        first.fill(9);
        let second = ring.get_unallocated(2048, 100);
        assert_eq!(second.len(), 100);
        second.fill(8);
        ring.enqueue_unallocated(2148);
        let mut out = alloc::vec![0u8; 2148];
        assert_eq!(ring.read_allocated(0, &mut out), 2148);
        assert!(out[..2048].iter().all(|&b| b == 9));
        assert!(out[2048..].iter().all(|&b| b == 8));
    }
}
