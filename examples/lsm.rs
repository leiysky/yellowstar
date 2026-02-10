/// A simple LSM (Log-Structured Merge-tree) storage engine built on yellowstar.
///
/// Architecture:
///   - Key space is hash-partitioned across cores.
///   - Each core owns a **Shard** containing:
///       - Active memtable (BTreeMap) for writes
///       - Immutable memtable queue (flushed to SSTables)
///       - Sorted-string-table (SSTable) list on disk
///       - Write-ahead log (WAL) for durability
///   - Reads check: active memtable → immutable memtables → SSTables (newest first)
///   - Flush: freezes the active memtable and "writes" it as an SSTable.
///   - All operations on a shard are single-threaded (no locks).
///
/// This is intentionally simplified to demonstrate the yellowstar programming
/// model. A production engine would add bloom filters, block indexes, compression,
/// compaction, proper file I/O, etc.
use std::collections::BTreeMap;

use yellowstar::{RuntimeBuilder, Sharded, core_count};

// ---------------------------------------------------------------------------
// SSTable — in-memory simulation of an on-disk sorted file
// ---------------------------------------------------------------------------

/// Simulated SSTable: an immutable sorted map that in a real system would be
/// a file on disk with block indexes and a bloom filter.
struct SSTable {
    id: u64,
    data: BTreeMap<Vec<u8>, Option<Vec<u8>>>, // None = tombstone
}

// ---------------------------------------------------------------------------
// WAL entry
// ---------------------------------------------------------------------------

enum WalEntry {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

// ---------------------------------------------------------------------------
// Per-core shard
// ---------------------------------------------------------------------------

struct Shard {
    /// Active (mutable) memtable.
    memtable: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// Bytes written to the active memtable (triggers flush).
    memtable_bytes: usize,
    /// Frozen memtables waiting to be flushed.
    immutable: Vec<BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
    /// "On-disk" SSTables, newest first.
    sstables: Vec<SSTable>,
    /// Write-ahead log (in-memory simulation).
    wal: Vec<WalEntry>,
    /// Next SSTable id.
    next_sstable_id: u64,
    /// Stats.
    writes: u64,
    reads: u64,
    flushes: u64,
}

/// Flush threshold in bytes.
const MEMTABLE_FLUSH_THRESHOLD: usize = 4 * 1024; // 4 KiB for demo purposes

impl Shard {
    fn new() -> Self {
        Self {
            memtable: BTreeMap::new(),
            memtable_bytes: 0,
            immutable: Vec::new(),
            sstables: Vec::new(),
            wal: Vec::new(),
            next_sstable_id: 0,
            writes: 0,
            reads: 0,
            flushes: 0,
        }
    }

    /// Write a key-value pair.
    fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.wal.push(WalEntry::Put(key.clone(), value.clone()));
        self.memtable_bytes += key.len() + value.len();
        self.memtable.insert(key, Some(value));
        self.writes += 1;
        self.maybe_flush();
    }

    /// Delete a key (write a tombstone).
    fn delete(&mut self, key: Vec<u8>) {
        self.wal.push(WalEntry::Delete(key.clone()));
        self.memtable_bytes += key.len();
        self.memtable.insert(key, None);
        self.writes += 1;
        self.maybe_flush();
    }

    /// Point lookup — check memtable, immutables, then SSTables.
    fn get(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        self.reads += 1;

        // 1. Active memtable.
        if let Some(entry) = self.memtable.get(key) {
            return entry.clone(); // None means tombstone → key deleted
        }

        // 2. Immutable memtables (newest first).
        for imm in self.immutable.iter().rev() {
            if let Some(entry) = imm.get(key) {
                return entry.clone();
            }
        }

        // 3. SSTables (newest first).
        for sst in &self.sstables {
            if let Some(entry) = sst.data.get(key) {
                return entry.clone();
            }
        }

        None
    }

    /// Scan a key range [start, end).
    fn scan(&mut self, start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.reads += 1;

        let start_vec = start.to_vec();
        let end_vec = end.to_vec();

        // Merge all levels into a single BTreeMap (newer entries win).
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();

        // SSTables oldest first so newer entries overwrite.
        for sst in self.sstables.iter().rev() {
            for (k, v) in sst.data.range(start_vec.clone()..end_vec.clone()) {
                merged.insert(k.clone(), v.clone());
            }
        }
        for imm in &self.immutable {
            for (k, v) in imm.range(start_vec.clone()..end_vec.clone()) {
                merged.insert(k.clone(), v.clone());
            }
        }
        for (k, v) in self.memtable.range(start_vec..end_vec) {
            merged.insert(k.clone(), v.clone());
        }

        merged
            .into_iter()
            .filter_map(|(k, v)| v.map(|val| (k, val)))
            .collect()
    }

    /// If the memtable exceeds the threshold, freeze it and flush.
    fn maybe_flush(&mut self) {
        if self.memtable_bytes >= MEMTABLE_FLUSH_THRESHOLD {
            self.flush();
        }
    }

    /// Freeze the active memtable and write it out as an SSTable.
    fn flush(&mut self) {
        if self.memtable.is_empty() {
            return;
        }

        let frozen = std::mem::take(&mut self.memtable);
        self.memtable_bytes = 0;

        // In a real engine we'd write to disk here. We simulate it by
        // converting the frozen memtable directly into an SSTable.
        let sst = SSTable {
            id: self.next_sstable_id,
            data: frozen,
        };
        self.next_sstable_id += 1;
        self.sstables.insert(0, sst); // newest first

        // Clear the WAL since data is now durable in the SSTable.
        self.wal.clear();
        self.flushes += 1;
    }

    fn stats(&self) -> ShardStats {
        ShardStats {
            writes: self.writes,
            reads: self.reads,
            flushes: self.flushes,
            sstable_count: self.sstables.len() as u64,
            memtable_entries: self.memtable.len() as u64,
        }
    }
}

#[derive(Debug, Clone)]
struct ShardStats {
    writes: u64,
    reads: u64,
    flushes: u64,
    sstable_count: u64,
    memtable_entries: u64,
}

// ---------------------------------------------------------------------------
// Key routing — hash-partition keys to cores
// ---------------------------------------------------------------------------

fn route_key(key: &[u8], nr_cores: usize) -> usize {
    // Simple FNV-1a-like hash.
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    (h as usize) % nr_cores
}

// ---------------------------------------------------------------------------
// Public-facing DB handle (wraps Sharded<Shard>)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct LsmDb {
    shards: Sharded<Shard>,
    nr_cores: usize,
}

impl LsmDb {
    fn new(nr_cores: usize) -> Self {
        Self {
            shards: Sharded::new(nr_cores),
            nr_cores,
        }
    }

    async fn open(&self) {
        self.shards.start(Shard::new).await;
    }

    /// Put a key-value pair. Routes to the owning core.
    async fn put(&self, key: Vec<u8>, value: Vec<u8>) {
        let target = route_key(&key, self.nr_cores);
        let db = self.clone();
        yellowstar::smp::submit_to(target, move || async move {
            db.shards.local_mut().put(key, value);
        })
        .await;
    }

    /// Get a value by key. Routes to the owning core.
    async fn get(&self, key: Vec<u8>) -> Option<Vec<u8>> {
        let target = route_key(&key, self.nr_cores);
        let db = self.clone();
        yellowstar::smp::submit_to(
            target,
            move || async move { db.shards.local_mut().get(&key) },
        )
        .await
    }

    /// Delete a key.
    async fn delete(&self, key: Vec<u8>) {
        let target = route_key(&key, self.nr_cores);
        let db = self.clone();
        yellowstar::smp::submit_to(target, move || async move {
            db.shards.local_mut().delete(key);
        })
        .await;
    }

    /// Force flush all shards.
    async fn flush_all(&self) {
        let db = self.clone();
        yellowstar::smp::invoke_on_all(move || {
            let db = db.clone();
            async move {
                db.shards.local_mut().flush();
            }
        })
        .await;
    }

    /// Collect stats from all shards.
    async fn stats(&self) -> Vec<ShardStats> {
        self.shards
            .map(|shard| {
                let s = shard.stats();
                async move { s }
            })
            .await
    }

    async fn close(&self) {
        self.flush_all().await;
        self.shards.stop().await;
    }
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

fn main() {
    println!("=== Yellowstar LSM Storage Engine Example ===\n");

    RuntimeBuilder::new().cores(4).run(|| async {
        let nr = core_count();
        let db = LsmDb::new(nr);
        db.open().await;

        println!("[phase 1] bulk write 10,000 key-value pairs\n");

        // Write 10k keys. Each key is routed to its owning core automatically.
        for i in 0u64..10_000 {
            let key = format!("key-{:06}", i).into_bytes();
            let val = format!("value-{:06}", i).into_bytes();
            db.put(key, val).await;
        }

        // Print stats after bulk write.
        let stats = db.stats().await;
        for (core_id, s) in stats.iter().enumerate() {
            println!(
                "  core {} — writes: {}, sstables: {}, memtable entries: {}",
                core_id, s.writes, s.sstable_count, s.memtable_entries
            );
        }
        let total_writes: u64 = stats.iter().map(|s| s.writes).sum();
        println!("  total writes: {}\n", total_writes);

        // ---------------------------------------------------------------
        println!("[phase 2] point reads\n");

        // Read back some keys.
        for i in [0, 42, 999, 5000, 9999] {
            let key = format!("key-{:06}", i).into_bytes();
            let val = db.get(key).await;
            println!(
                "  get(key-{:06}) = {:?}",
                i,
                val.map(|v| String::from_utf8_lossy(&v).to_string())
            );
        }

        // Non-existent key.
        let missing = db.get(b"no-such-key".to_vec()).await;
        println!("  get(no-such-key) = {:?}\n", missing);

        // ---------------------------------------------------------------
        println!("[phase 3] delete + verify\n");

        db.delete(b"key-000042".to_vec()).await;
        let after_delete = db.get(b"key-000042".to_vec()).await;
        println!("  after delete: get(key-000042) = {:?}", after_delete);
        assert!(after_delete.is_none());
        println!("  tombstone verified\n");

        // ---------------------------------------------------------------
        println!("[phase 4] manual flush\n");

        db.flush_all().await;
        let stats = db.stats().await;
        for (core_id, s) in stats.iter().enumerate() {
            println!(
                "  core {} — flushes: {}, sstables: {}, memtable entries: {}",
                core_id, s.flushes, s.sstable_count, s.memtable_entries
            );
        }
        println!();

        // ---------------------------------------------------------------
        println!("[phase 5] range scan on one shard\n");

        // Scan is local to a shard — we pick core 0 and scan a key range.
        let db2 = db.clone();
        let results = yellowstar::smp::submit_to(0, move || async move {
            db2.shards.local_mut().scan(b"key-000", b"key-001")
        })
        .await;
        println!(
            "  scan [key-000, key-001) on core 0 returned {} entries:",
            results.len()
        );
        for (k, v) in results.iter().take(5) {
            println!(
                "    {} => {}",
                String::from_utf8_lossy(k),
                String::from_utf8_lossy(v)
            );
        }
        if results.len() > 5 {
            println!("    ... and {} more", results.len() - 5);
        }
        println!();

        // ---------------------------------------------------------------
        db.close().await;
        println!("=== LSM example complete ===");
    });
}
