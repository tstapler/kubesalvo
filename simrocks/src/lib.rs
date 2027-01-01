//! A stand-in for the `rocksdb` crate: the calls Karavel makes, over a disk
//! that can lose what was not synced.
//!
//! RocksDB itself is C++ with threads and locks of its own that the simulator
//! does not see, so here it is a model, and only as good as what it promises:
//!
//! - A write is one record in one write-ahead log shared by all families, and
//!   is readable at once. It is durable once a sync that *began* after it has
//!   returned; a sync covers everything written before it.
//! - After a power loss the log holds some prefix of what was written that
//!   includes everything synced. Where it ends comes from the seed.
//! - A killed process loses nothing: what it wrote is in the page cache.
//! - Creating and dropping a family is durable at once (RocksDB syncs its
//!   manifest), and not ordered with the log.
//! - One process at a time has a database open.
//!
//! Not modelled: compaction, memtable flushes, I/O errors, a full disk, bit
//! rot, and the time anything but a sync takes.
//!
//! openraft's own storage suite, which `karavel-repl` runs against RocksDB,
//! passes on this (see the README).

use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

type Map = BTreeMap<Vec<u8>, Arc<[u8]>>;
type Families = BTreeMap<String, Arc<Map>>;

#[derive(Clone)]
enum Change {
    Put(String, Vec<u8>, Arc<[u8]>),
    Delete(String, Vec<u8>),
    DeleteRange(String, Vec<u8>, Vec<u8>),
}

fn apply(f: &mut Families, record: &[Change]) {
    for c in record {
        // A family dropped since: the record has nowhere to go.
        match c {
            Change::Put(cf, k, v) => {
                if let Some(m) = f.get_mut(cf) {
                    Arc::make_mut(m).insert(k.clone(), v.clone());
                }
            }
            Change::Delete(cf, k) => {
                if let Some(m) = f.get_mut(cf) {
                    Arc::make_mut(m).remove(k);
                }
            }
            Change::DeleteRange(cf, a, b) => {
                if let Some(m) = f.get_mut(cf) {
                    let range = (Bound::Included(&a[..]), Bound::Excluded(&b[..]));
                    let gone: Vec<Vec<u8>> = m.range::<[u8], _>(range).map(|(k, _)| k.clone()).collect();
                    let m = Arc::make_mut(m);
                    for k in gone {
                        m.remove(&k);
                    }
                }
            }
        }
    }
}

#[derive(Default)]
struct Disk {
    /// What the running process sees.
    live: Families,
    /// What is on the platter.
    durable: Families,
    /// Written, not yet synced; `first` is the number of its first record.
    wal: Vec<Arc<[Change]>>,
    first: u64,
    /// The host that has it open.
    owner: Option<usize>,
}

impl Disk {
    fn settle(&mut self, upto: u64) {
        let n = upto.saturating_sub(self.first).min(self.wal.len() as u64) as usize;
        for r in self.wal.drain(..n) {
            apply(&mut self.durable, &r);
        }
        self.first += n as u64;
    }
}

/// How long a sync takes on a host's disk.
#[derive(Clone, Copy, Debug)]
pub struct DiskOpts {
    pub sync: (u64, u64),
    /// Chance in a thousand that one takes `stall` instead.
    pub stall_per_mille: u32,
    pub stall: (u64, u64),
    /// Lie: report a sync done that was not. For showing that the checker
    /// notices; no real disk should.
    pub lies: bool,
}

impl Default for DiskOpts {
    fn default() -> Self {
        DiskOpts { sync: (100_000, 2_000_000), stall_per_mille: 5, stall: (20_000_000, 300_000_000), lies: false }
    }
}

#[derive(Default)]
struct Room {
    disks: BTreeMap<PathBuf, Arc<Mutex<Disk>>>,
    opts: BTreeMap<usize, DiskOpts>,
    hooked: bool,
    lost: u64,
}

static ROOM: Mutex<Room> = Mutex::new(Room { disks: BTreeMap::new(), opts: BTreeMap::new(), hooked: false, lost: 0 });

fn room() -> MutexGuard<'static, Room> {
    ROOM.lock().unwrap_or_else(|e| e.into_inner())
}

pub fn set_disk(host: usize, o: DiskOpts) {
    room().opts.insert(host, o);
}

/// Records that power losses have taken so far.
pub fn records_lost() -> u64 {
    room().lost
}

fn host() -> usize {
    if detsim::simulated() {
        detsim::here()
    } else {
        0
    }
}

/// A host is gone: its databases are closed, and if it lost power, cut back to
/// a prefix of their logs.
fn crashed(h: usize, power: bool) {
    let mut r = room();
    let mine: Vec<_> = r.disks.values().cloned().collect();
    for d in mine {
        let mut d = d.lock().unwrap_or_else(|e| e.into_inner());
        if d.owner != Some(h) {
            continue;
        }
        d.owner = None;
        if power {
            let n = d.wal.len() as u64;
            let keep = detsim::with_rng(|r| r.range(0, n));
            r.lost += n - keep;
            let upto = d.first + keep;
            d.settle(upto);
            d.first += d.wal.len() as u64;
            d.wal.clear();
            d.live = d.durable.clone();
        }
    }
}

#[derive(Clone, Debug)]
pub struct Error(String);

impl Error {
    fn new(s: impl Into<String>) -> Error {
        Error(s.into())
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Error {}

pub enum DBCompressionType {
    None,
}

#[derive(Clone, Default)]
pub struct Options;
impl Options {
    pub fn create_if_missing(&mut self, _: bool) {}
    pub fn create_missing_column_families(&mut self, _: bool) {}
    pub fn set_compression_type(&mut self, _: DBCompressionType) {}
    pub fn set_write_buffer_size(&mut self, _: usize) {}
    pub fn set_max_background_jobs(&mut self, _: i32) {}
}

#[derive(Default)]
pub struct WriteOptions {
    sync: bool,
}
impl WriteOptions {
    pub fn set_sync(&mut self, yes: bool) {
        self.sync = yes;
    }
}

pub struct ColumnFamilyDescriptor {
    name: String,
}
impl ColumnFamilyDescriptor {
    pub fn new(name: impl Into<String>, _: Options) -> Self {
        ColumnFamilyDescriptor { name: name.into() }
    }
}

pub struct BoundColumnFamily<'a> {
    name: String,
    of: PhantomData<&'a ()>,
}

pub trait AsColumnFamilyRef {
    fn name(&self) -> &str;
}
impl AsColumnFamilyRef for BoundColumnFamily<'_> {
    fn name(&self) -> &str {
        &self.name
    }
}
impl AsColumnFamilyRef for Arc<BoundColumnFamily<'_>> {
    fn name(&self) -> &str {
        &self.name
    }
}

#[derive(Default)]
pub struct WriteBatch {
    changes: Vec<Change>,
    bytes: usize,
}
impl WriteBatch {
    pub fn put_cf<K: AsRef<[u8]>, V: AsRef<[u8]>>(&mut self, cf: &impl AsColumnFamilyRef, k: K, v: V) {
        self.bytes += k.as_ref().len() + v.as_ref().len() + 16;
        self.changes.push(Change::Put(cf.name().into(), k.as_ref().into(), v.as_ref().into()));
    }
    pub fn delete_cf<K: AsRef<[u8]>>(&mut self, cf: &impl AsColumnFamilyRef, k: K) {
        self.bytes += k.as_ref().len() + 16;
        self.changes.push(Change::Delete(cf.name().into(), k.as_ref().into()));
    }
    pub fn delete_range_cf<K: AsRef<[u8]>>(&mut self, cf: &impl AsColumnFamilyRef, from: K, to: K) {
        self.bytes += from.as_ref().len() * 2 + 16;
        self.changes.push(Change::DeleteRange(cf.name().into(), from.as_ref().into(), to.as_ref().into()));
    }
    pub fn size_in_bytes(&self) -> usize {
        self.bytes
    }
    pub fn len(&self) -> usize {
        self.changes.len()
    }
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }
}

#[derive(Clone, Copy)]
pub enum Direction {
    Forward,
    Reverse,
}

#[derive(Clone, Copy)]
pub enum IteratorMode<'a> {
    Start,
    End,
    From(&'a [u8], Direction),
}

/// Over the family as it was when the iterator was made, as RocksDB's are.
pub struct DBIterator {
    map: Arc<Map>,
    at: Bound<Vec<u8>>,
    back: bool,
}

type Item = Result<(Box<[u8]>, Box<[u8]>), Error>;
impl Iterator for DBIterator {
    type Item = Item;
    fn next(&mut self) -> Option<Item> {
        let at = match &self.at {
            Bound::Included(k) => Bound::Included(&k[..]),
            Bound::Excluded(k) => Bound::Excluded(&k[..]),
            Bound::Unbounded => Bound::Unbounded,
        };
        let hit = if self.back {
            self.map.range::<[u8], _>((Bound::Unbounded, at)).next_back()
        } else {
            self.map.range::<[u8], _>((at, Bound::Unbounded)).next()
        };
        let (k, v) = hit.map(|(k, v)| (k.clone(), v.clone()))?;
        self.at = Bound::Excluded(k.clone());
        Some(Ok((k.into(), v.as_ref().into())))
    }
}

pub struct MultiThreaded;

pub struct DBWithThreadMode<T> {
    path: PathBuf,
    disk: Arc<Mutex<Disk>>,
    host: usize,
    mode: PhantomData<fn() -> T>,
}

impl<T> Drop for DBWithThreadMode<T> {
    fn drop(&mut self) {
        self.disk().owner = None;
    }
}

impl<T> DBWithThreadMode<T> {
    fn disk(&self) -> MutexGuard<'_, Disk> {
        self.disk.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn list_cf(_: &Options, path: impl AsRef<Path>) -> Result<Vec<String>, Error> {
        let r = room();
        let d = r.disks.get(path.as_ref()).ok_or_else(|| Error::new("no such database"))?;
        let d = d.lock().unwrap_or_else(|e| e.into_inner());
        Ok(d.live.keys().cloned().collect())
    }

    pub fn open_cf_descriptors(
        _: &Options,
        path: impl AsRef<Path>,
        cfs: impl IntoIterator<Item = ColumnFamilyDescriptor>,
    ) -> Result<Self, Error> {
        let path = path.as_ref().to_path_buf();
        let h = host();
        let disk = {
            let mut r = room();
            if detsim::simulated() && !r.hooked {
                r.hooked = true;
                detsim::on_crash(crashed);
            }
            r.disks.entry(path.clone()).or_default().clone()
        };
        {
            let mut d = disk.lock().unwrap_or_else(|e| e.into_inner());
            if d.owner.is_some() {
                return Err(Error::new(format!("lock {}/LOCK: Resource temporarily unavailable", path.display())));
            }
            d.owner = Some(h);
            for name in std::iter::once("default".to_string()).chain(cfs.into_iter().map(|c| c.name)) {
                d.live.entry(name.clone()).or_default();
                d.durable.entry(name).or_default();
            }
        }
        Ok(DBWithThreadMode { path, disk, host: h, mode: PhantomData })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn cf_handle(&self, name: &str) -> Option<Arc<BoundColumnFamily<'_>>> {
        self.disk().live.contains_key(name).then(|| Arc::new(BoundColumnFamily { name: name.into(), of: PhantomData }))
    }

    pub fn create_cf(&self, name: impl AsRef<str>, _: &Options) -> Result<(), Error> {
        let name = name.as_ref().to_string();
        let mut d = self.disk();
        if d.live.contains_key(&name) {
            return Err(Error::new("Column family already exists"));
        }
        d.live.insert(name.clone(), Default::default());
        d.durable.insert(name, Default::default());
        Ok(())
    }

    pub fn drop_cf(&self, name: &str) -> Result<(), Error> {
        let mut d = self.disk();
        d.durable.remove(name);
        d.live.remove(name).map(|_| ()).ok_or_else(|| Error::new(format!("Invalid column family: {name}")))
    }

    pub fn write_opt(&self, b: WriteBatch, o: &WriteOptions) -> Result<(), Error> {
        {
            let mut d = self.disk();
            for c in &b.changes {
                let (Change::Put(cf, ..) | Change::Delete(cf, _) | Change::DeleteRange(cf, ..)) = c;
                if !d.live.contains_key(cf) {
                    return Err(Error::new(format!("Invalid argument: column family {cf} is gone")));
                }
            }
            let record: Arc<[Change]> = b.changes.into();
            apply(&mut d.live, &record);
            d.wal.push(record);
            if !detsim::simulated() {
                let all = d.first + d.wal.len() as u64;
                d.settle(all);
            }
        }
        if o.sync {
            self.sync();
        }
        Ok(())
    }

    fn sync(&self) {
        if !detsim::simulated() {
            return;
        }
        // What was written before the sync began is what it covers.
        let upto = {
            let d = self.disk();
            d.first + d.wal.len() as u64
        };
        let o = room().opts.get(&self.host).copied().unwrap_or_default();
        let t = detsim::with_rng(|r| {
            let (lo, hi) = if r.chance(o.stall_per_mille) { o.stall } else { o.sync };
            r.range(lo, hi)
        });
        detsim::sleep(t);
        if !o.lies {
            self.disk().settle(upto);
        }
    }

    pub fn write(&self, b: WriteBatch) -> Result<(), Error> {
        self.write_opt(b, &WriteOptions::default())
    }

    pub fn put_cf_opt<K: AsRef<[u8]>, V: AsRef<[u8]>>(
        &self,
        cf: &impl AsColumnFamilyRef,
        k: K,
        v: V,
        o: &WriteOptions,
    ) -> Result<(), Error> {
        let mut b = WriteBatch::default();
        b.put_cf(cf, k, v);
        self.write_opt(b, o)
    }

    pub fn put_cf<K: AsRef<[u8]>, V: AsRef<[u8]>>(&self, cf: &impl AsColumnFamilyRef, k: K, v: V) -> Result<(), Error> {
        self.put_cf_opt(cf, k, v, &WriteOptions::default())
    }

    pub fn get_cf<K: AsRef<[u8]>>(&self, cf: &impl AsColumnFamilyRef, k: K) -> Result<Option<Vec<u8>>, Error> {
        let d = self.disk();
        let m = d.live.get(cf.name()).ok_or_else(|| Error::new("column family is gone"))?;
        Ok(m.get(k.as_ref()).map(|v| v.to_vec()))
    }

    pub fn iterator_cf(&self, cf: &impl AsColumnFamilyRef, mode: IteratorMode) -> DBIterator {
        let map = self.disk().live.get(cf.name()).cloned().unwrap_or_default();
        let (at, back) = match mode {
            IteratorMode::Start => (Bound::Unbounded, false),
            IteratorMode::End => (Bound::Unbounded, true),
            IteratorMode::From(k, d) => (Bound::Included(k.to_vec()), matches!(d, Direction::Reverse)),
        };
        DBIterator { map, at, back }
    }

    pub fn flush_wal(&self, sync: bool) -> Result<(), Error> {
        if sync {
            self.sync();
        }
        Ok(())
    }
}

pub mod checkpoint {
    //! A copy of a database, as `Checkpoint` makes one with hard links.
    use super::*;

    pub struct Checkpoint<'a, T>(&'a DBWithThreadMode<T>);

    impl<'a, T> Checkpoint<'a, T> {
        pub fn new(db: &'a DBWithThreadMode<T>) -> Result<Self, Error> {
            Ok(Checkpoint(db))
        }
        pub fn create_checkpoint(&self, dir: impl AsRef<Path>) -> Result<(), Error> {
            let live = self.0.disk().live.clone();
            let d = Disk { durable: live.clone(), live, ..Default::default() };
            room().disks.insert(dir.as_ref().to_path_buf(), Arc::new(Mutex::new(d)));
            Ok(())
        }
    }
}
