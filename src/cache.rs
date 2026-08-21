use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use sha3::{Digest, Keccak256};
use yakvdb::api::{KV, Store};

const EMPTY: &str = "0xc5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470";

pub struct Cache {
    dir: PathBuf,
    storage: Arc<KV>,
    account: Arc<KV>,
}

impl Drop for Cache {
    fn drop(&mut self) {
        let _ = self.storage.sync();
        let _ = self.account.sync();
    }
}

/// yakvdb >= 0.7 serializes whole tree operations internally -- readers share, a
/// writer excludes everyone -- so the handle is shared as-is. The calls are still
/// synchronous file I/O, so they run on the blocking pool rather than a reactor
/// thread.
async fn kv_op<T, F>(kv: &Arc<KV>, f: F) -> anyhow::Result<T>
where
    F: FnOnce(&KV) -> anyhow::Result<T> + Send + 'static,
    T: Send + 'static,
{
    let kv = kv.clone();
    tokio::task::spawn_blocking(move || f(&kv)).await?
}

async fn blocking<T, F>(f: F) -> anyhow::Result<T>
where
    F: FnOnce() -> anyhow::Result<T> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f).await?
}

impl Cache {
    pub fn open(dir: &Path) -> anyhow::Result<Self> {
        std::fs::create_dir_all(dir)?;
        std::fs::create_dir_all(dir.join("block"))?;
        std::fs::create_dir_all(dir.join("code"))?;
        std::fs::create_dir_all(dir.join("tx"))?;

        let storage = open_or_create_kv(&dir.join("storage.yak"))?;
        let account = open_or_create_kv(&dir.join("account.yak"))?;

        Ok(Self {
            dir: dir.to_path_buf(),
            storage: Arc::new(storage),
            account: Arc::new(account),
        })
    }

    pub async fn get_storage_at(
        &self,
        address: &str,
        slot: &str,
        block: &str,
    ) -> anyhow::Result<Option<String>> {
        let key = storage_key(address, slot, block);
        let found = kv_op(&self.storage, move |kv| Ok(kv.lookup(&key)?)).await?;
        Ok(found.map(|v| encode_data32(&v)))
    }

    pub async fn put_storage_at(
        &self,
        address: &str,
        slot: &str,
        block: &str,
        value: &str,
    ) -> anyhow::Result<()> {
        let key = storage_key(address, slot, block);
        let val = pad32(value);
        kv_op(&self.storage, move |kv| Ok(kv.insert(&key, &val)?)).await
    }

    pub async fn get_balance(&self, address: &str, block: &str) -> anyhow::Result<Option<String>> {
        let key = account_key(address, b'B', block);
        let found = kv_op(&self.account, move |kv| Ok(kv.lookup(&key)?)).await?;
        Ok(found.map(|v| encode_quantity(&v)))
    }

    pub async fn put_balance(&self, address: &str, block: &str, value: &str) -> anyhow::Result<()> {
        let key = account_key(address, b'B', block);
        let val = decode_hex_compact(value);
        kv_op(&self.account, move |kv| Ok(kv.insert(&key, &val)?)).await
    }

    pub async fn get_tx_count(&self, address: &str, block: &str) -> anyhow::Result<Option<String>> {
        let key = account_key(address, b'N', block);
        let found = kv_op(&self.account, move |kv| Ok(kv.lookup(&key)?)).await?;
        Ok(found.map(|v| encode_quantity(&v)))
    }

    pub async fn put_tx_count(&self, address: &str, block: &str, value: &str) -> anyhow::Result<()> {
        let key = account_key(address, b'N', block);
        let val = decode_hex_compact(value);
        kv_op(&self.account, move |kv| Ok(kv.insert(&key, &val)?)).await
    }

    pub async fn get_code(&self, address: &str, block: &str) -> anyhow::Result<Option<String>> {
        let key = account_key(address, b'C', block);
        let found = kv_op(&self.account, move |kv| Ok(kv.lookup(&key)?)).await?;
        let hash = match found {
            None => return Ok(None),
            Some(hash) => encode_data32(&hash),
        };
        if hash == EMPTY {
            return Ok(Some("0x".to_string()));
        }
        let hash = normalize_hex(&hash);
        let path = self.dir.join("code").join(format!("{hash}.hex.tgz"));
        blocking(move || read_gz_string(&path)).await
    }

    pub async fn put_code(&self, address: &str, code: &str, block: &str) -> anyhow::Result<()> {
        let decoded = decode_hex_raw(code);
        let hash = keccak256(&decoded);

        let key = account_key(address, b'C', block);
        kv_op(&self.account, move |kv| Ok(kv.insert(&key, &hash)?)).await?;
        if decoded.is_empty() {
            return Ok(());
        }
        let hash = hex::encode(hash);
        let path = self.dir.join("code").join(format!("{hash}.hex.tgz"));
        let code = code.to_string();
        blocking(move || write_gz_string(&path, &code)).await
    }

    pub async fn get_block_by_hash(&self, hash: &str) -> anyhow::Result<Option<String>> {
        let h = normalize_hex(hash);
        let path = self.dir.join("block").join(format!("{h}.json.tgz"));
        blocking(move || read_gz_string(&path)).await
    }

    pub async fn put_block(&self, hash: &str, number: &str, json: &str) -> anyhow::Result<()> {
        let h = normalize_hex(hash);
        let num = normalize_hex(number);
        let blocks_dir = self.dir.join("block");
        let json = json.to_string();
        blocking(move || {
            let hash_path = blocks_dir.join(format!("{h}.json.tgz"));
            write_gz_string(&hash_path, &json)?;

            let link_path = blocks_dir.join(&num);
            let target = format!("{h}.json.tgz");
            link_block_number(&link_path, &target, &hash_path)?;

            Ok(())
        })
        .await
    }

    pub async fn get_block_by_number(&self, number: &str) -> anyhow::Result<Option<String>> {
        let num = normalize_hex(number);
        let path = self.dir.join("block").join(&num);
        blocking(move || read_gz_string(&path)).await
    }

    pub async fn get_tx(&self, hash: &str) -> anyhow::Result<Option<String>> {
        let h = normalize_hex(hash);
        let path = self.dir.join("tx").join(format!("{h}.json.tgz"));
        blocking(move || read_gz_string(&path)).await
    }

    pub async fn put_tx(&self, hash: &str, json: &str) -> anyhow::Result<()> {
        let h = normalize_hex(hash);
        let path = self.dir.join("tx").join(format!("{h}.json.tgz"));
        let json = json.to_string();
        blocking(move || write_gz_string(&path, &json)).await
    }

    pub async fn get_receipt(&self, hash: &str) -> anyhow::Result<Option<String>> {
        let h = normalize_hex(hash);
        let path = self.dir.join("tx").join(format!("{h}.receipt.json.tgz"));
        blocking(move || read_gz_string(&path)).await
    }

    pub async fn put_receipt(&self, hash: &str, json: &str) -> anyhow::Result<()> {
        let h = normalize_hex(hash);
        let path = self.dir.join("tx").join(format!("{h}.receipt.json.tgz"));
        let json = json.to_string();
        blocking(move || write_gz_string(&path, &json)).await
    }
}

fn storage_key(address: &str, slot: &str, block: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(60);
    key.extend_from_slice(&pad20(address));
    key.extend_from_slice(&pad32(slot));
    key.extend_from_slice(&pad8(block));
    key
}

fn account_key(address: &str, tag: u8, block: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(29);
    key.extend_from_slice(&pad20(address));
    key.push(tag);
    key.extend_from_slice(&pad8(block));
    key
}

fn normalize_hex(s: &str) -> String {
    s.trim_start_matches("0x").to_lowercase()
}

fn decode_hex_padded<const N: usize>(hex_str: &str) -> [u8; N] {
    let clean = hex_str.trim_start_matches("0x");
    let padded = format!("{:0>width$}", clean, width = N * 2);
    let mut out = [0u8; N];
    hex::decode_to_slice(&padded[..N * 2], &mut out).unwrap_or_default();
    out
}

fn pad32(hex_str: &str) -> [u8; 32] {
    decode_hex_padded::<32>(hex_str)
}

fn pad20(hex_str: &str) -> [u8; 20] {
    decode_hex_padded::<20>(hex_str)
}

fn pad8(hex_str: &str) -> [u8; 8] {
    decode_hex_padded::<8>(hex_str)
}

fn read_gz_string(path: &Path) -> anyhow::Result<Option<String>> {
    let data = match std::fs::read(path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let mut decoder = GzDecoder::new(&data[..]);
    let mut out = String::new();
    decoder.read_to_string(&mut out)?;
    Ok(Some(out))
}

/// The scratch path a writer of `path` claims while it works.
fn scratch_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".part");
    path.with_file_name(name)
}

/// After this long, a scratch file is assumed to have been left behind by a
/// process that died mid-write and is taken over. Without it, one crash would
/// lock that entry out of the cache forever.
const SCRATCH_STALE_AFTER: Duration = Duration::from_secs(60);

fn is_stale(path: &Path) -> bool {
    std::fs::symlink_metadata(path)
        .and_then(|meta| meta.modified())
        .map(|at| at.elapsed().map(|age| age > SCRATCH_STALE_AFTER).unwrap_or(false))
        .unwrap_or(false)
}

/// Claim the right to write `path`, or return `None` if another writer holds it.
///
/// `create_new` is atomic, so the scratch file doubles as the lock: of several
/// tasks racing to write one target -- which happens constantly, since these
/// paths are keyed by content hash -- exactly one gets the file handle and the
/// rest back off. They are all writing identical bytes, so there is nothing for
/// the losers to do.
fn claim(tmp: &Path) -> anyhow::Result<Option<std::fs::File>> {
    let open = || {
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(tmp)
    };
    match open() {
        Ok(file) => Ok(Some(file)),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            if !is_stale(tmp) {
                return Ok(None);
            }
            let _ = std::fs::remove_file(tmp);
            match open() {
                Ok(file) => Ok(Some(file)),
                // lost the race to take the stale file over
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(None),
                Err(e) => Err(e.into()),
            }
        }
        Err(e) => Err(e.into()),
    }
}

/// Write `content` to `path` once: skipped entirely if the target is already
/// there, and if several tasks race, only one of them does the work. The winner
/// renames the finished file over the target, so a reader never sees a partial
/// one.
fn write_gz_string(path: &Path, content: &str) -> anyhow::Result<()> {
    if path.exists() {
        return Ok(());
    }

    let tmp = scratch_path(path);
    let Some(file) = claim(&tmp)? else {
        return Ok(());
    };

    let encode = move || -> anyhow::Result<()> {
        let mut encoder = GzEncoder::new(file, Compression::fast());
        encoder.write_all(content.as_bytes())?;
        encoder.finish()?;
        Ok(())
    };
    if let Err(e) = encode() {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Point the `{number}` entry at `{hash}.json.tgz`.
///
/// This is the one thing in the cache that legitimately changes -- a reorg
/// repoints a number at a different block -- so it is replaced rather than
/// skipped, but only when it does not already point at the right place.
#[cfg(unix)]
fn link_block_number(link_path: &Path, target: &str, _hash_path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::symlink;

    if std::fs::read_link(link_path).ok() == Some(PathBuf::from(target)) {
        return Ok(());
    }

    // symlink() is atomic and fails if the scratch name is taken, so a
    // concurrent writer of the same block just backs off.
    let tmp = scratch_path(link_path);
    let claimed = match symlink(target, &tmp) {
        Ok(()) => true,
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            if is_stale(&tmp) {
                let _ = std::fs::remove_file(&tmp);
                symlink(target, &tmp).is_ok()
            } else {
                false
            }
        }
        Err(e) => return Err(e.into()),
    };
    if claimed {
        std::fs::rename(&tmp, link_path)?;
    }
    Ok(())
}

/// Without symlinks the number entry is a copy of the block file.
#[cfg(not(unix))]
fn link_block_number(link_path: &Path, _target: &str, hash_path: &Path) -> anyhow::Result<()> {
    let tmp = scratch_path(link_path);
    if claim(&tmp)?.is_none() {
        return Ok(());
    }
    if let Err(e) = std::fs::copy(hash_path, &tmp) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    std::fs::rename(&tmp, link_path)?;
    Ok(())
}

fn decode_hex_compact(s: &str) -> Vec<u8> {
    let clean = s.trim_start_matches("0x");
    if clean.is_empty() {
        return vec![0];
    }
    let even = if !clean.len().is_multiple_of(2) {
        format!("0{clean}")
    } else {
        clean.to_string()
    };
    hex::decode(&even).unwrap_or_else(|_| vec![0])
}

fn decode_hex_raw(s: &str) -> Vec<u8> {
    let clean = s.trim_start_matches("0x");
    if clean.is_empty() {
        return Vec::new();
    }
    let even = if !clean.len().is_multiple_of(2) {
        format!("0{clean}")
    } else {
        clean.to_string()
    };
    hex::decode(&even).unwrap_or_default()
}

fn keccak256(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

fn encode_quantity(bytes: &[u8]) -> String {
    let trimmed = hex::encode(bytes);
    let trimmed = trimmed.trim_start_matches('0');
    if trimmed.is_empty() {
        "0x0".to_string()
    } else {
        format!("0x{trimmed}")
    }
}

fn encode_data32(bytes: &[u8]) -> String {
    format!("0x{:0>64}", hex::encode(bytes))
}

fn open_or_create_kv(path: &Path) -> anyhow::Result<KV> {
    if path.exists() {
        Ok(KV::open(path)?)
    } else {
        Ok(KV::make(path, 4096)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CASES: &[(&str, &str, &str, &str)] = &[
        (
            "0x1f98431c8ad98523631ae4a59f267346ea31f984",
            "0x3",
            "0x17599f9",
            "0x0000000000000000000000005e74c9f42eed283bff3744fbd1889d398d40867d",
        ),
        (
            "0xf38521f130fccf29db1961597bc5d2b60f995f85",
            "0x1",
            "0x17599f9",
            "0x0000000000000000000000000d5cd355e2abeb8fb1552f56c965b867346d6721",
        ),
        (
            "0x5c69bee701ef814a2b6a3edd4b1652cb9cc5aa6f",
            "0x0",
            "0x17599f9",
            "0x000000000000000000000000f38521f130fccf29db1961597bc5d2b60f995f85",
        ),
    ];

    #[tokio::test]
    async fn test_storage_roundtrip() {
        let dir = std::path::PathBuf::from("target/test-cache-unit");
        let _ = std::fs::remove_dir_all(&dir);
        let cache = Cache::open(&dir).unwrap();

        for (addr, slot, block, val) in CASES {
            cache
                .put_storage_at(addr, slot, block, val)
                .await
                .unwrap_or_else(|e| panic!("put failed for {addr} slot {slot}: {e}"));
            let got = cache
                .get_storage_at(addr, slot, block)
                .await
                .unwrap_or_else(|e| panic!("get failed for {addr} slot {slot}: {e}"));
            assert_eq!(
                got.as_deref(),
                Some(*val),
                "roundtrip failed addr={addr} slot={slot}"
            );
        }
    }

    #[test]
    fn test_keccak256_of_empty() {
        assert_eq!(encode_data32(&keccak256(&[])), EMPTY);
    }

    #[tokio::test]
    async fn test_code_roundtrip() {
        let dir = std::path::PathBuf::from("target/test-cache-code");
        let _ = std::fs::remove_dir_all(&dir);
        let cache = Cache::open(&dir).unwrap();

        let addr = "0x1f98431c8ad98523631ae4a59f267346ea31f984";
        let block = "0x17599f9";
        let code = "0x6080604052348015600f57600080fd5b50";

        assert_eq!(cache.get_code(addr, block).await.unwrap(), None);

        cache.put_code(addr, code, block).await.unwrap();
        assert_eq!(
            cache.get_code(addr, block).await.unwrap().as_deref(),
            Some(code)
        );

        // content-addressed: file is named after keccak256 of the decoded bytes
        let hash = hex::encode(keccak256(&decode_hex_raw(code)));
        assert!(dir.join("code").join(format!("{hash}.hex.tgz")).exists());
    }

    #[tokio::test]
    async fn test_empty_code_roundtrip() {
        let dir = std::path::PathBuf::from("target/test-cache-code-empty");
        let _ = std::fs::remove_dir_all(&dir);
        let cache = Cache::open(&dir).unwrap();

        let addr = "0xf38521f130fccf29db1961597bc5d2b60f995f85";
        let block = "0x17599f9";

        cache.put_code(addr, "0x", block).await.unwrap();
        assert_eq!(
            cache.get_code(addr, block).await.unwrap().as_deref(),
            Some("0x")
        );
    }

    #[tokio::test]
    async fn test_storage_persistence() {
        let dir = std::path::PathBuf::from("target/test-cache-persist");
        let _ = std::fs::remove_dir_all(&dir);

        // write
        {
            let cache = Cache::open(&dir).unwrap();
            for (addr, slot, block, val) in CASES {
                cache
                    .put_storage_at(addr, slot, block, val)
                    .await
                    .unwrap_or_else(|e| panic!("put failed: {e}"));
            }
        } // cache dropped here — simulates proxy restart

        // reopen and read
        {
            let cache = Cache::open(&dir).unwrap();
            for (addr, slot, block, val) in CASES {
                let got = cache
                    .get_storage_at(addr, slot, block)
                    .await
                    .unwrap_or_else(|e| panic!("get failed: {e}"));
                assert_eq!(
                    got.as_deref(),
                    Some(*val),
                    "not persisted: addr={addr} slot={slot}"
                );
            }
        }
    }

    /// Guards the thread-safety `Cache` leans on: one `KV` handle shared across
    /// runtime workers with no lock of our own. Against yakvdb 0.6.3 this lost
    /// ~99% of its keys and panicked inside `File::split`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn test_concurrent_storage_writes() {
        let dir = std::path::PathBuf::from("target/test-cache-concurrent");
        let _ = std::fs::remove_dir_all(&dir);
        let cache = Arc::new(Cache::open(&dir).unwrap());

        let n = 2000usize;
        let mut tasks = Vec::with_capacity(n);
        for i in 0..n {
            let cache = cache.clone();
            tasks.push(tokio::spawn(async move {
                let addr = format!("0x{:040x}", i);
                let val = format!("0x{:064x}", i);
                cache
                    .put_storage_at(&addr, "0x1", "0x17599f9", &val)
                    .await
                    .unwrap_or_else(|e| panic!("put {i} failed: {e}"));
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }

        for i in 0..n {
            let addr = format!("0x{:040x}", i);
            let val = format!("0x{:064x}", i);
            let got = cache.get_storage_at(&addr, "0x1", "0x17599f9").await.unwrap();
            assert_eq!(got.as_deref(), Some(val.as_str()), "lost key {i}");
        }
    }

    /// Content-addressed targets mean concurrent requests write the same file:
    /// the same contract code seen at two blocks, the same block fetched twice.
    /// The bytes are identical every time, so the file must be written once and
    /// then left alone.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn test_same_content_is_written_once() {
        let dir = std::path::PathBuf::from("target/test-cache-same-content");
        let _ = std::fs::remove_dir_all(&dir);
        let cache = Arc::new(Cache::open(&dir).unwrap());

        let code = format!("0x{}", "60806040".repeat(30_000));
        let path = dir
            .join("code")
            .join(format!("{}.hex.tgz", hex::encode(keccak256(&decode_hex_raw(&code)))));

        cache.put_code("0x0", &code, "0x100").await.unwrap();
        let written = std::fs::metadata(&path).unwrap().modified().unwrap();

        // same code, 64 more addresses, all at once
        let mut tasks = Vec::new();
        for i in 1..=64 {
            let (cache, code) = (cache.clone(), code.clone());
            tasks.push(tokio::spawn(async move {
                cache.put_code(&format!("0x{i:040x}"), &code, "0x100").await
            }));
        }
        for t in tasks {
            t.await.unwrap().expect("put_code failed");
        }

        assert_eq!(
            std::fs::metadata(&path).unwrap().modified().unwrap(),
            written,
            "code file was rewritten"
        );
        assert!(
            std::fs::read_dir(dir.join("code"))
                .unwrap()
                .all(|e| !e.unwrap().file_name().to_string_lossy().ends_with(".part")),
            "scratch file left behind"
        );

        // every address still resolves to the code
        for i in 0..=64 {
            let addr = format!("0x{i:040x}");
            assert_eq!(
                cache.get_code(&addr, "0x100").await.unwrap().as_deref(),
                Some(code.as_str()),
                "code unreadable for {addr}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn test_same_block_written_once_and_relinked_on_reorg() {
        let dir = std::path::PathBuf::from("target/test-cache-block-once");
        let _ = std::fs::remove_dir_all(&dir);
        let cache = Arc::new(Cache::open(&dir).unwrap());

        let json = format!(r#"{{"number":"0x100","payload":"{}"}}"#, "ab".repeat(20_000));
        let path = dir.join("block").join("aaa.json.tgz");

        cache.put_block("0xaaa", "0x100", &json).await.unwrap();
        let written = std::fs::metadata(&path).unwrap().modified().unwrap();

        let mut tasks = Vec::new();
        for _ in 0..32 {
            let (cache, json) = (cache.clone(), json.clone());
            tasks.push(tokio::spawn(async move {
                cache.put_block("0xaaa", "0x100", &json).await
            }));
        }
        for t in tasks {
            t.await.unwrap().expect("put_block failed");
        }

        assert_eq!(
            std::fs::metadata(&path).unwrap().modified().unwrap(),
            written,
            "block file was rewritten"
        );
        assert_eq!(
            cache.get_block_by_number("0x100").await.unwrap().as_deref(),
            Some(json.as_str())
        );

        // a reorg repoints the number at a different block: that must still happen
        let reorged = r#"{"number":"0x100","payload":"beef"}"#;
        cache.put_block("0xbbb", "0x100", reorged).await.unwrap();
        assert_eq!(
            cache.get_block_by_number("0x100").await.unwrap().as_deref(),
            Some(reorged)
        );
        assert_eq!(
            cache.get_block_by_hash("0xaaa").await.unwrap().as_deref(),
            Some(json.as_str()),
            "the superseded block is still addressable by its own hash"
        );
    }

}
