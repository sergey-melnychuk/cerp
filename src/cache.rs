use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
};

use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use sha3::{Digest, Keccak256};
use yakvdb::api::tree::Tree;
use yakvdb::api::{KV, Store};

const EMPTY: &str = "0xc5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470";

pub struct Cache {
    dir: PathBuf,
    storage: KV,
    account: KV,
}

impl Drop for Cache {
    fn drop(&mut self) {
        let _ = self.storage.flush();
        let _ = self.account.flush();        
    }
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
            storage,
            account,
        })
    }

    pub fn get_storage_at(
        &self,
        address: &str,
        slot: &str,
        block: &str,
    ) -> anyhow::Result<Option<String>> {
        let key = storage_key(address, slot, block);
        Ok(self.storage.lookup(&key)?.map(|v| encode_data32(&v)))
    }

    pub fn put_storage_at(
        &self,
        address: &str,
        slot: &str,
        block: &str,
        value: &str,
    ) -> anyhow::Result<()> {
        let key = storage_key(address, slot, block);
        self.storage.insert(&key, &pad32(value))?;
        Ok(())
    }

    pub fn get_balance(&self, address: &str, block: &str) -> anyhow::Result<Option<String>> {
        let key = account_key(address, b'B', block);
        Ok(self.account.lookup(&key)?.map(|v| encode_quantity(&v)))
    }

    pub fn put_balance(&self, address: &str, block: &str, value: &str) -> anyhow::Result<()> {
        let key = account_key(address, b'B', block);
        self.account.insert(&key, &decode_hex_compact(value))?;
        Ok(())
    }

    pub fn get_tx_count(&self, address: &str, block: &str) -> anyhow::Result<Option<String>> {
        let key = account_key(address, b'N', block);
        Ok(self.account.lookup(&key)?.map(|v| encode_quantity(&v)))
    }

    pub fn put_tx_count(&self, address: &str, block: &str, value: &str) -> anyhow::Result<()> {
        let key = account_key(address, b'N', block);
        self.account.insert(&key, &decode_hex_compact(value))?;
        Ok(())
    }

    pub fn get_code(&self, address: &str, block: &str) -> anyhow::Result<Option<String>> {
        let key = account_key(address, b'C', block);
        let hash = match self.account.lookup(&key)? {
            None => return Ok(None),
            Some(hash) => encode_data32(&hash),
        };
        if hash == EMPTY {
            return Ok(Some("0x".to_string()));
        }
        let hash = normalize_hex(&hash);
        let path = self.dir.join("code").join(format!("{hash}.hex.tgz"));
        read_gz_string(&path)
    }

    pub fn put_code(&self, address: &str, code: &str, block: &str) -> anyhow::Result<()> {
        let decoded = decode_hex_raw(code);
        let hash = keccak256(&decoded);

        let key = account_key(address, b'C', block);
        self.account.insert(&key, &hash)?;
        if decoded.is_empty() {
            return Ok(());
        }
        let hash = hex::encode(hash);
        let path = self.dir.join("code").join(format!("{hash}.hex.tgz"));
        write_gz_string(&path, code)
    }

    pub fn get_block_by_hash(&self, hash: &str) -> anyhow::Result<Option<String>> {
        let h = normalize_hex(hash);
        let path = self.dir.join("block").join(format!("{h}.json.tgz"));
        read_gz_string(&path)
    }

    pub fn put_block(&self, hash: &str, number: &str, json: &str) -> anyhow::Result<()> {
        let h = normalize_hex(hash);
        let blocks_dir = self.dir.join("block");
        let hash_path = blocks_dir.join(format!("{h}.json.tgz"));
        write_gz_string(&hash_path, json)?;

        let num = normalize_hex(number);
        let link_path = blocks_dir.join(&num);
        let _ = std::fs::remove_file(&link_path);
        #[cfg(unix)]
        std::os::unix::fs::symlink(format!("{h}.json.tgz"), &link_path)?;
        #[cfg(not(unix))]
        std::fs::copy(&hash_path, &link_path)?;

        Ok(())
    }

    pub fn get_block_by_number(&self, number: &str) -> anyhow::Result<Option<String>> {
        let num = normalize_hex(number);
        let path = self.dir.join("block").join(&num);
        read_gz_string(&path)
    }

    pub fn get_tx(&self, hash: &str) -> anyhow::Result<Option<String>> {
        let h = normalize_hex(hash);
        let path = self.dir.join("tx").join(format!("{h}.json.tgz"));
        read_gz_string(&path)
    }

    pub fn put_tx(&self, hash: &str, json: &str) -> anyhow::Result<()> {
        let h = normalize_hex(hash);
        let path = self.dir.join("tx").join(format!("{h}.json.tgz"));
        write_gz_string(&path, json)
    }

    pub fn get_receipt(&self, hash: &str) -> anyhow::Result<Option<String>> {
        let h = normalize_hex(hash);
        let path = self.dir.join("tx").join(format!("{h}.receipt.json.tgz"));
        read_gz_string(&path)
    }

    pub fn put_receipt(&self, hash: &str, json: &str) -> anyhow::Result<()> {
        let h = normalize_hex(hash);
        let path = self.dir.join("tx").join(format!("{h}.receipt.json.tgz"));
        write_gz_string(&path, json)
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

fn write_gz_string(path: &Path, content: &str) -> anyhow::Result<()> {
    let tmp = path.with_extension("tmp");
    let file = std::fs::File::create(&tmp)?;
    let mut encoder = GzEncoder::new(file, Compression::fast());
    encoder.write_all(content.as_bytes())?;
    encoder.finish()?;
    std::fs::rename(&tmp, path)?;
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

    #[test]
    fn test_storage_roundtrip() {
        let dir = std::path::PathBuf::from("target/test-cache-unit");
        let _ = std::fs::remove_dir_all(&dir);
        let cache = Cache::open(&dir).unwrap();

        for (addr, slot, block, val) in CASES {
            cache
                .put_storage_at(addr, slot, block, val)
                .unwrap_or_else(|e| panic!("put failed for {addr} slot {slot}: {e}"));
            let got = cache
                .get_storage_at(addr, slot, block)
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

    #[test]
    fn test_code_roundtrip() {
        let dir = std::path::PathBuf::from("target/test-cache-code");
        let _ = std::fs::remove_dir_all(&dir);
        let cache = Cache::open(&dir).unwrap();

        let addr = "0x1f98431c8ad98523631ae4a59f267346ea31f984";
        let block = "0x17599f9";
        let code = "0x6080604052348015600f57600080fd5b50";

        assert_eq!(cache.get_code(addr, block).unwrap(), None);

        cache.put_code(addr, code, block).unwrap();
        assert_eq!(cache.get_code(addr, block).unwrap().as_deref(), Some(code));

        // content-addressed: file is named after keccak256 of the decoded bytes
        let hash = hex::encode(keccak256(&decode_hex_raw(code)));
        assert!(dir.join("code").join(format!("{hash}.hex.tgz")).exists());
    }

    #[test]
    fn test_empty_code_roundtrip() {
        let dir = std::path::PathBuf::from("target/test-cache-code-empty");
        let _ = std::fs::remove_dir_all(&dir);
        let cache = Cache::open(&dir).unwrap();

        let addr = "0xf38521f130fccf29db1961597bc5d2b60f995f85";
        let block = "0x17599f9";

        cache.put_code(addr, "0x", block).unwrap();
        assert_eq!(cache.get_code(addr, block).unwrap().as_deref(), Some("0x"));
    }

    #[test]
    fn test_storage_persistence() {
        let dir = std::path::PathBuf::from("target/test-cache-persist");
        let _ = std::fs::remove_dir_all(&dir);

        // write
        {
            let cache = Cache::open(&dir).unwrap();
            for (addr, slot, block, val) in CASES {
                cache
                    .put_storage_at(addr, slot, block, val)
                    .unwrap_or_else(|e| panic!("put failed: {e}"));
            }
        } // cache dropped here — simulates proxy restart

        // reopen and read
        {
            let cache = Cache::open(&dir).unwrap();
            for (addr, slot, block, val) in CASES {
                let got = cache
                    .get_storage_at(addr, slot, block)
                    .unwrap_or_else(|e| panic!("get failed: {e}"));
                assert_eq!(
                    got.as_deref(),
                    Some(*val),
                    "not persisted: addr={addr} slot={slot}"
                );
            }
        }
    }
}
