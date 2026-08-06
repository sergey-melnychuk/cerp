CERP
====

CERP = Caching Ethereum RPC Proxy

Queried onchain data is constant, so re-querying it makes no sense - it is cached instead.

### Storage Structure

```
.cerp/
  block/
    {hash}.json.tgz
    ...
  code/
    {hash}.hex.tgz
    ...
  tx/
    {hash}.json.tgz
    {hash}.receipt.json.tgz
    ...
  account.yak
  storage.yak
```

Blocks, code and transactions (with receipts) are stored as gzipped jsons as separate files.

Lean storage of key-value tuples in B-tree is provided by [YAKVDB](https://github.com/sergey-melnychuk/yakvdb).

Account info (balance, nonce and code) is stored in `account.yak`.

Account state (storage slots) are stored in `storage.yak`.

### RPC Methods

- `eth_getStorageAt`
- `eth_getBalance`
- `eth_getTransactionCount`
- `eth_getCode`
- `eth_getBlockByHash`
- `eth_getBlockByNumber`
- `eth_getTransactionByHash`
- `eth_getTransactionReceipt`

Only calls to the methods above and to the explicitly provided blocks (by hash or number) are cached.

All other calls (including calls to the other methods not listed above) are passed through to the upstream URL.

Upstream RPC node is queried using the retry config below (hardcoded, not configurable at this time):

```
retry::RetryConfig {
    max_attempts: 30,
    initial_delay_ms: 1000,
    max_delay_ms: 20_000,
}
```

### Usage

```bash
## required, upstream RPC node URL
echo 'URL=https://example.com' > .env

## optional, shown below is the default
echo 'BIND_ADDR=127.0.0.1:9000' >> .env

## optional, shown below is the default
echo 'CACHE_DIR=./.cerp' >> .env

cargo build --release

## env vars will be picked up from .evn
RUST_LOG=info ./target/release/cerp

## env vars can also be provided directly
RUST_LOG=info \
URL=https://example.com \
BIND_ADDR=127.0.0.1:9000 \
CACHE_DIR=./.cerp \
./target/release/cerp
```

```bash
## call upstrean rpc node
curl -H 'Content-Type: application/json' -d'{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "eth_blockNumber",
    "params": []
}' http://127.0.0.1:9000/rpc
{"id":1,"jsonrpc":"2.0","result":"0x188115a"}

## readiness probe (queries eth_blockNumber)
curl http://127.0.0.1:9000/ready
{"block":"0x188115c"}

## hot swap the upstream URL (no need to restart)
## note: this endpoint has no access restrictions
curl -H 'Content-Type: application/json' -d'{
    "url": "htts://example.com"
}' http://127.0.0.1:9000/url
```
