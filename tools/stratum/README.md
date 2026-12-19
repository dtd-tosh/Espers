# Espers Standalone Stratum Pool Server

Experimental Python Stratum server for Espers (ESP) PoW mining (HMQ1725 algorithm).

## Features
- **BIP34 Height Encoding:** Automatically encodes block height in coinbase `scriptSig` as required by Espers consensus.
- **Velocity Consensus Synchronization:** Respects `BLOCK_SPACING_MIN` (210s) and synchronizes block and coinbase timestamps.
- **Stratum v1 Protocol:** Full compatibility with GPU miners (e.g. WildRig Multi) with Big-Endian headers and vardiff support.
- **Local share validation:** Submitted shares are checked locally; RPC is used only for locally detected block candidates.

## Requirements
- Python 3.8+
- The Espers HMQ1725 shared library, configured with `ESPERS_HMQ_LIBRARY` or installed at the default path.
- Active `espersd` daemon with RPC enabled

## Configuration
Set RPC credentials in the process environment; do not put them in source files:

- `ESPERS_RPC_USER` and `ESPERS_RPC_PASSWORD` are required.
- `ESPERS_RPC_HOST` defaults to `127.0.0.1`.
- `ESPERS_RPC_PORT` defaults to `22442`.
- `ESPERS_STRATUM_HOST` defaults to `127.0.0.1` so a local pool is not exposed on other interfaces.
- `ESPERS_STRATUM_PORT` defaults to `3333`.
- `ESPERS_HMQ_LIBRARY` defaults to `/root/libhmq1725.so`.
- `ESPERS_POOL_DB` sets the durable SQLite share-ledger path; by default it is `pool_state.sqlite3` beside `pool.py`.
- Automatic payouts are disabled by default. To enable them, set `ESPERS_POOL_PAYOUT_ENABLED=1` and confirm the daemon wallet is dedicated to pool funds with `ESPERS_POOL_WALLET_ISOLATED=1`.

The pool hashes submitted work locally with HMQ1725. It sends a submission to
`espersd` only when the local hash meets the network block target.

## Limitations

This pool is not ready for production payouts. It validates accepted shares and
stores them by validated miner payout address in a durable SQLite ledger. Block
candidates are checked against the active chain; canonical coinbase rewards are
recorded after 90 confirmations and allocated with the approved PPLNS policy
(2? expected block work, 1% pool fee, 10 ESP minimum payout). Automatic wallet
payments remain off unless explicitly enabled for a dedicated pool wallet.
PPLNS normalizes Espers block difficulty into the HMQ1725-scaled work units used
by accepted Stratum shares before calculating the window.
Ambiguous RPC outcomes are held for reconciliation and are never retried
automatically. `payout_engine.js` remains disabled; settlement is handled by
`pool.py` so it uses the same durable ledger.

## Running
```bash
python3 pool.py
```

`node stratum_node.js` is a compatibility launcher for the same Python pool.

## Connecting WildRig GPU Miner
```bash
wildrig.exe --algo hmq1725 --url stratum+tcp://<your-node-ip>:3333 --user <your-espers-address> --pass c=ESP
```
