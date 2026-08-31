# Espers Standalone Stratum Pool Server

Lightweight, production-ready Python Stratum server for Espers (ESP) PoW mining (HMQ1725 algorithm).

## Features
- **BIP34 Height Encoding:** Automatically encodes block height in coinbase `scriptSig` as required by Espers consensus.
- **Velocity Consensus Synchronization:** Respects `BLOCK_SPACING_MIN` (210s) and synchronizes block and coinbase timestamps.
- **Stratum v1 Protocol:** Full compatibility with GPU miners (e.g. WildRig Multi) with Big-Endian headers and vardiff support.
- **High Performance:** Multi-threaded client handling and direct RPC communication with `espersd`.

## Requirements
- Python 3.8+
- Active `espersd` daemon with RPC enabled

## Configuration
Edit `pool.py` to configure:
- `RPC_USER` / `RPC_PASS`
- `RPC_PORT` (default: 22442)
- `STRATUM_PORT` (default: 3333)

## Running
```bash
python3 pool.py
```

## Connecting WildRig GPU Miner
```bash
wildrig.exe --algo hmq1725 --url stratum+tcp://<your-node-ip>:3333 --user <your-espers-address> --pass c=ESP
```
