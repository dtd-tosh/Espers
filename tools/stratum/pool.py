import socket
import threading
import json
import time
import struct
import hashlib
import urllib.request
import base64
import ctypes
import os

RPC_HOST = "127.0.0.1"
RPC_PORT = 22442
RPC_USER = "espersrpc"
RPC_PASS = "EspersVpsAnchorSecurePass2026!"
STRATUM_PORT = 3333

EN1_BYTES = 2
EN2_BYTES = 6
EN_TOTAL_BYTES = EN1_BYTES + EN2_BYTES

LIB_PATH = "/root/libhmq1725.so"
c_lib = ctypes.CDLL(LIB_PATH)
c_lib.hmq1725_hash.argtypes = [
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_int,
    ctypes.POINTER(ctypes.c_uint8)
]

def rpc(method, params=[]):
    url = f"http://{RPC_HOST}:{RPC_PORT}"
    auth = base64.b64encode(f"{RPC_USER}:{RPC_PASS}".encode()).decode("ascii")
    req = urllib.request.Request(
        url,
        data=json.dumps({"jsonrpc": "1.0", "id": "pool", "method": method, "params": params}).encode("utf-8"),
        headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))["result"]

def sha256d(b):
    return hashlib.sha256(hashlib.sha256(b).digest()).digest()

def swab32_u32(val):
    return struct.unpack(">I", struct.pack("<I", val))[0]

def byte_reverse_words(data_bytes):
    words = struct.unpack(f"<{len(data_bytes)//4}I", data_bytes)
    rev_words = [swab32_u32(w) for w in words]
    return struct.pack(f"<{len(data_bytes)//4}I", *rev_words)

def hmq_hash(header80):
    out = (ctypes.c_uint8 * 32)()
    in_buf = (ctypes.c_uint8 * 80).from_buffer_copy(header80)
    c_lib.hmq1725_hash(in_buf, 80, out)
    return bytes(out)

current_job = None
clients = set()
clients_lock = threading.Lock()
job_counter = 1

def encode_bip34_height(height):
    h_bytes = bytearray()
    n = height
    while n > 0:
        h_bytes.append(n & 0xff)
        n >>= 8
    if h_bytes[-1] & 0x80:
        h_bytes.append(0x00)
    return bytes([len(h_bytes)]) + bytes(h_bytes)

def update_job():
    global current_job, job_counter
    try:
        work = rpc("getworkex")
        info = rpc("getinfo")
        data_hex = work["data"]
        target_hex = work["target"]
        coinbase_hex = work["coinbase"]
        merkle_branches = work.get("merkle", [])

        cur_height = int(info.get("blocks", 0))
        next_height = cur_height + 1

        raw128 = bytes.fromhex(data_hex)
        header_le = bytearray(byte_reverse_words(raw128))

        version = f"{struct.unpack('>I', raw128[0:4])[0]:08x}"
        stratum_prev = byte_reverse_words(header_le[4:36]).hex()
        real_prevhash = header_le[4:36].hex()

        ntime = f"{struct.unpack('<I', header_le[68:72])[0]:08x}"
        nbits = f"{struct.unpack('<I', header_le[72:76])[0]:08x}"

        # Ensure template ntime is at least 215s after previous block for Velocity
        prev_block_hash = rpc("getblockhash", [cur_height])
        prev_block = rpc("getblock", [prev_block_hash])
        prev_time = prev_block.get("time", 0)
        min_allowed_time = prev_time + 215
        now_time = int(time.time())
        enforced_time = max(now_time, min_allowed_time)
        ntime = f"{enforced_time:08x}"

        # Write enforced ntime into raw128 header
        struct.pack_into("<I", header_le, 68, enforced_time)

        # BIP34 Compliant Coinbase Slicing for Espers:
        # Byte 0..44: Header up to prevout.n (45 bytes = 90 hex chars)
        # ScriptSig: BIP34 height push + ExtraNonce push (0x02) + 2 bytes ExtraNonce
        # Byte 46 onwards: Sequence, vouts, locktime
        bip34_height = encode_bip34_height(next_height)
        en_push = bytes([EN_TOTAL_BYTES]) # 2 bytes extranonce
        total_script_len = len(bip34_height) + 1 + EN_TOTAL_BYTES
        
        cb_prefix_bytes = bytearray(bytes.fromhex(coinbase_hex[:45 * 2]))
        struct.pack_into("<I", cb_prefix_bytes, 4, enforced_time)
        prefix = cb_prefix_bytes.hex()
        coinb1 = prefix + f"{total_script_len:02x}" + bip34_height.hex() + f"{en_push.hex()}"
        coinb2 = coinbase_hex[46 * 2:]

        target_bytes = bytes.fromhex(target_hex)
        target_int = int.from_bytes(target_bytes, byteorder="little")

        # Standard HMQ1725 stratum share difficulty
        stratum_diff = 256.0

        job_id = f"{job_counter:x}"
        job_counter += 1

        new_job = {
            "job_id": job_id,
            "height": next_height,
            "prevhash": stratum_prev,
            "real_prevhash": real_prevhash,
            "coinb1": coinb1,
            "coinb2": coinb2,
            "merkle_branch": merkle_branches,
            "version": version,
            "nbits": nbits,
            "ntime": ntime,
            "clean_jobs": True,
            "header_le": header_le,
            "target_int": target_int,
            "stratum_diff": stratum_diff
        }

        prev_real = current_job["real_prevhash"] if current_job else None
        current_job = new_job
        if real_prevhash != prev_real:
            print(f"\n[STRATUM] 🚀 New Block Template for #{next_height}! Target: 0x{target_int:064x} (Diff: {stratum_diff:.8f})", flush=True)
        broadcast_job(new_job)
    except Exception as e:
        print(f"[ERROR] update_job: {e}", flush=True)

def broadcast_job(job):
    with clients_lock:
        for client in list(clients):
            try:
                diff_msg = {"id": None, "method": "mining.set_difficulty", "params": [job["stratum_diff"]]}
                client.sendall((json.dumps(diff_msg) + "\n").encode("utf-8"))
                send_notify(client, job)
            except Exception:
                clients.discard(client)

def send_notify(conn, job):
    notify_msg = {
        "id": None,
        "method": "mining.notify",
        "params": [
            job["job_id"],
            job["prevhash"],
            job["coinb1"],
            job["coinb2"],
            job["merkle_branch"],
            job["version"],
            job["nbits"],
            job["ntime"],
            job["clean_jobs"]
        ]
    }
    conn.sendall((json.dumps(notify_msg) + "\n").encode("utf-8"))

def submit_to_node(job, worker_name, req_id, params):
    extra_nonce1 = "0102"
    raw_en2 = params[2] if len(params) > 2 and params[2] else "000000000000"
    extra_nonce2 = raw_en2[:EN2_BYTES * 2].zfill(EN2_BYTES * 2)

    ntime_hex = params[3] if len(params) > 3 else job["ntime"]
    nonce_hex = params[4] if len(params) > 4 else "00000000"

    ntime_val = int(ntime_hex, 16)

    # Build coinbase with matching nTime at bytes 4..8
    raw_cb = bytes.fromhex(job["coinb1"] + extra_nonce1 + extra_nonce2 + job["coinb2"])
    cb_bytes = bytearray(raw_cb)
    struct.pack_into("<I", cb_bytes, 4, ntime_val)
    full_cb = cb_bytes.hex()
    m_raw = sha256d(bytes(cb_bytes))

    merkle_root = m_raw
    for branch_hash_hex in job["merkle_branch"]:
        branch_hash = bytes.fromhex(branch_hash_hex)
        merkle_root = sha256d(merkle_root + branch_hash)

    hdr = bytearray(job["header_le"][:80])
    hdr[36:68] = merkle_root
    struct.pack_into("<I", hdr, 68, ntime_val)

    target_int = job["target_int"]
    nonce_val_raw = int(nonce_hex, 16)
    nonce_val_swab = swab32_u32(nonce_val_raw)

    best_hash_int = None
    best_hdr = None
    is_block = False

    for nonce_val in [nonce_val_raw, nonce_val_swab]:
        struct.pack_into("<I", hdr, 76, nonce_val)
        h = hmq_hash(bytes(hdr))
        hash_int = int.from_bytes(h[::-1], byteorder="big")
        if best_hash_int is None or hash_int < best_hash_int:
            best_hash_int = hash_int
            best_hdr = bytearray(hdr)
        if hash_int <= target_int:
            is_block = True
            best_hdr = bytearray(hdr)
            best_hash_int = hash_int
            break

    hash_int = best_hash_int
    hdr = best_hdr

    full_128 = bytearray(job["header_le"])
    full_128[:80] = hdr
    solved_data = byte_reverse_words(bytes(full_128)).hex()

    if is_block:
        print(f"\n[CANDIDATE] 🌟 Submitting block candidate to daemon! hash=0x{hash_int:064x} <= target=0x{target_int:064x}", flush=True)
        try:
            res = rpc("getworkex", [solved_data, full_cb])
            if res is True:
                info = rpc("getinfo")
                print(f"\n{'='*60}\n  🎉🎉🎉 BLOCK #{info['blocks']} ACCEPTED BY NODE! 🎉🎉🎉\n{'='*60}\n", flush=True)
                update_job()
            else:
                print(f"[REJECT] Block candidate rejected by daemon: {res}", flush=True)
        except Exception as e:
            print(f"[ERROR] Submit to node: {e}", flush=True)
    else:
        print(f"[SHARE] {worker_name} nonce=0x{nonce_val:08x} hash=0x{hash_int:064x} (target=0x{target_int:064x})", flush=True)

def handle_client(conn, addr):
    print(f"[STRATUM] Miner connected from {addr[0]}:{addr[1]}", flush=True)
    with clients_lock:
        clients.add(conn)

    extra_nonce1 = "0102"
    extra_nonce2_size = EN2_BYTES

    buffer = ""
    try:
        while True:
            data = conn.recv(4096)
            if not data:
                break
            buffer += data.decode("utf-8", errors="ignore")
            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                line = line.strip()
                if not line:
                    continue
                try:
                    req = json.loads(line)
                    req_id = req.get("id")
                    method = req.get("method")
                    params = req.get("params", [])

                    if method == "mining.subscribe":
                        resp = {
                            "id": req_id,
                            "result": [
                                [["mining.set_difficulty", "1"], ["mining.notify", "1"]],
                                extra_nonce1,
                                extra_nonce2_size
                            ],
                            "error": None
                        }
                        conn.sendall((json.dumps(resp) + "\n").encode("utf-8"))

                        current_diff = current_job["stratum_diff"] if current_job else 256.0
                        diff_msg = {"id": None, "method": "mining.set_difficulty", "params": [current_diff]}
                        conn.sendall((json.dumps(diff_msg) + "\n").encode("utf-8"))

                        if current_job:
                            send_notify(conn, current_job)

                    elif method == "mining.authorize":
                        resp = {"id": req_id, "result": True, "error": None}
                        conn.sendall((json.dumps(resp) + "\n").encode("utf-8"))
                        print(f"[STRATUM] 🔑 Miner authorized: {params[0]}", flush=True)

                        current_diff = current_job["stratum_diff"] if current_job else 256.0
                        diff_msg = {"id": None, "method": "mining.set_difficulty", "params": [current_diff]}
                        conn.sendall((json.dumps(diff_msg) + "\n").encode("utf-8"))

                        if current_job:
                            send_notify(conn, current_job)

                    elif method == "mining.submit":
                        conn.sendall((json.dumps({"id": req_id, "result": True, "error": None}) + "\n").encode("utf-8"))
                        if current_job:
                            submit_to_node(current_job, params[0], req_id, params)

                except Exception as parse_err:
                    print(f"[STRATUM] Message error: {parse_err}", flush=True)

    except Exception as e:
        print(f"[STRATUM] Client disconnected: {e}", flush=True)
    finally:
        with clients_lock:
            clients.discard(conn)
        conn.close()

def main():
    print("=====================================================", flush=True)
    print("  Espers Production Stratum Pool Server (Audited)    ")
    print(f"  Port: {STRATUM_PORT} | Node: {RPC_HOST}:{RPC_PORT}")
    print("=====================================================")

    update_job()

    def job_updater():
        last_h = None
        last_update = time.time()
        while True:
            try:
                time.sleep(5)
                info = rpc("getinfo")
                cur_h = info.get("blocks")
                now = time.time()
                if cur_h != last_h or (now - last_update) >= 30:
                    last_h = cur_h
                    last_update = now
                    update_job()
            except Exception:
                time.sleep(5)

    threading.Thread(target=job_updater, daemon=True).start()

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", STRATUM_PORT))
    srv.listen(128)
    print(f"[STRATUM] Listening on 0.0.0.0:{STRATUM_PORT}...", flush=True)

    while True:
        conn, addr = srv.accept()
        threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()

if __name__ == "__main__":
    main()
