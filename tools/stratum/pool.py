import socket
import threading
import json
import time
import struct
import hashlib
import urllib.request
import urllib.error
import base64
import ctypes
import os
import sqlite3
from decimal import Decimal, ROUND_CEILING
import uuid

RPC_HOST = os.environ.get("ESPERS_RPC_HOST", "127.0.0.1")
RPC_PORT = int(os.environ.get("ESPERS_RPC_PORT", "22442"))
RPC_USER = os.environ.get("ESPERS_RPC_USER", "")
RPC_PASS = os.environ.get("ESPERS_RPC_PASSWORD", "")
STRATUM_PORT = int(os.environ.get("ESPERS_STRATUM_PORT", "3333"))
STRATUM_HOST = os.environ.get("ESPERS_STRATUM_HOST", "127.0.0.1")

EN1_BYTES = 2
EN2_BYTES = 6
EN_TOTAL_BYTES = EN1_BYTES + EN2_BYTES
DIFF1_TARGET = int("00000000ffff0000000000000000000000000000000000000000000000000000", 16)
HMQ1725_DIFF_FACTOR = 65536
UINT256_MAX = (1 << 256) - 1
COIN = 100000000
PPLNS_WINDOW_MULTIPLIER = 2
POOL_FEE_BPS = 100
MIN_PAYOUT_SATS = 10 * COIN
# Espers wallet marks coinbase outputs spendable at nCoinbaseMaturity + 30 = 90 confirmations
COINBASE_MATURITY = 90
PAYOUT_ENABLED = os.environ.get("ESPERS_POOL_PAYOUT_ENABLED", "0") == "1"
POOL_WALLET_ISOLATED = os.environ.get("ESPERS_POOL_WALLET_ISOLATED", "0") == "1"

LIB_PATH = os.environ.get("ESPERS_HMQ_LIBRARY", "/root/libhmq1725.so")
POOL_DB_PATH = os.environ.get(
    "ESPERS_POOL_DB", os.path.join(os.path.dirname(__file__), "pool_state.sqlite3")
)
if not os.path.isfile(LIB_PATH):
    raise RuntimeError("HMQ1725 library not found; set ESPERS_HMQ_LIBRARY")
c_lib = ctypes.CDLL(LIB_PATH)
c_lib.hmq1725_hash.argtypes = [
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_int,
    ctypes.POINTER(ctypes.c_uint8)
]

def rpc(method, params=[]):
    url = f"http://{RPC_HOST}:{RPC_PORT}"
    auth = base64.b64encode(f"{RPC_USER}:{RPC_PASS}".encode()).decode("ascii")
    decimal_numbers = {}

    def encode_decimal(value):
        marker = f"__RPC_DECIMAL_{len(decimal_numbers)}__"
        decimal_numbers[marker] = format(value, "f")
        return marker

    def json_default(value):
        if isinstance(value, Decimal):
            return encode_decimal(value)
        raise TypeError(f"Unsupported JSON-RPC parameter type: {type(value).__name__}")

    body = json.dumps(
        {"jsonrpc": "1.0", "id": "pool", "method": method, "params": params},
        default=json_default,
    )
    for marker, number in decimal_numbers.items():
        body = body.replace(json.dumps(marker), number)
    req = urllib.request.Request(
        url,
        data=body.encode("utf-8"),
        headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as http_error:
        try:
            payload = json.loads(http_error.read().decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise RuntimeError(
                f"Espers RPC {method} returned HTTP {http_error.code}"
            ) from http_error
        if payload.get("error"):
            error = payload["error"]
            raise EspersRPCError(
                method, error.get("code"), error.get("message"), http_error.code
            ) from http_error
        raise RuntimeError(
            f"Espers RPC {method} returned HTTP {http_error.code}"
        ) from http_error
    if payload.get("error"):
        error = payload["error"]
        raise EspersRPCError(method, error.get("code"), error.get("message"))
    return payload["result"]


class EspersRPCError(RuntimeError):
    def __init__(self, method, code, message, http_status=None):
        self.method = method
        self.code = code
        self.http_status = http_status
        detail = f"Espers RPC {method} failed"
        if code is not None:
            detail += f" (code {code})"
        if message:
            detail += f": {message}"
        super().__init__(detail)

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
authorized_workers = {}
ledger_lock = threading.Lock()
ledger_db = None
job_counter = 1
unindexed_candidates = set()

def init_ledger():
    global ledger_db
    db_dir = os.path.dirname(os.path.abspath(POOL_DB_PATH))
    os.makedirs(db_dir, exist_ok=True)
    ledger_db = sqlite3.connect(POOL_DB_PATH, timeout=10, check_same_thread=False)
    ledger_db.execute("PRAGMA journal_mode=WAL")
    ledger_db.execute("PRAGMA synchronous=FULL")
    ledger_db.execute("PRAGMA foreign_keys=ON")
    schema_version = ledger_db.execute("PRAGMA user_version").fetchone()[0]
    if schema_version > 3:
        raise RuntimeError("Pool ledger schema is newer than this server")
    if schema_version == 1:
        candidate_columns = {
            row[1] for row in ledger_db.execute("PRAGMA table_info(block_candidates)")
        }
        for column_name, column_type in (
            ("block_height", "INTEGER"),
            ("confirmations", "INTEGER"),
            ("reward_sats", "INTEGER"),
        ):
            if column_name not in candidate_columns:
                ledger_db.execute(
                    f"ALTER TABLE block_candidates ADD COLUMN {column_name} {column_type}"
                )
    with ledger_lock:
        ledger_db.executescript("""
            CREATE TABLE IF NOT EXISTS accepted_shares (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                worker_address TEXT NOT NULL,
                worker_name TEXT NOT NULL,
                job_id TEXT NOT NULL,
                extranonce2 TEXT NOT NULL,
                ntime TEXT NOT NULL,
                nonce TEXT NOT NULL,
                difficulty INTEGER NOT NULL,
                share_hash TEXT NOT NULL,
                accepted_at INTEGER NOT NULL,
                UNIQUE(worker_address, job_id, extranonce2, ntime, nonce)
            );
            CREATE INDEX IF NOT EXISTS accepted_shares_worker_time
                ON accepted_shares(worker_address, accepted_at);
            CREATE TABLE IF NOT EXISTS block_candidates (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                share_id INTEGER NOT NULL REFERENCES accepted_shares(id),
                candidate_hash TEXT NOT NULL,
                submission_status TEXT NOT NULL,
                outcome TEXT,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL,
                block_height INTEGER,
                confirmations INTEGER,
                reward_sats INTEGER
            );
            CREATE TABLE IF NOT EXISTS pool_blocks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                candidate_id INTEGER NOT NULL UNIQUE REFERENCES block_candidates(id),
                block_hash TEXT NOT NULL UNIQUE,
                block_height INTEGER NOT NULL,
                reward_sats INTEGER NOT NULL,
                window_work INTEGER NOT NULL,
                pool_fee_sats INTEGER NOT NULL,
                matured_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS worker_credits (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                block_id INTEGER NOT NULL REFERENCES pool_blocks(id),
                worker_address TEXT NOT NULL,
                work_units INTEGER NOT NULL,
                amount_sats INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                UNIQUE(block_id, worker_address)
            );
            CREATE INDEX IF NOT EXISTS worker_credits_status_address
                ON worker_credits(status, worker_address);
            CREATE TABLE IF NOT EXISTS payout_batches (
                id TEXT PRIMARY KEY,
                idempotency_comment TEXT NOT NULL UNIQUE,
                status TEXT NOT NULL,
                amounts_json TEXT NOT NULL,
                txid TEXT,
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
            );
            PRAGMA user_version=3;
        """)
    credit_columns = {
        row[1] for row in ledger_db.execute("PRAGMA table_info(worker_credits)")
    }
    if "payout_batch_id" not in credit_columns:
        ledger_db.execute("ALTER TABLE worker_credits ADD COLUMN payout_batch_id TEXT")
    block_columns = {
        row[1] for row in ledger_db.execute("PRAGMA table_info(pool_blocks)")
    }
    if "status" not in block_columns:
        ledger_db.execute("ALTER TABLE pool_blocks ADD COLUMN status TEXT NOT NULL DEFAULT 'matured'")
    ledger_db.commit()

def record_share(worker_address, worker_name, job, extra_nonce2, ntime_hex, nonce_hex, hash_int, is_block):
    now = int(time.time())
    with ledger_lock:
        try:
            ledger_db.execute("BEGIN IMMEDIATE")
            cursor = ledger_db.execute(
                """INSERT INTO accepted_shares
                   (worker_address, worker_name, job_id, extranonce2, ntime, nonce,
                    difficulty, share_hash, accepted_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (worker_address, worker_name, job["job_id"], extra_nonce2, ntime_hex,
                 nonce_hex, int(job["stratum_diff"]), f"{hash_int:064x}", now),
            )
        except sqlite3.IntegrityError as exc:
            ledger_db.rollback()
            raise ValueError("duplicate share") from exc
        except Exception:
            ledger_db.rollback()
            raise
        try:
            share_id = cursor.lastrowid
            if is_block:
                ledger_db.execute(
                    """INSERT INTO block_candidates
                       (share_id, candidate_hash, submission_status, created_at, updated_at)
                       VALUES (?, ?, 'pending', ?, ?)""",
                    (share_id, f"{hash_int:064x}", now, now),
                )
            ledger_db.commit()
            return share_id
        except Exception:
            ledger_db.rollback()
            raise

def record_candidate_outcome(share_id, status, outcome):
    with ledger_lock:
        ledger_db.execute(
            """UPDATE block_candidates SET submission_status=?, outcome=?, updated_at=?
               WHERE share_id=? AND submission_status IN
               ('pending', 'accepted', 'rpc_error', 'confirming')""",
            (status, str(outcome)[:1000], int(time.time()), share_id),
        )
        ledger_db.commit()

def set_candidate_status(candidate_id, status, outcome):
    with ledger_lock:
        ledger_db.execute(
            """UPDATE block_candidates SET submission_status=?, outcome=?, updated_at=?
               WHERE id=? AND submission_status IN
               ('pending', 'accepted', 'rpc_error', 'confirming')""",
            (status, str(outcome)[:1000], int(time.time()), candidate_id),
        )
        ledger_db.commit()

def try_record_candidate_outcome(share_id, status, outcome):
    try:
        record_candidate_outcome(share_id, status, outcome)
    except Exception as ledger_error:
        print(f"[ERROR] Could not update block-candidate ledger: {ledger_error}", flush=True)

def calculate_pplns_distribution(share_id, network_difficulty, reward_sats):
    # Espers reports block difficulty in the conventional DIFF1 scale.
    # HMQ1725 Stratum share difficulty uses the 65536-scaled target above.
    network_share_work = Decimal(str(network_difficulty)) * HMQ1725_DIFF_FACTOR
    target_work = int(
        (network_share_work * PPLNS_WINDOW_MULTIPLIER)
        .to_integral_value(rounding=ROUND_CEILING)
    )
    if target_work <= 0 or reward_sats <= 0:
        raise ValueError("invalid block work or reward")

    with ledger_lock:
        rows = ledger_db.execute(
            """SELECT worker_address, difficulty FROM accepted_shares
               WHERE id <= ? ORDER BY id DESC""",
            (share_id,),
        ).fetchall()

    work_by_address = {}
    window_work = 0
    for address, difficulty in rows:
        accepted_work = min(int(difficulty), target_work - window_work)
        if accepted_work <= 0:
            break
        work_by_address[address] = work_by_address.get(address, 0) + accepted_work
        window_work += accepted_work
        if window_work >= target_work:
            break

    if window_work <= 0:
        raise ValueError("no accepted shares in PPLNS window")

    pool_fee_sats = reward_sats * POOL_FEE_BPS // 10000
    distributable_sats = reward_sats - pool_fee_sats
    allocations = {
        address: distributable_sats * work // window_work
        for address, work in work_by_address.items()
    }
    return window_work, pool_fee_sats, allocations, work_by_address

def record_matured_block(candidate_id, block_hash, block_height, reward_sats,
                         share_id, network_difficulty):
    window_work, pool_fee_sats, allocations, work_units = calculate_pplns_distribution(
        share_id, network_difficulty, reward_sats
    )
    now = int(time.time())
    with ledger_lock:
        try:
            ledger_db.execute("BEGIN IMMEDIATE")
            cursor = ledger_db.execute(
                """INSERT INTO pool_blocks
                   (candidate_id, block_hash, block_height, reward_sats,
                    window_work, pool_fee_sats, matured_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (candidate_id, block_hash, block_height, reward_sats,
                 window_work, pool_fee_sats, now),
            )
            block_id = cursor.lastrowid
            ledger_db.executemany(
                """INSERT INTO worker_credits
                   (block_id, worker_address, work_units, amount_sats)
                   VALUES (?, ?, ?, ?)""",
                [(block_id, address, work, allocations[address])
                 for address, work in work_units.items() if allocations.get(address, 0) > 0],
            )
            ledger_db.execute(
                """UPDATE block_candidates SET submission_status='matured',
                   block_height=?, confirmations=?, reward_sats=?, updated_at=?
                   WHERE id=?""",
                (block_height, COINBASE_MATURITY, reward_sats, now, candidate_id),
            )
            ledger_db.commit()
        except Exception:
            ledger_db.rollback()
            raise

def reconcile_mature_blocks():
    with ledger_lock:
        candidates = ledger_db.execute(
            """SELECT id, candidate_hash, share_id, submission_status
               FROM block_candidates
               WHERE submission_status IN ('accepted', 'rpc_error', 'pending', 'confirming')
               ORDER BY id"""
        ).fetchall()

    for candidate_id, candidate_hash, share_id, status in candidates:
        try:
            block = rpc("getblock", [candidate_hash, True])
            unindexed_candidates.discard(candidate_id)
            confirmations = int(block.get("confirmations", -1))
            height = int(block["height"])
            if confirmations < 0:
                set_candidate_status(candidate_id, "orphaned", "block is not in the active chain")
                continue
            canonical_hash = rpc("getblockhash", [height])
            if canonical_hash.lower() != candidate_hash.lower():
                set_candidate_status(candidate_id, "orphaned", "canonical block hash mismatch")
                continue

            with ledger_lock:
                ledger_db.execute(
                    """UPDATE block_candidates SET submission_status='confirming',
                       block_height=?, confirmations=?, updated_at=? WHERE id=?""",
                    (height, confirmations, int(time.time()), candidate_id),
                )
                ledger_db.commit()

            if confirmations < COINBASE_MATURITY:
                continue
            transactions = block.get("tx", [])
            if not transactions or not isinstance(transactions[0], dict):
                raise ValueError("verbose block response has no coinbase transaction")
            coinbase_outputs = transactions[0].get("vout", [])
            reward_sats = 0
            for output in coinbase_outputs:
                amount = Decimal(str(output["value"])) * COIN
                reward_sats += int(amount.to_integral_value())
            if reward_sats <= 0:
                raise ValueError("coinbase reward is empty")

            record_matured_block(
                candidate_id, candidate_hash, height, reward_sats,
                share_id, block["difficulty"]
            )
            print(f"[POOL] Mature block #{height} reconciled; reward recorded in satoshis.", flush=True)
        except EspersRPCError as reconcile_error:
            if reconcile_error.method == "getblock" and reconcile_error.code == -5:
                if candidate_id not in unindexed_candidates:
                    print(
                        f"[POOL] Candidate {candidate_hash} is not indexed by the node yet; "
                        "keeping it pending for reconciliation.",
                        flush=True,
                    )
                    unindexed_candidates.add(candidate_id)
                continue
            print(f"[POOL] Block candidate reconciliation deferred: {reconcile_error}", flush=True)
        except Exception as reconcile_error:
            print(f"[POOL] Block candidate reconciliation deferred: {reconcile_error}", flush=True)

def reconcile_credit_blocks():
    with ledger_lock:
        rows = ledger_db.execute(
            """SELECT DISTINCT pb.id, pb.block_hash, pb.block_height
               FROM pool_blocks pb JOIN worker_credits wc ON wc.block_id=pb.id
               WHERE wc.status='pending' AND pb.status='matured'"""
        ).fetchall()
    eligible = set()
    for block_id, block_hash, block_height in rows:
        try:
            canonical_hash = rpc("getblockhash", [block_height])
            block = rpc("getblock", [block_hash, True])
            confirmations = int(block.get("confirmations", -1))
            if canonical_hash.lower() != block_hash.lower() or confirmations < COINBASE_MATURITY:
                if canonical_hash.lower() != block_hash.lower() or confirmations < 0:
                    with ledger_lock:
                        ledger_db.execute(
                            "UPDATE pool_blocks SET status='reorged' WHERE id=?",
                            (block_id,),
                        )
                        ledger_db.execute(
                            "UPDATE worker_credits SET status='void' WHERE block_id=? AND status='pending'",
                            (block_id,),
                        )
                        ledger_db.commit()
                continue
            eligible.add(block_id)
        except Exception as recheck_error:
            print(f"[POOL] Credit block recheck deferred: {recheck_error}", flush=True)

    return eligible

def prepare_payout_batch(eligible_block_ids):
    if not eligible_block_ids:
        return None
    block_ids = sorted(eligible_block_ids)
    placeholders = ",".join("?" for _ in block_ids)
    with ledger_lock:
        rows = ledger_db.execute(
            f"""SELECT id, worker_address, amount_sats FROM worker_credits
                WHERE status='pending' AND block_id IN ({placeholders})
                ORDER BY worker_address, id""",
            block_ids,
        ).fetchall()
    totals = {}
    items_by_address = {}
    for credit_id, address, amount_sats in rows:
        totals[address] = totals.get(address, 0) + int(amount_sats)
        items_by_address.setdefault(address, []).append(credit_id)
    amounts_sats = {
        address: amount for address, amount in totals.items()
        if amount >= MIN_PAYOUT_SATS
    }
    if not amounts_sats:
        return None

    batch_id = uuid.uuid4().hex
    marker = f"espers-pool-payout:{batch_id}"
    serialized_amounts = json.dumps(amounts_sats, sort_keys=True)
    credit_ids = [
        credit_id for address in amounts_sats for credit_id in items_by_address[address]
    ]
    credit_placeholders = ",".join("?" for _ in credit_ids)
    now = int(time.time())
    with ledger_lock:
        try:
            ledger_db.execute("BEGIN IMMEDIATE")
            ledger_db.execute(
                """INSERT INTO payout_batches
                   (id, idempotency_comment, status, amounts_json, created_at, updated_at)
                   VALUES (?, ?, 'prepared', ?, ?, ?)""",
                (batch_id, marker, serialized_amounts, now, now),
            )
            ledger_db.execute(
                f"""UPDATE worker_credits SET status='batched', payout_batch_id=?
                    WHERE id IN ({credit_placeholders}) AND status='pending'""",
                [batch_id, *credit_ids],
            )
            ledger_db.commit()
        except Exception:
            ledger_db.rollback()
            raise
    return batch_id

def mark_payout_batch(batch_id, status, txid=None):
    with ledger_lock:
        try:
            ledger_db.execute("BEGIN IMMEDIATE")
            ledger_db.execute(
                """UPDATE payout_batches SET status=?, txid=COALESCE(?, txid), updated_at=?
                   WHERE id=?""",
                (status, txid, int(time.time()), batch_id),
            )
            if status == "sent":
                ledger_db.execute(
                    "UPDATE worker_credits SET status='paid' WHERE payout_batch_id=? AND status='batched'",
                    (batch_id,),
                )
            ledger_db.commit()
        except Exception:
            ledger_db.rollback()
            raise

def payout_batch_blocks_are_canonical(batch_id):
    with ledger_lock:
        blocks = ledger_db.execute(
            """SELECT DISTINCT pb.id, pb.block_hash, pb.block_height
               FROM pool_blocks pb JOIN worker_credits wc ON wc.block_id=pb.id
               WHERE wc.payout_batch_id=?""",
            (batch_id,),
        ).fetchall()
    if not blocks:
        return False
    for block_id, block_hash, block_height in blocks:
        try:
            canonical_hash = rpc("getblockhash", [block_height])
            block = rpc("getblock", [block_hash, True])
            if (canonical_hash.lower() != block_hash.lower()
                    or int(block.get("confirmations", -1)) < COINBASE_MATURITY):
                with ledger_lock:
                    ledger_db.execute(
                        "UPDATE pool_blocks SET status='reorged' WHERE id=?",
                        (block_id,),
                    )
                    ledger_db.execute(
                        "UPDATE worker_credits SET status='void' WHERE payout_batch_id=? AND status='batched'",
                        (batch_id,),
                    )
                    ledger_db.execute(
                        "UPDATE payout_batches SET status='void', updated_at=? WHERE id=? AND status='prepared'",
                        (int(time.time()), batch_id),
                    )
                    ledger_db.commit()
                return False
        except Exception as recheck_error:
            print(f"[POOL] Payout batch chain check deferred: {recheck_error}", flush=True)
            return False
    return True

def reconcile_payout_batch(batch_id, marker, status, amounts_json):
    transactions = rpc("listtransactions", ["*", 1000, 0])
    for transaction in transactions:
        if transaction.get("comment") == marker and transaction.get("txid"):
            mark_payout_batch(batch_id, "sent", transaction["txid"])
            return
    if status != "prepared":
        return
    if not payout_batch_blocks_are_canonical(batch_id):
        print(f"[POOL] Payout batch {batch_id} held: block maturity/canonical check failed.", flush=True)
        return

    amounts_sats = json.loads(amounts_json)
    amounts = {
        address: Decimal(amount_sats) / COIN
        for address, amount_sats in amounts_sats.items()
    }
    try:
        txid = rpc("sendmany", ["", amounts, 1, marker])
        if not isinstance(txid, str) or not txid:
            raise RuntimeError("sendmany returned no transaction id")
        mark_payout_batch(batch_id, "sent", txid)
        print(f"[POOL] Payout batch submitted: {txid}", flush=True)
    except Exception as payout_error:
        mark_payout_batch(batch_id, "uncertain")
        print(
            f"[POOL] Payout batch {batch_id} needs reconciliation; automatic retry disabled: {payout_error}",
            flush=True,
        )

def process_payouts():
    reconcile_mature_blocks()
    if not PAYOUT_ENABLED:
        return

    eligible_ids = reconcile_credit_blocks()
    prepare_payout_batch(eligible_ids)

    with ledger_lock:
        batches = ledger_db.execute(
            """SELECT id, idempotency_comment, status, amounts_json
               FROM payout_batches WHERE status IN ('prepared', 'uncertain')
               ORDER BY created_at"""
        ).fetchall()
    for batch_id, marker, status, amounts_json in batches:
        reconcile_payout_batch(batch_id, marker, status, amounts_json)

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

        # HMQ1725 miners scale Stratum difficulty by 65536 when mapping it
        # to the 256-bit target.
        stratum_diff = 256.0
        share_target_int = min(
            DIFF1_TARGET * HMQ1725_DIFF_FACTOR // int(stratum_diff),
            UINT256_MAX,
        )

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
            "stratum_diff": stratum_diff,
            "share_target_int": share_target_int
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

def submit_to_node(job, params, authorized_worker):
    if not isinstance(params, list) or len(params) != 5:
        raise ValueError("invalid submit parameters")
    if not all(isinstance(value, str) for value in params):
        raise ValueError("submit fields must be strings")

    worker_name, submitted_job_id, extra_nonce2, ntime_hex, nonce_hex = params
    if not worker_name:
        raise ValueError("worker name is required")
    if worker_name != authorized_worker["worker_name"]:
        raise ValueError("submit worker does not match authorization")
    if submitted_job_id != job["job_id"]:
        raise ValueError("stale or unknown job")
    if len(extra_nonce2) != EN2_BYTES * 2 or len(ntime_hex) != 8 or len(nonce_hex) != 8:
        raise ValueError("invalid submit field length")
    if any(char not in "0123456789abcdefABCDEF" for char in extra_nonce2 + ntime_hex + nonce_hex):
        raise ValueError("submit contains invalid hex")
    try:
        bytes.fromhex(extra_nonce2)
        ntime_val = int(ntime_hex, 16)
        nonce_val_raw = int(nonce_hex, 16)
    except ValueError as exc:
        raise ValueError("submit contains invalid hex") from exc

    job_time = int(job["ntime"], 16)
    if ntime_val < job_time or ntime_val > int(time.time()) + 7200:
        raise ValueError("ntime outside allowed range")

    extra_nonce1 = "0102"

    # Rebuild the exact coinbase sent in mining.notify. A submitted ntime
    # updates the block header only; changing coinbase time would change its
    # merkle root and make the pool hash a different job than the miner did.
    raw_cb = bytes.fromhex(job["coinb1"] + extra_nonce1 + extra_nonce2 + job["coinb2"])
    full_cb = raw_cb.hex()
    m_raw = sha256d(raw_cb)

    merkle_root = m_raw
    for branch_hash_hex in job["merkle_branch"]:
        branch_hash = bytes.fromhex(branch_hash_hex)
        merkle_root = sha256d(merkle_root + branch_hash)

    hdr = bytearray(job["header_le"][:80])
    hdr[36:68] = merkle_root
    struct.pack_into("<I", hdr, 68, ntime_val)

    target_int = job["target_int"]
    nonce_val_swab = swab32_u32(nonce_val_raw)

    best_hash_int = None
    best_hdr = None
    is_block = False

    for nonce_val in [nonce_val_raw, nonce_val_swab]:
        struct.pack_into("<I", hdr, 76, nonce_val)
        h = hmq_hash(bytes(hdr))
        # HMQ returns uint256 storage bytes; compare as the displayed hash value.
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

    if hash_int > job["share_target_int"]:
        measured_diff = (
            DIFF1_TARGET * HMQ1725_DIFF_FACTOR // hash_int if hash_int else "infinite"
        )
        print(
            f"[REJECT] low difficulty: measured={measured_diff} required={job['stratum_diff']}",
            flush=True,
        )
        raise ValueError("low difficulty share")

    share_id = record_share(
        authorized_worker["address"], worker_name, job, extra_nonce2,
        ntime_hex, nonce_hex, hash_int, is_block
    )

    full_128 = bytearray(job["header_le"])
    full_128[:80] = hdr
    solved_data = byte_reverse_words(bytes(full_128)).hex()

    if is_block:
        print(f"\n[CANDIDATE] 🌟 Submitting block candidate to daemon! hash=0x{hash_int:064x} <= target=0x{target_int:064x}", flush=True)
        try:
            res = rpc("getworkex", [solved_data, full_cb])
            if res is True:
                try_record_candidate_outcome(share_id, "accepted", "daemon returned true")
                try:
                    info = rpc("getinfo")
                except Exception:
                    info = {"blocks": "unknown"}
                print(f"\n{'='*60}\n  🎉🎉🎉 BLOCK #{info['blocks']} ACCEPTED BY NODE! 🎉🎉🎉\n{'='*60}\n", flush=True)
                update_job()
            else:
                try_record_candidate_outcome(share_id, "rejected", res)
                print(f"[REJECT] Block candidate rejected by daemon: {res}", flush=True)
        except Exception as e:
            try_record_candidate_outcome(share_id, "rpc_error", e)
            print(f"[ERROR] Submit to node: {e}", flush=True)
    else:
        print(f"[SHARE] {worker_name} nonce=0x{nonce_val:08x} hash=0x{hash_int:064x} (target=0x{target_int:064x})", flush=True)
    return True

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
                        username = params[0] if params and isinstance(params[0], str) else ""
                        address = username.split(".", 1)[0]
                        try:
                            address_info = rpc("validateaddress", [address])
                            if not address_info.get("isvalid"):
                                raise ValueError("invalid Espers payout address")
                            worker = {"worker_name": username, "address": address_info["address"]}
                            with clients_lock:
                                authorized_workers[conn] = worker
                            resp = {"id": req_id, "result": True, "error": None}
                        except Exception as auth_error:
                            print(f"[STRATUM] Authorization rejected: {auth_error}", flush=True)
                            resp = {"id": req_id, "result": False, "error": [24, "invalid worker or payout address", None]}
                        conn.sendall((json.dumps(resp) + "\n").encode("utf-8"))
                        if not resp["result"]:
                            continue
                        print(f"[STRATUM] 🔑 Miner authorized: {params[0]}", flush=True)

                        current_diff = current_job["stratum_diff"] if current_job else 256.0
                        diff_msg = {"id": None, "method": "mining.set_difficulty", "params": [current_diff]}
                        conn.sendall((json.dumps(diff_msg) + "\n").encode("utf-8"))

                        if current_job:
                            send_notify(conn, current_job)

                    elif method == "mining.submit":
                        try:
                            job = current_job
                            if job is None:
                                raise ValueError("no active job")
                            with clients_lock:
                                worker = authorized_workers.get(conn)
                            if worker is None:
                                raise ValueError("miner is not authorized")
                            response = {"id": req_id, "result": submit_to_node(job, params, worker), "error": None}
                        except ValueError as submit_error:
                            response = {"id": req_id, "result": False, "error": [20, str(submit_error), None]}
                        except Exception as submit_error:
                            print(f"[ERROR] Share validation failed: {submit_error}", flush=True)
                            response = {"id": req_id, "result": False, "error": [20, "share validation failed", None]}
                        conn.sendall((json.dumps(response) + "\n").encode("utf-8"))

                except Exception as parse_err:
                    print(f"[STRATUM] Message error: {parse_err}", flush=True)

    except Exception as e:
        print(f"[STRATUM] Client disconnected: {e}", flush=True)
    finally:
        with clients_lock:
            clients.discard(conn)
            authorized_workers.pop(conn, None)
        conn.close()

def main():
    if not RPC_USER or not RPC_PASS:
        raise RuntimeError("Set ESPERS_RPC_USER and ESPERS_RPC_PASSWORD before starting the pool")
    if PAYOUT_ENABLED and not POOL_WALLET_ISOLATED:
        raise RuntimeError(
            "Set ESPERS_POOL_WALLET_ISOLATED=1 only after isolating the daemon wallet for pool funds"
        )

    print("=====================================================", flush=True)
    print(f"[POOL] Automatic payouts: {'enabled' if PAYOUT_ENABLED else 'disabled'}", flush=True)
    print("  Espers Production Stratum Pool Server (Audited)    ")
    print(f"  Port: {STRATUM_PORT} | Node: {RPC_HOST}:{RPC_PORT}")
    print("=====================================================")

    init_ledger()
    print(f"[STRATUM] Durable share ledger: {POOL_DB_PATH}", flush=True)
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
                    process_payouts()
            except Exception:
                time.sleep(5)

    threading.Thread(target=job_updater, daemon=True).start()

    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((STRATUM_HOST, STRATUM_PORT))
    srv.listen(128)
    print(f"[STRATUM] Listening on {STRATUM_HOST}:{STRATUM_PORT}...", flush=True)

    while True:
        conn, addr = srv.accept()
        threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()

if __name__ == "__main__":
    main()
