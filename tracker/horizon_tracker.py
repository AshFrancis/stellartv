#!/usr/bin/env python3
"""
Stellar RPC Ledger Tracker

Polls the Stellar RPC API every ~5s for new ledger closes and publishes
block-level events (seq, txs, ops) to Redis. No stellar-core node needed.

Requires STELLAR_RPC_URL to be set — public mainnet RPC providers include
Validation Cloud, Blockdaemon, QuickNode, or self-hosted stellar-rpc.
"""

import os
import json
import time
import redis
import requests
from datetime import datetime, timezone

REDIS_HOST    = os.environ.get('REDIS_HOST', 'redis')
REDIS_PORT    = int(os.environ.get('REDIS_PORT', 6379))
POLL_INTERVAL = float(os.environ.get('POLL_INTERVAL', '5'))

CHANNEL_LEDGER = 'stellar:ledger'
CHANNEL_TX     = 'stellar:tx'

# RPC endpoint list — tried in order, sticks to the first one that responds.
# Extra endpoints can be added via STELLAR_RPC_URL / STELLAR_RPC_URL_2 / STELLAR_RPC_URL_3.
_DEFAULT_RPCS = [
    'https://rpc.ankr.com/stellar_soroban',
    'https://soroban-rpc.mainnet.stellar.gateway.fm',
]
RPC_URLS = [url for url in [
    os.environ.get('STELLAR_RPC_URL'),
    os.environ.get('STELLAR_RPC_URL_2'),
    os.environ.get('STELLAR_RPC_URL_3'),
] if url] or _DEFAULT_RPCS

_rpc_idx = 0  # index of the currently preferred endpoint

session = requests.Session()
session.headers['Content-Type'] = 'application/json'

# Optional: stellar-sdk for op type decoding
try:
    from stellar_sdk import TransactionEnvelope as _TE
    from stellar_sdk import FeeBumpTransactionEnvelope as _FBTE

    _CATEGORY_MAP = {
        # Payments
        'Payment': 'payment',
        'PathPaymentStrictReceive': 'payment',
        'PathPaymentStrictSend': 'payment',
        # DEX
        'ManageSellOffer': 'dex',
        'ManageBuyOffer': 'dex',
        'CreatePassiveSellOffer': 'dex',
        'LiquidityPoolDeposit': 'dex',
        'LiquidityPoolWithdraw': 'dex',
        # Smart contracts (non-invoke)
        'UploadContractWasm': 'contract',
        'RestoreFootprint': 'contract',
        'ExtendFootprintTTL': 'contract',
        # Account / balance management
        'CreateAccount': 'account',
        'SetOptions': 'account',
        'ChangeTrust': 'account',
        'AllowTrust': 'account',
        'AccountMerge': 'account',
        'SetTrustLineFlags': 'account',
        'Clawback': 'account',
        'ClawbackClaimableBalance': 'account',
        'CreateClaimableBalance': 'account',
        'ClaimClaimableBalance': 'account',
        'ManageData': 'account',
        'BumpSequence': 'account',
        'RevokeSponsorship': 'account',
        'BeginSponsoringFutureReserves': 'account',
        'EndSponsoringFutureReserves': 'account',
    }

    _NETWORK = 'Public Global Stellar Network ; September 2015'

    # SEP-41 token interface — InvokeHostFunction calls using these function names
    # are SAC (Stellar Asset Contract) token ops, not general smart contract calls.
    _TOKEN_FNS = frozenset({
        'transfer', 'transfer_from', 'approve', 'mint', 'burn',
        'clawback', 'set_admin', 'set_authorized',
    })

    _decode_errors    = 0
    _unknown_op_types = {}
    _fn_counts        = {}   # contract function name → call count (for diagnostics)

    def _invoke_fn_name(op):
        """Extract the called function name from an InvokeHostFunction op, or None."""
        try:
            # Works for invoke_contract type; raises AttributeError for create/upload.
            return op.host_function.invoke_contract.function_name.sc_symbol \
                     .decode('utf-8', errors='replace')
        except Exception:
            return None

    def decode_tx(xdr_str):
        """Returns (category, op_count) for a transaction envelope XDR string."""
        global _decode_errors
        if not xdr_str:
            return 'other', 0
        try:
            # Fee bump transactions (envelope type 5) need a different parser.
            try:
                te = _TE.from_xdr(xdr_str, _NETWORK)
                tx = te.transaction
            except ValueError as e:
                if 'EnvelopeType: 5' not in str(e):
                    raise
                fbe = _FBTE.from_xdr(xdr_str, _NETWORK)
                tx  = fbe.transaction.inner_transaction_envelope.transaction

            ops_list = tx.operations
            n = len(ops_list)
            for op in ops_list:
                name = type(op).__name__

                if name == 'InvokeHostFunction':
                    fn  = _invoke_fn_name(op)
                    key = fn or '(other)'
                    _fn_counts[key] = _fn_counts.get(key, 0) + 1
                    total = sum(_fn_counts.values())
                    if total in (500, 2000) or total % 10000 == 0:
                        top = sorted(_fn_counts.items(), key=lambda x: -x[1])[:10]
                        print('Top contract fn names (%d calls): %s' % (
                            total, ', '.join('%s=%d' % kv for kv in top)), flush=True)
                    return ('payment' if fn in _TOKEN_FNS else 'contract'), n

                cat = _CATEGORY_MAP.get(name)
                if cat:
                    return cat, n
                if name not in _unknown_op_types:
                    _unknown_op_types[name] = 0
                    print(f'decode_tx: unknown op type "{name}"', flush=True)
                _unknown_op_types[name] += 1
            return 'other', n
        except Exception as e:
            _decode_errors += 1
            if _decode_errors <= 5 or _decode_errors % 500 == 0:
                print(f'decode_tx error #{_decode_errors}: {type(e).__name__}: {e}', flush=True)
            return 'other', 0

    print('stellar-sdk found — op categorisation enabled', flush=True)
except ImportError:
    def decode_tx(_):
        return 'other', 0


def rpc(method, params=None):
    """Call method against each endpoint in order, sticking with the first that works."""
    global _rpc_idx
    payload = {'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params or {}}
    # Rotate so the current preferred index is tried first
    order = list(range(len(RPC_URLS)))
    order = order[_rpc_idx:] + order[:_rpc_idx]
    for offset, i in enumerate(order):
        url = RPC_URLS[i]
        try:
            resp = session.post(url, json=payload, timeout=15)
            resp.raise_for_status()
            body = resp.json()
            if 'error' in body:
                raise RuntimeError(body['error'])
            if i != _rpc_idx:
                print(f'RPC switched to {url}', flush=True)
                _rpc_idx = i
            return body['result']
        except Exception as e:
            print(f'RPC {url} failed ({method}): {e}', flush=True)
    raise RuntimeError(f'All {len(RPC_URLS)} RPC endpoints failed for {method}')


def unix_to_iso(ts):
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def connect_redis():
    while True:
        try:
            r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
            r.ping()
            print('Connected to Redis', flush=True)
            return r
        except Exception as e:
            print(f'Waiting for Redis: {e}', flush=True)
            time.sleep(2)


def fetch_ledger_batch(start_seq, count):
    """Returns ({seq: ledger_info}, [tx_events]) for ledgers [start_seq, start_seq+count)."""
    ledgers = {}
    tx_events = []
    end_seq = start_seq + count - 1

    for row in rpc('getLedgers', {
        'startLedger': start_seq,
        'pagination': {'limit': count},
    }).get('ledgers', []):
        ledgers[row['sequence']] = {
            'timestamp': unix_to_iso(row['ledgerCloseTime']),
            'txs': 0, 'failed': 0, 'ops': 0,
        }

    # Paginate getTransactions until we have all txs for every ledger in the batch.
    # A single page of 200 is fine in steady state (1 ledger ~50-150 txs), but
    # during catchup a batch can span many ledgers and exceed 200 total.
    params = {'startLedger': start_seq, 'pagination': {'limit': 200}}
    while True:
        result = rpc('getTransactions', params)
        txs = result.get('transactions', [])
        if not txs:
            break

        past_range = False
        for tx in txs:
            seq = tx.get('ledger', 0)
            if seq > end_seq:
                past_range = True
                break
            if seq not in ledgers:
                continue
            ts = ledgers[seq]['timestamp']
            success = tx.get('status') == 'SUCCESS'
            category, op_count = decode_tx(tx.get('envelopeXdr', ''))

            if success:
                ledgers[seq]['txs'] += 1
                ledgers[seq]['ops'] += op_count
            else:
                ledgers[seq]['failed'] += 1
                category = 'failed'

            tx_events.append({
                'type': 'tx',
                'ledger': seq,
                'hash': tx.get('txHash', ''),
                'status': 'success' if success else 'failed',
                'op_count': op_count,
                'category': category,
                'timestamp': ts,
            })

        # Stop if we went past our range, got a partial page, or have no cursor
        cursor = result.get('cursor')
        if past_range or len(txs) < 200 or not cursor:
            break

        # Next page — cursor replaces startLedger
        params = {'pagination': {'limit': 200, 'cursor': cursor}}

    return ledgers, tx_events


def poll(r, last_seq):
    latest = rpc('getLatestLedger')['sequence']
    if latest <= last_seq:
        return last_seq

    start = last_seq + 1
    # Cap batch to avoid hammering the RPC on initial startup / catchup
    batch = min(latest - last_seq, 20)

    try:
        ledgers, tx_events = fetch_ledger_batch(start, batch)
    except Exception as e:
        print(f'Batch fetch error: {e}', flush=True)
        return last_seq

    for seq in sorted(ledgers):
        d = ledgers[seq]
        r.publish(CHANNEL_LEDGER, json.dumps({
            'type': 'ledger_consensus',
            'timestamp': d['timestamp'],
            'slot': seq,
            'txs': d['txs'],
            'failed': d['failed'],
            'ops': d['ops'],
        }))
        print(f'Ledger {seq}: {d["txs"]} txs (+{d["failed"]} failed), {d["ops"]} ops', flush=True)

    for tx in tx_events:
        r.publish(CHANNEL_TX, json.dumps(tx))

    return latest


def main():
    print(f'Stellar RPC Tracker starting — {len(RPC_URLS)} endpoint(s):', flush=True)
    for i, u in enumerate(RPC_URLS):
        print(f'  [{i}] {u}', flush=True)
    r = connect_redis()

    # Bootstrap: start from current tip
    last_seq = None
    while last_seq is None:
        try:
            last_seq = rpc('getLatestLedger')['sequence']
            print(f'Starting from ledger {last_seq}', flush=True)
        except Exception as e:
            print(f'Error bootstrapping: {e}, retrying...', flush=True)
            time.sleep(5)

    while True:
        time.sleep(POLL_INTERVAL)
        try:
            last_seq = poll(r, last_seq)
        except Exception as e:
            print(f'Poll error: {e}', flush=True)


if __name__ == '__main__':
    main()
