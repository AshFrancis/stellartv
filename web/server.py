#!/usr/bin/env python3
"""
StellarTV Web Server

Subscribes to Redis for ledger and transaction events from the tracker.
Maintains rolling history and streams to WebSocket clients.
"""

import asyncio
import json
import os
from collections import deque
from datetime import datetime
from aiohttp import web
import redis.asyncio as aioredis

REDIS_URL = os.environ.get('REDIS_URL', 'redis://localhost:6379')
HOST = os.environ.get('HOST', '0.0.0.0')
PORT = int(os.environ.get('PORT', 8080))

LEDGER_HISTORY = 100
TX_HISTORY = 300


class State:
    def __init__(self):
        self.ledgers = deque(maxlen=LEDGER_HISTORY)
        self.transactions = deque(maxlen=TX_HISTORY)
        self.current_ledger = None
        self.tx_timestamps = deque()
        self.op_timestamps = deque()
        self.tps_history = deque(maxlen=60)
        self.stats = {
            'ledgers_closed': 0,
            'txs_total': 0,
            'ops_total': 0,
        }

    def add_ledger(self, seq, txs, failed, ops, timestamp):
        self.current_ledger = seq
        self.ledgers.append({
            'seq': seq, 'txs': txs, 'failed': failed,
            'ops': ops, 'timestamp': timestamp,
        })
        self.stats['ledgers_closed'] += 1
        self.stats['txs_total'] += txs
        self.stats['ops_total'] += ops

        now = datetime.utcnow().timestamp()
        for _ in range(txs):
            self.tx_timestamps.append(now)
        for _ in range(ops):
            self.op_timestamps.append(now)
        self._trim(now)

    def add_tx(self, tx):
        self.transactions.append(tx)

    def _trim(self, now=None):
        if now is None:
            now = datetime.utcnow().timestamp()
        cutoff = now - 30
        while self.tx_timestamps and self.tx_timestamps[0] < cutoff:
            self.tx_timestamps.popleft()
        while self.op_timestamps and self.op_timestamps[0] < cutoff:
            self.op_timestamps.popleft()

    def get_rates(self):
        now = datetime.utcnow().timestamp()
        self._trim(now)
        return round(len(self.tx_timestamps) / 30.0, 1), round(len(self.op_timestamps) / 30.0, 1)

    def to_dict(self):
        return {
            'current_ledger': self.current_ledger,
            'ledgers': list(self.ledgers),
            'transactions': list(self.transactions),
            'tps_history': list(self.tps_history),
            'stats': self.stats,
        }


class Broadcaster:
    def __init__(self, state):
        self.state = state
        self.subscribers = set()
        self.running = False

    async def start(self):
        self.running = True
        while self.running:
            try:
                r = await aioredis.from_url(REDIS_URL)
                pubsub = r.pubsub()
                await pubsub.subscribe('stellar:ledger', 'stellar:tx')
                print('Subscribed to stellar:ledger, stellar:tx', flush=True)
                await asyncio.gather(self._listen(pubsub), self._tick())
            except Exception as e:
                print(f'Redis error: {e}', flush=True)
                await asyncio.sleep(2)

    async def _listen(self, pubsub):
        async for msg in pubsub.listen():
            if not self.running:
                break
            if msg['type'] != 'message':
                continue
            try:
                data = json.loads(msg['data'])
                t = data.get('type')
                if t == 'ledger_consensus':
                    self.state.add_ledger(
                        data['slot'], data.get('txs', 0), data.get('failed', 0),
                        data.get('ops', 0), data.get('timestamp', '')
                    )
                    await self._broadcast(data)
                elif t == 'tx':
                    self.state.add_tx(data)
                    await self._broadcast(data)
            except Exception:
                pass

    async def _tick(self):
        while self.running:
            tps, ops_per_sec = self.state.get_rates()
            self.state.tps_history.append({'tps': tps, 'ops': ops_per_sec})
            await self._broadcast({
                'type': 'stats',
                'tps': tps,
                'ops_per_sec': ops_per_sec,
                **self.state.stats,
            })
            await asyncio.sleep(1)

    async def _broadcast(self, event):
        if not self.subscribers:
            return
        msg = json.dumps(event)
        dead = set()
        for ws in self.subscribers:
            try:
                await ws.send_str(msg)
            except Exception:
                dead.add(ws)
        self.subscribers -= dead


state = State()
broadcaster = None


async def ws_handler(request):
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    await ws.send_str(json.dumps({'type': 'init', 'state': state.to_dict()}))
    broadcaster.subscribers.add(ws)
    try:
        async for _ in ws:
            pass
    finally:
        broadcaster.subscribers.discard(ws)
    return ws


async def index_handler(request):
    return web.FileResponse('./index.html')


async def svg_handler(request):
    return web.FileResponse('./stellar-tv.svg', headers={'Content-Type': 'image/svg+xml'})


async def favicon_handler(request):
    return web.FileResponse('./favicon.png', headers={'Content-Type': 'image/png'})


async def on_startup(app):
    global broadcaster
    broadcaster = Broadcaster(state)
    app['task'] = asyncio.create_task(broadcaster.start())


async def on_cleanup(app):
    broadcaster.running = False
    app['task'].cancel()
    try:
        await app['task']
    except asyncio.CancelledError:
        pass


def create_app():
    app = web.Application()
    app.router.add_get('/', index_handler)
    app.router.add_get('/ws', ws_handler)
    app.router.add_get('/stellar-tv.svg', svg_handler)
    app.router.add_get('/favicon.png', favicon_handler)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


if __name__ == '__main__':
    print(f'Starting StellarTV on http://{HOST}:{PORT}', flush=True)
    web.run_app(create_app(), host=HOST, port=PORT)
