"""Reconnect tests against a local fake TrueNAS WebSocket server."""

import asyncio
import json
import logging
import unittest

import aiohttp
from aiohttp import web

from custom_components.truenas_scale.api import TrueNASScaleClient

LOOP_ERROR = "Error in TrueNAS WebSocket listen loop"


class Counter(logging.Handler):
    def __init__(self):
        super().__init__()
        self.count = 0

    def emit(self, record):
        if LOOP_ERROR in record.getMessage():
            self.count += 1
            if self.count > 2000:  # break the unpatched hot loop so the test can end
                raise SystemExit("hot loop")


class FakeNAS:
    """Speaks JSON-RPC on /api/current only; other paths accept but never answer."""

    def __init__(self):
        self.sockets, self.opened, self.unauth_calls = [], 0, 0
        self.login_delay = 0.0

    async def handler(self, request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        self.sockets.append(ws)
        self.opened += 1
        authed = False
        async for msg in ws:
            if request.path != "/api/current":
                continue
            req = json.loads(msg.data)
            if req["method"] == "auth.login_ex":
                await asyncio.sleep(self.login_delay)
                authed, result = True, {"response_type": "SUCCESS"}
            else:
                self.unauth_calls += not authed
                result = {"method": req["method"]}
            await ws.send_json({"jsonrpc": "2.0", "id": req["id"], "result": result})
        return ws

    async def start(self, port=0):
        app = web.Application()
        app.router.add_get("/{tail:.*}", self.handler)
        self.runner = web.AppRunner(app, shutdown_timeout=0.1)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", port, reuse_address=True)
        await site.start()
        self.port = site._server.sockets[0].getsockname()[1]

    async def drop(self):
        for ws in self.sockets:
            if ws._req is not None and ws._req.transport:
                ws._req.transport.abort()
        self.sockets.clear()

    async def stop(self):
        await self.drop()
        await self.runner.cleanup()


class ReconnectTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.log = Counter()
        self.logger = logging.getLogger("custom_components.truenas_scale.api")
        self.logger.addHandler(self.log)
        self.nas = FakeNAS()
        await self.nas.start()
        self.session = aiohttp.ClientSession()
        self.client = TrueNASScaleClient(
            "127.0.0.1", "k", port=self.nas.port, use_ssl=False, session=self.session
        )

    async def asyncTearDown(self):
        await self.client.close()
        await self.session.close()
        await self.nas.stop()
        self.logger.removeHandler(self.log)

    async def poll(self, n=11):
        return await asyncio.gather(
            *(self.client.call(f"m{i}", timeout=3) for i in range(n)), return_exceptions=True
        )

    def listeners(self):
        return [t for t in asyncio.all_tasks() if "_listen_loop" in repr(t.get_coro())]

    async def test_parallel_calls_share_one_reconnect(self):
        await self.client.connect()
        await self.nas.drop()
        await asyncio.sleep(0.05)
        opened = self.nas.opened
        self.nas.login_delay = 0.05
        res = await self.poll()
        self.assertEqual([r["method"] for r in res], [f"m{i}" for i in range(11)])
        self.assertEqual(self.nas.opened - opened, 1)
        self.assertEqual(self.nas.unauth_calls, 0)
        self.assertEqual(len(self.listeners()), 1)
        self.assertEqual(self.log.count, 0)

    async def test_repeated_drops_do_not_loop_or_leak(self):
        await self.client.connect()
        for _ in range(15):
            await self.nas.drop()
            await self.poll()
        res = await self.poll()
        self.assertFalse([r for r in res if isinstance(r, Exception)])
        self.assertEqual(len(self.listeners()), 1)
        self.assertEqual(self.client._pending_requests, {})
        self.assertLessEqual(self.log.count, 15)

    async def test_recovers_after_outage(self):
        await self.client.connect()
        port = self.nas.port
        await self.nas.stop()
        for _ in range(3):
            res = await self.poll()
            self.assertTrue(all(isinstance(r, Exception) for r in res))
        self.assertEqual(self.listeners(), [])
        await self.nas.start(port)
        res = await self.poll()
        self.assertFalse([r for r in res if isinstance(r, Exception)], res)
        self.assertEqual(self.client.path, "/api/current")

    async def test_read_error_ends_listener(self):
        await self.client.connect()

        async def broken():
            raise RuntimeError("Concurrent call to receive() is not allowed")

        listener = self.client._listen_task
        self.client._ws.receive = broken
        await self.client.call("wake", timeout=1)
        await asyncio.wait([listener], timeout=1)
        self.assertTrue(listener.done())
        self.assertEqual(self.log.count, 1)
        self.assertFalse(self.client.is_connected)
        self.assertEqual((await self.client.call("again"))["method"], "again")

    async def test_drop_during_login_does_not_deadlock(self):
        await self.client.connect()
        await self.nas.drop()
        self.nas.login_delay = 0.3
        task = asyncio.create_task(self.poll())
        await asyncio.sleep(0.15)
        await self.nas.drop()
        await asyncio.wait_for(task, 10)
        self.nas.login_delay = 0
        res = await asyncio.wait_for(self.poll(), 10)
        self.assertFalse([r for r in res if isinstance(r, Exception)], res)
