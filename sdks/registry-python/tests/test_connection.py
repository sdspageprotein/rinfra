import asyncio
import json
import unittest

from rinfra_registry_sdk import ConnectionState, Endpoint, Registration, RegistryClient, RegistryClientConfig


class RegistryConnectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_silent_gateway_cannot_keep_client_connected(self):
        peers = asyncio.Queue()
        server = await asyncio.start_server(lambda r, w: peers.put_nowait((r, w)), "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        client = RegistryClient(
            RegistryClientConfig(f"127.0.0.1:{port}", "test", ping_interval_secs=0.05),
            Registration("one", [Endpoint("http", "localhost:8080")]),
        )
        async with server:
            start = asyncio.create_task(client.start())
            reader, writer = await asyncio.wait_for(peers.get(), 2)
            try:
                size = int.from_bytes(await reader.readexactly(4), "big")
                self.assertIn("Register", json.loads(await reader.readexactly(size)))
                ack = b'{"RegisterAck":{"success":true}}'
                writer.write(len(ack).to_bytes(4, "big") + ack)
                await writer.drain()
                await asyncio.wait_for(start, 2)
                self.assertEqual(client.state, ConnectionState.CONNECTED)
                await asyncio.wait_for(reader.read(), 1)
                self.assertEqual(client.state, ConnectionState.RECONNECTING)
            finally:
                await client.stop()
                writer.close()
                await writer.wait_closed()
            self.assertEqual(client.state, ConnectionState.DISCONNECTED)
