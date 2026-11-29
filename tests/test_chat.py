import asyncio
import time
import unittest

from chat_tcp.protocol import encode_message, read_message
from chat_tcp.server import ChatServer, Limits

WAIT = 5.0


class Peer:
    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer

    async def send(self, **message):
        self.writer.write(encode_message(message))
        await asyncio.wait_for(self.writer.drain(), WAIT)

    async def expect(self, kind):
        async def read_until_type():
            while True:
                message = await read_message(self.reader)
                if message["type"] == kind:
                    return message
                if message["type"] != "presence":
                    raise AssertionError(f"Se esperaba {kind}, llegó {message}")

        return await asyncio.wait_for(read_until_type(), WAIT)

    async def expect_closed(self):
        try:
            data = await asyncio.wait_for(self.reader.read(), WAIT)
        except ConnectionResetError:
            return
        if data:
            raise AssertionError(f"Llegaron datos después del cierre: {data[:100]!r}")

    async def close(self):
        self.writer.close()
        try:
            await asyncio.wait_for(self.writer.wait_closed(), WAIT)
        except ConnectionResetError:
            pass


class StalledWriterServer(ChatServer):
    """Simula drain detenido en una sola conexión TCP, sin depender del SO."""

    def __init__(self, limits):
        super().__init__(limits)
        self.stall_started = asyncio.Event()

    async def _write(self, session, frame):
        if session.name == "lento" and frame.startswith(b'{"type":"chat"'):
            self.stall_started.set()
            await asyncio.Future()
        await super()._write(session, frame)


class ChatTests(unittest.IsolatedAsyncioTestCase):
    async def start(self, server=None):
        self.server = server or ChatServer()
        self.addAsyncCleanup(lambda: asyncio.wait_for(self.server.close(), WAIT))
        self.port = await self.server.start("127.0.0.1", 0)

    async def peer(self, name=None, room="general"):
        reader, writer = await asyncio.wait_for(asyncio.open_connection("127.0.0.1", self.port), WAIT)
        peer = Peer(reader, writer)
        self.addAsyncCleanup(peer.close)
        if name is not None:
            await peer.send(type="join", name=name, room=room)
            self.assertEqual(await peer.expect("joined"), {"type": "joined", "name": name, "room": room})
        return peer

    async def test_partial_and_combined_frames(self):
        await self.start()
        ana, bob = await self.peer("Ana"), await self.peer()
        frame = encode_message({"type": "join", "name": "Bob", "room": "general"})
        bob.writer.write(frame[:9])
        await bob.writer.drain()
        await ana.send(type="chat", text="Funciona mientras Bob espera")
        self.assertEqual((await ana.expect("chat"))["text"], "Funciona mientras Bob espera")
        bob.writer.write(frame[9:] + encode_message({"type": "chat", "text": "Hola, César"}))
        await bob.expect("joined")
        self.assertEqual((await ana.expect("chat"))["text"], "Hola, César")
        self.assertEqual((await bob.expect("chat"))["name"], "Bob")

    async def test_room_isolation_and_room_change(self):
        await self.start()
        ana = await self.peer("Ana", "general")
        bob = await self.peer("Bob", "soporte")
        await ana.send(type="chat", text="solo general")
        self.assertEqual((await ana.expect("chat"))["room"], "general")
        await bob.send(type="chat", text="solo soporte")
        self.assertEqual((await bob.expect("chat"))["text"], "solo soporte")
        await bob.send(type="join", name="Bob", room="general")
        await bob.expect("joined")
        self.assertEqual((await ana.expect("presence"))["action"], "joined")
        await ana.send(type="chat", text="ahora hablamos")
        self.assertEqual((await ana.expect("chat"))["text"], "ahora hablamos")
        self.assertEqual((await bob.expect("chat"))["text"], "ahora hablamos")
        await bob.send(type="quit")
        self.assertEqual((await ana.expect("presence"))["action"], "left")
        await bob.expect_closed()

    async def test_name_uniqueness_and_reuse_after_eof(self):
        await self.start()
        ana = await self.peer("Ana")
        duplicate = await self.peer()
        await duplicate.send(type="join", name="ana", room="otra")
        self.assertEqual((await duplicate.expect("error"))["code"], "invalid_join")
        await duplicate.expect_closed()
        witness = await self.peer("Testigo")
        await ana.close()
        self.assertEqual((await witness.expect("presence"))["action"], "left")
        await self.peer("Ana")

    async def test_malformed_request_and_frame_limit(self):
        await self.start()
        peer = await self.peer("Ana")
        peer.writer.write(b"no es json\n")
        self.assertEqual((await peer.expect("error"))["code"], "invalid_message")
        await peer.send(type="chat", text="Todavía funciona")
        self.assertEqual((await peer.expect("chat"))["text"], "Todavía funciona")
        peer.writer.write(b"x" * 4096)
        await peer.expect_closed()

    async def test_connection_limit_and_handshake_timeout(self):
        await self.start(ChatServer(Limits(max_clients=1, handshake_timeout=0.5)))
        staller = await self.peer()
        while self.server.active_clients != 1:
            await asyncio.sleep(0.01)
        refused = await self.peer()
        await refused.expect_closed()
        await staller.expect_closed()
        await self.peer("Aceptado")

    async def test_idle_timeout(self):
        await self.start(ChatServer(Limits(idle_timeout=0.15)))
        peer = await self.peer("SinMensajes")
        await peer.expect_closed()

    async def test_slow_writer_does_not_block_room(self):
        await self.start(StalledWriterServer(Limits(queue_size=4, write_timeout=10)))
        slow, fast = await self.peer("lento"), await self.peer("rapido")
        self.assertEqual((await slow.expect("presence"))["name"], "rapido")
        for number in range(7):
            await fast.send(type="chat", text=f"mensaje {number}")
            self.assertEqual((await fast.expect("chat"))["text"], f"mensaje {number}")
            if number == 0:
                await asyncio.wait_for(self.server.stall_started.wait(), WAIT)
        await slow.expect_closed()
        self.assertEqual(self.server.slow_disconnects, 1)
        print("Cliente lento retirado. Los 7 mensajes del cliente rápido llegaron.", flush=True)

    async def test_stalled_writer_timeout(self):
        await self.start(StalledWriterServer(Limits(write_timeout=0.3)))
        slow, fast = await self.peer("lento"), await self.peer("rapido")
        self.assertEqual((await slow.expect("presence"))["name"], "rapido")
        await fast.send(type="chat", text="mensaje")
        self.assertEqual((await fast.expect("chat"))["text"], "mensaje")
        await slow.expect_closed()
        self.assertEqual(self.server.slow_disconnects, 1)

    async def test_concurrent_clients(self):
        await self.start()
        start = time.perf_counter()
        rooms = 4
        per_room = 8
        joined = await asyncio.gather(
            *(self.peer(f"user{i}", f"sala{i % rooms}") for i in range(rooms * per_room))
        )
        await asyncio.gather(*(peer.send(type="chat", text=f"mensaje {i}") for i, peer in enumerate(joined)))

        async def verify(index, peer):
            expected = {f"mensaje {i}" for i in range(index % rooms, len(joined), rooms)}
            for _ in range(per_room):
                message = await peer.expect("chat")
                self.assertEqual(message["room"], f"sala{index % rooms}")
                expected.remove(message["text"])
            self.assertEqual(expected, set())

        await asyncio.gather(*(verify(i, peer) for i, peer in enumerate(joined)))
        self.assertEqual(self.server.slow_disconnects, 0)
        print(
            f"{len(joined)} clientes, {rooms} salas, {len(joined) * per_room} entregas verificadas "
            f"en {time.perf_counter() - start:.2f} s.",
            flush=True,
        )

    async def test_shutdown_and_restart(self):
        await self.start()
        peer = await self.peer("Ana")
        await asyncio.wait_for(self.server.close(), WAIT)
        await peer.expect_closed()
        self.assertEqual(self.server.active_clients, 0)
        self.assertEqual(await self.server.start("127.0.0.1", self.port), self.port)
        await self.peer("Nueva")
