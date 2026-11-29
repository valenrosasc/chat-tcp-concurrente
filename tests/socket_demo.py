"""Demostración acotada de backpressure con sockets TCP reales en localhost."""

import asyncio
import socket

from chat_tcp.protocol import encode_message, read_message
from chat_tcp.server import ChatServer, Limits
from tests.test_chat import Peer

HOST = "127.0.0.1"
MAX_MESSAGES = 2048


async def demo():
    server = ChatServer(Limits(queue_size=8, write_timeout=1))
    slow = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    fast = None
    try:
        port = await server.start(HOST, 0)
        fast = Peer(*(await asyncio.open_connection(HOST, port)))
        await fast.send(type="join", name="Rapido", room="carga")
        await fast.expect("joined")

        slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        slow.setblocking(False)
        loop = asyncio.get_running_loop()
        await loop.sock_connect(slow, (HOST, port))
        await loop.sock_sendall(slow, encode_message({"type": "join", "name": "Lento", "room": "carga"}))
        assert (await fast.expect("presence"))["name"] == "Lento"
        # Lento deja de leer. Rapido comprueba su eco antes de seguir.
        for delivered in range(1, MAX_MESSAGES + 1):
            text = f"{delivered:04d} " + "x" * 460
            await fast.send(type="chat", text=text)
            assert (await fast.expect("chat"))["text"] == text
            if server.slow_disconnects:
                await fast.send(type="chat", text="Sigo conectado")
                assert (await fast.expect("chat"))["text"] == "Sigo conectado"
                print(f"{delivered} ecos correctos. Lento retirado y Rapido sigue conectado.")
                return
        print(f"{MAX_MESSAGES} ecos correctos. Los búferes TCP absorbieron la carga sin retirar a Lento.")
    finally:
        slow.close()
        try:
            if fast is not None:
                await fast.close()
        finally:
            await server.close()


if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(demo(), timeout=25))
