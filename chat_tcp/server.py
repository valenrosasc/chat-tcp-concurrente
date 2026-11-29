"""Servidor TCP concurrente con una cola de salida por conexión."""

import argparse
import asyncio
import logging
import os
import re
import signal
import socket
from dataclasses import dataclass, field

from .protocol import (
    MAX_FRAME_BYTES,
    MAX_NAME_CHARS,
    MAX_ROOM_CHARS,
    MAX_TEXT_CHARS,
    InvalidMessage,
    encode_message,
    read_message,
)

LOG = logging.getLogger(__name__)
ROOM_PATTERN = re.compile(rf"[a-z0-9_-]{{1,{MAX_ROOM_CHARS}}}")


@dataclass(frozen=True)
class Limits:
    max_clients: int = 64
    queue_size: int = 32
    handshake_timeout: float = 10.0
    idle_timeout: float = 300.0
    write_timeout: float = 2.0
    backlog: int = 64

    def __post_init__(self) -> None:
        if min(self.max_clients, self.queue_size, self.backlog) < 1:
            raise ValueError("Los límites de conexión, cola y backlog deben ser positivos")
        if min(self.handshake_timeout, self.idle_timeout, self.write_timeout) <= 0:
            raise ValueError("Los tiempos de espera deben ser positivos")


@dataclass(eq=False)
class Session:
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    outgoing: asyncio.Queue
    stop: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task | None = None
    name: str = ""
    room: str = ""


class ChatServer:
    def __init__(self, limits: Limits = Limits()):
        self.limits = limits
        self._listener: asyncio.Server | None = None
        self._sessions: set[Session] = set()
        self._users: dict[str, Session] = {}
        self._rooms: dict[str, set[Session]] = {}
        self._closing = False
        self.slow_disconnects = 0

    @property
    def active_clients(self) -> int:
        return len(self._sessions)

    async def start(self, host: str, port: int) -> int:
        if self._listener is not None:
            raise RuntimeError("El servidor ya está iniciado")

        self._closing = False
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            if os.name == "nt":
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            else:
                listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((host, port))
            listener.listen(self.limits.backlog)
            listener.setblocking(False)
            self._listener = await asyncio.start_server(
                self._accept,
                sock=listener,
                backlog=self.limits.backlog,
                limit=MAX_FRAME_BYTES - 1,
            )
        except BaseException:
            listener.close()
            raise

        return listener.getsockname()[1]

    async def close(self) -> None:
        if self._listener is None:
            return
        self._closing = True
        listener = self._listener
        listener.close()
        sessions = tuple(self._sessions)
        for session in sessions:
            session.stop.set()

        # Detener las sesiones antes de wait_closed también funciona con
        # versiones de asyncio que esperan a que sus conexiones terminen.
        if sessions:
            await asyncio.gather(*(session.task for session in sessions))
        await listener.wait_closed()
        self._listener = None

    def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self._closing or len(self._sessions) >= self.limits.max_clients:
            writer.transport.abort()
            return

        session = Session(reader, writer, asyncio.Queue(maxsize=self.limits.queue_size))
        self._sessions.add(session)
        session.task = asyncio.create_task(self._serve_session(session))

    async def _serve_session(self, session: Session) -> None:
        readers_and_writers = (
            asyncio.create_task(self._receive_messages(session)),
            asyncio.create_task(self._send_messages(session)),
            asyncio.create_task(session.stop.wait()),
        )
        try:
            done, _ = await asyncio.wait(readers_and_writers, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, ConnectionError, OSError):
            pass
        except asyncio.TimeoutError:
            LOG.debug("Tiempo de lectura agotado: %s", session.name or "sin identificar")
        except Exception:
            LOG.exception("Fallo al atender una conexión")
        finally:
            session.stop.set()
            self._leave_room(session)
            if session.name:
                self._users.pop(session.name.casefold(), None)
            for task in readers_and_writers:
                task.cancel()
            await asyncio.gather(*readers_and_writers, return_exceptions=True)
            try:
                session.writer.close()
                await asyncio.wait_for(session.writer.wait_closed(), self.limits.write_timeout)
            except (asyncio.TimeoutError, OSError):
                session.writer.transport.abort()
            finally:
                self._sessions.discard(session)

    async def _receive_messages(self, session: Session) -> None:
        try:
            first = await asyncio.wait_for(read_message(session.reader), self.limits.handshake_timeout)
        except InvalidMessage:
            await self._reject_join(session, "Se esperaba un objeto JSON con type, name y room.")
            return
        if session.stop.is_set():
            return
        if first.get("type") != "join":
            await self._reject_join(session, "El primer mensaje debe ser join.")
            return
        try:
            self._join_room(session, first)
        except InvalidMessage as error:
            await self._reject_join(session, str(error))
            return

        while not session.stop.is_set():
            try:
                message = await asyncio.wait_for(read_message(session.reader), self.limits.idle_timeout)
                if session.stop.is_set():
                    return
                kind = message.get("type")
                if kind == "quit":
                    return
                if kind == "join":
                    self._join_room(session, message)
                elif kind == "chat":
                    self._chat(session, message.get("text"))
                else:
                    raise InvalidMessage("Tipo no reconocido. Usa join, chat o quit.")
            except InvalidMessage as error:
                self._enqueue(session, self._error_frame("invalid_message", str(error)))

    async def _reject_join(self, session: Session, message: str) -> None:
        # Aún no hay sala ni mensajes en cola para esta sesión.
        await asyncio.wait_for(
            self._write(session, self._error_frame("invalid_join", message)),
            self.limits.write_timeout,
        )

    async def _send_messages(self, session: Session) -> None:
        while not session.stop.is_set():
            frame = await session.outgoing.get()
            try:
                await asyncio.wait_for(self._write(session, frame), self.limits.write_timeout)
            except asyncio.TimeoutError:
                self._disconnect_slow(session, "tiempo de escritura agotado")
                return

    async def _write(self, session: Session, frame: bytes) -> None:
        session.writer.write(frame)
        await session.writer.drain()

    def _enqueue(self, session: Session, frame: bytes) -> None:
        if session.stop.is_set():
            return
        try:
            session.outgoing.put_nowait(frame)
        except asyncio.QueueFull:
            self._disconnect_slow(session, "cola de salida llena")

    def _disconnect_slow(self, session: Session, reason: str) -> None:
        if not session.stop.is_set():
            self.slow_disconnects += 1
            LOG.info("Cliente lento retirado (%s): %s", reason, session.name)
            session.stop.set()
            session.writer.transport.abort()

    @staticmethod
    def _error_frame(code: str, message: str) -> bytes:
        return encode_message({"type": "error", "code": code, "message": message})

    # Estado compartido confinado al event loop. Estas operaciones son
    # síncronas: no hay await entre validar y actualizar nombres o salas.
    def _join_room(self, session: Session, message: dict) -> None:
        name, room = message.get("name"), message.get("room")
        if not isinstance(name, str) or not isinstance(room, str):
            raise InvalidMessage("Envía name y room como texto.")
        name, room = name.strip(), room.strip().lower()
        if not 1 <= len(name) <= MAX_NAME_CHARS or not name.isprintable():
            raise InvalidMessage(f"El nombre debe tener de 1 a {MAX_NAME_CHARS} caracteres visibles.")
        if ROOM_PATTERN.fullmatch(room) is None:
            raise InvalidMessage("La sala admite de 1 a 24 letras ASCII, números, guion o guion bajo.")
        if session.name and session.name != name:
            raise InvalidMessage("Conserva el mismo nombre al cambiar de sala.")
        if self._users.get(name.casefold()) not in (None, session):
            raise InvalidMessage("Ese nombre ya está en uso.")

        joined = encode_message({"type": "joined", "name": name, "room": room})
        if session.room == room:
            self._enqueue(session, joined)
            return
        self._leave_room(session)
        session.name, session.room = name, room
        self._users[name.casefold()] = session
        self._rooms.setdefault(room, set()).add(session)
        self._enqueue(session, joined)
        self._announce("joined", session, room)

    def _leave_room(self, session: Session) -> None:
        room = session.room
        if room:
            session.room = ""
            members = self._rooms[room]
            members.discard(session)
            if not members:
                del self._rooms[room]
            elif not self._closing:
                self._announce("left", session, room)

    def _announce(self, action: str, session: Session, room: str) -> None:
        frame = encode_message({"type": "presence", "action": action, "name": session.name, "room": room})
        self._broadcast(room, frame, exclude=session)

    def _chat(self, session: Session, text: object) -> None:
        if not isinstance(text, str) or not 1 <= len(text.strip()) <= MAX_TEXT_CHARS:
            raise InvalidMessage(f"Escribe un mensaje de hasta {MAX_TEXT_CHARS} caracteres.")
        text = text.strip()
        if not text.isprintable():
            raise InvalidMessage("El mensaje debe contener caracteres visibles.")
        frame = encode_message({"type": "chat", "name": session.name, "room": session.room, "text": text})
        self._broadcast(session.room, frame)

    def _broadcast(self, room: str, frame: bytes, exclude: Session | None = None) -> None:
        for member in self._rooms.get(room, ()):
            if member is not exclude:
                self._enqueue(member, frame)


async def run(host: str, port: int) -> None:
    chat = ChatServer()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    installed = []
    previous = {}
    try:
        shutdown_signals = [signal.SIGINT, signal.SIGTERM]
        if hasattr(signal, "SIGBREAK"):
            shutdown_signals.append(signal.SIGBREAK)
        for signum in shutdown_signals:
            try:
                loop.add_signal_handler(signum, stop.set)
                installed.append(signum)
            except NotImplementedError:
                previous[signum] = signal.signal(signum, lambda *_: loop.call_soon_threadsafe(stop.set))
        bound_port = await chat.start(host, port)
        print(f"Servidor TCP en {host}:{bound_port}. Ctrl+C para apagar.", flush=True)
        await stop.wait()
    finally:
        try:
            await chat.close()
        finally:
            for signum in installed:
                loop.remove_signal_handler(signum)
            for signum, handler in previous.items():
                signal.signal(signum, handler)


def main() -> None:
    parser = argparse.ArgumentParser(description="Servidor TCP concurrente de chat por salas")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9090)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        asyncio.run(run(args.host, args.port))
    except OSError as error:
        parser.exit(1, f"No se pudo iniciar el servidor: {error}\n")


if __name__ == "__main__":
    main()
