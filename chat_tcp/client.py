"""Cliente gráfico del chat TCP."""

import queue
import socket
import threading
import tkinter as tk
from tkinter import ttk
from tkinter.scrolledtext import ScrolledText

from .protocol import MAX_FRAME_BYTES, decode_message, encode_message


def take_frames(buffer):
    while (end := buffer.find(b"\n")) >= 0:
        if end >= MAX_FRAME_BYTES:
            raise ValueError("El servidor envió una trama demasiado larga.")
        payload = bytes(buffer[:end])
        del buffer[:end + 1]
        yield decode_message(payload)
    if len(buffer) >= MAX_FRAME_BYTES:
        raise ValueError("El servidor envió una trama demasiado larga.")


class Connection:
    def __init__(self, host, port, first_frame):
        self.outgoing = queue.Queue(maxsize=32)
        self.incoming = queue.Queue(maxsize=128)
        self.stop = threading.Event()
        self.reason = "Desconectado."
        self.thread = threading.Thread(
            target=self.run, args=(host, port, first_frame), daemon=True
        )
        self.thread.start()

    def run(self, host, port, first_frame):
        buffer = bytearray()
        try:
            with socket.create_connection((host, port), timeout=1.5) as sock:
                sock.settimeout(0.1)
                if self.stop.is_set():
                    return
                sock.sendall(first_frame)
                while not self.stop.is_set():
                    try:
                        frame = self.outgoing.get_nowait()
                    except queue.Empty:
                        pass
                    else:
                        sock.sendall(frame)
                    try:
                        data = sock.recv(MAX_FRAME_BYTES)
                    except socket.timeout:
                        continue
                    if not data:
                        self.reason = (
                            "El servidor cerró la conexión con una trama incompleta."
                            if buffer else "El servidor cerró la conexión."
                        )
                        return
                    buffer.extend(data)
                    for message in take_frames(buffer):
                        self.incoming.put_nowait(message)
                sock.sendall(encode_message({"type": "quit"}))
        except queue.Full:
            self.reason = "Se recibieron demasiados mensajes pendientes."
        except (OSError, ValueError) as exc:
            if not self.stop.is_set():
                self.reason = f"Conexión terminada: {exc}"


class ChatClient:
    def __init__(self, root):
        self.root = root
        self.connection = None
        self.retiring = None
        self.name = ""
        self.pending = False
        self.joined = False
        self.closing = False
        self.status = tk.StringVar(value="Desconectado")
        root.title("Chat TCP")
        root.minsize(520, 360)

        panel = ttk.Frame(root, padding=12)
        panel.pack(fill="both", expand=True)
        panel.columnconfigure(1, weight=1)
        panel.columnconfigure(3, weight=1)
        panel.rowconfigure(4, weight=1)
        self.host = self.field(panel, "Servidor", "127.0.0.1", 0, 0)
        self.port = self.field(panel, "Puerto", "9090", 0, 2)
        self.user = self.field(panel, "Nombre", "", 1, 0)
        self.room = self.field(panel, "Sala", "general", 1, 2)

        self.connect_button = ttk.Button(panel, command=self.toggle_connection)
        self.connect_button.grid(row=2, column=0, columnspan=2, sticky="ew", pady=4)
        self.room_button = ttk.Button(panel, text="Cambiar sala", command=self.change_room)
        self.room_button.grid(row=2, column=2, columnspan=2, sticky="ew", padx=(6, 0))
        ttk.Label(panel, textvariable=self.status).grid(row=3, columnspan=4, sticky="w")
        self.transcript = ScrolledText(panel, wrap="word", state="disabled", height=12)
        self.transcript.grid(row=4, columnspan=4, sticky="nsew", pady=6)
        self.message = ttk.Entry(panel)
        self.message.grid(row=5, columnspan=3, sticky="ew")
        self.message.bind("<Return>", self.send_chat)
        self.send_button = ttk.Button(panel, text="Enviar", command=self.send_chat)
        self.send_button.grid(row=5, column=3, sticky="e", padx=(6, 0))
        self.refresh_controls()
        self.user.focus_set()
        root.protocol("WM_DELETE_WINDOW", self.close)
        root.after(30, self.poll)

    @staticmethod
    def field(panel, label, value, row, column):
        ttk.Label(panel, text=label).grid(row=row, column=column, sticky="w", padx=6)
        entry = ttk.Entry(panel, width=15)
        entry.insert(0, value)
        entry.grid(row=row, column=column + 1, sticky="ew", pady=2)
        return entry

    def refresh_controls(self):
        connected = self.connection is not None
        self.connect_button.configure(
            text="Desconectar" if connected else "Conectar",
            state="disabled" if self.retiring else "normal",
        )
        for entry in (self.host, self.port, self.user):
            entry.configure(state="disabled" if connected else "normal")
        ready = self.joined and not self.pending
        for widget in (self.room_button, self.message, self.send_button):
            widget.configure(state="normal" if ready else "disabled")

    def log(self, line):
        self.transcript.configure(state="normal")
        self.transcript.insert("end", line + "\n")
        newest_line = int(self.transcript.index("end-1c").split(".")[0])
        if newest_line > 501:
            self.transcript.delete("1.0", f"{newest_line - 500}.0")
        self.transcript.see("end")
        self.transcript.configure(state="disabled")

    def toggle_connection(self):
        if self.retiring is not None:
            return
        if self.connection is not None:
            self.disconnect("Desconectado.")
            return
        host, name, room = (entry.get().strip() for entry in (self.host, self.user, self.room))
        try:
            port = int(self.port.get())
        except ValueError:
            port = 0
        if not host or not name or not room or not 1 <= port <= 65535:
            self.log("Ingresa servidor, nombre, sala y un puerto entre 1 y 65535.")
            return
        try:
            first_frame = encode_message({"type": "join", "name": name, "room": room})
        except ValueError as exc:
            self.log(str(exc))
            return
        self.connection = Connection(host, port, first_frame)
        self.name = name
        self.pending = True
        self.status.set("Conectando…")
        self.refresh_controls()

    def disconnect(self, reason):
        self.connection.stop.set()
        if self.connection.thread.is_alive():
            self.retiring = self.connection
        self.connection = None
        self.joined = self.pending = False
        self.status.set("Desconectado")
        self.log(reason)
        self.refresh_controls()

    def enqueue(self, message):
        try:
            self.connection.outgoing.put_nowait(encode_message(message))
        except ValueError as exc:
            self.log(str(exc))
        except queue.Full:
            self.log("Hay mensajes pendientes. Intenta de nuevo.")
        else:
            return True
        return False

    def change_room(self):
        room = self.room.get().strip()
        if not room:
            self.log("Ingresa el nombre de la sala.")
        elif self.enqueue({"type": "join", "name": self.name, "room": room}):
            self.pending = True
            self.refresh_controls()

    def send_chat(self, event=None):
        if self.joined and not self.pending:
            text = self.message.get()
            if text.strip() and self.enqueue({"type": "chat", "text": text}):
                self.message.delete(0, "end")

    def receive(self, message):
        kind = message.get("type")
        name, room = message.get("name", ""), message.get("room", "")
        if kind == "joined":
            self.joined, self.pending = True, False
            self.status.set(f"Sala: {room}")
            self.log(f"Entraste a la sala {room}.")
            self.refresh_controls()
            self.message.focus_set()
        elif kind == "chat":
            self.log(f"[{room}] {name}: {message.get('text', '')}")
        elif kind == "presence" and message.get("action") in ("joined", "left"):
            action = "entró" if message["action"] == "joined" else "salió"
            self.log(f"[{room}] {name} {action}.")
        elif kind == "error":
            self.log(f"Error ({message.get('code', '')}): {message.get('message', '')}")
            if not self.joined:
                self.disconnect("No se pudo entrar a la sala.")
            else:
                self.pending = False
                self.refresh_controls()

    def poll(self):
        if self.closing:
            return
        if self.retiring is not None and not self.retiring.thread.is_alive():
            self.retiring = None
            self.refresh_controls()
        connection = self.connection
        if connection is not None:
            finished = not connection.thread.is_alive()
            for _ in range(32):
                try:
                    message = connection.incoming.get_nowait()
                except queue.Empty:
                    if finished:
                        self.disconnect(connection.reason)
                    break
                self.receive(message)
                if self.connection is not connection:
                    break
        self.root.after(30, self.poll)

    def close(self):
        if self.closing:
            return
        self.closing = True
        connection = self.connection or self.retiring
        if connection is not None:
            connection.stop.set()
        self.root.withdraw()

        def finish(remaining):
            if connection is None or not connection.thread.is_alive() or remaining == 0:
                self.root.destroy()
            else:
                self.root.after(30, finish, remaining - 1)

        finish(65)


def main():
    root = tk.Tk()
    ChatClient(root)
    root.mainloop()


if __name__ == "__main__":
    main()
