
from socket import socket

def _send(sock: socket, data) -> int:
    sent = 0
    while sent < len(data):
        _sent = sock.send(data[sent:])
        if _sent == 0:
            raise RuntimeError("Socket was closed")
        sent += _sent
    return sent

def _recv(sock: socket, n: int) -> bytes:
    buffer = bytearray()
    while len(buffer) < n:
        chunk = sock.recv(n - len(buffer))
        if not chunk:
            raise RuntimeError(f"Socket was closed")
        buffer.extend(chunk)
    return bytes(buffer)
