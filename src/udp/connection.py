from enum import Enum
import logging
import socket
import threading
from typing import Any

from udp.parser import Parser
from udp.header import Header

PROTOCOL_MESSAGES_MAX_LENGHT = 4096


class SocketMode(Enum):
    DEFAULT = 0
    BROADCAST = 1


class UDPSocket:

    def __init__(self, mode=SocketMode.DEFAULT):
        self.headers = Header()
        self.encoding = Parser
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        if mode == SocketMode.BROADCAST:
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        self.running = threading.Event()

    def bind(self, address):
        self.socket.bind(address)

    def udp_message(self, msg: dict) -> bytes:
        data = self.encoding.encode(msg)
        header = self.headers.build(data)
        byte_array = bytearray(header)
        byte_array.extend(data)
        return bytes(byte_array)

    def receive(self, timeout: int = 10):
        self.socket.settimeout(timeout)
        self.running.set()
        while self.running.is_set():
            try:
                package, address = self.socket.recvfrom(PROTOCOL_MESSAGES_MAX_LENGHT)
                if not self.headers.valid(package):
                    continue
                parsed = Parser.decode(self.headers.data(package))
                return parsed, address
            except socket.timeout as e:
                raise e
            except OSError as e:
                logging.debug(f"[SOCKET] OS: {e}")
        raise KeyboardInterrupt

    def send_broadcast(self, data: dict, port: int):
        self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        self.send(data, ('<broadcast>', port))

    def send(self, data: dict, address):
        self.socket.sendto(self.udp_message(data), address)

    def close(self):
        self.socket.close()
        self.running.clear()