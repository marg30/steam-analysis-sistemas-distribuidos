import logging
from socket import socket

from protocol.base import _recv, _send

def bytes2int(bytes) -> int:
    return int.from_bytes(
        bytes,
        "big", signed=False
    )

class Protocol:

    CODE_LEN = 1
    # check `notebooks/csv_max_line_length.html`
    DATA_LENGTH_FIELD_LEN = 5
    MESSAGE_TYPES = {}

    @classmethod
    def register_message(cls, message_cls):
        cls.MESSAGE_TYPES[message_cls.CODE] = message_cls()

    @classmethod
    def recv(cls, sock: socket) -> list:
        code = _recv(sock, cls.CODE_LEN)
        data_len = bytes2int(_recv(sock, cls.DATA_LENGTH_FIELD_LEN))
        data_bytes = _recv(sock, data_len) if data_len else None
        if code not in cls.MESSAGE_TYPES:
            logging.warning(f"Unknown message type: {code}")
            return ["UNKNOWN"]
        msg_type = cls.MESSAGE_TYPES[code]
        msg = [code, data_len]
        data = msg_type.decode(data_bytes) if data_bytes else []
        msg.append(data)
        return msg

    @classmethod
    def send(cls, sock: socket, message_bytes) -> int:
        return _send(sock, message_bytes)

    @classmethod
    def code(cls, message_list: list) -> int:
        return message_list[0]
