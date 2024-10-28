from protocol.message import Message
from protocol.serialization.types import MessageTypes

class NewRequestMessage(Message):
    CODE = MessageTypes.NewRequest.value

    @classmethod
    def encode(cls, *args, **kwargs) -> bytearray:
        message_bytes = bytearray()
        data = "THANKS".encode()
        data_len = len(data).to_bytes(5, "big")
        message_bytes.extend(cls.CODE)
        message_bytes.extend(data_len)
        message_bytes.extend(data)
        return message_bytes

    def decode(self, data_bytes) -> tuple:
        return data_bytes.decode()
