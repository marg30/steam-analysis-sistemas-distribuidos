from protocol.message import Message
from protocol.serialization.types import MessageTypes

class AnnounceMessage(Message):
    CODE = MessageTypes.Announce.value

    @classmethod
    def encode(cls, *args, **kwargs) -> bytearray:
        message_bytes = bytearray()
        if "petition_id" in kwargs:
            data = kwargs["petition_id"]
        else: 
            data = -1
        data = str(data).encode()
        data_len = len(data).to_bytes(5, "big")
        message_bytes.extend(cls.CODE)
        message_bytes.extend(data_len)
        message_bytes.extend(data)
        return message_bytes

    def decode(self, data_bytes) -> int:
        return int(data_bytes.decode())

class AnnounceAckMessage(Message):
    CODE = MessageTypes.AnnounceAck.value

    @classmethod
    def encode(cls, petition_id, *args, **kwargs) -> bytearray:
        message_bytes = bytearray()
        data = str(petition_id).encode()
        data_len = len(data).to_bytes(5, "big")
        message_bytes.extend(cls.CODE)
        message_bytes.extend(data_len)
        message_bytes.extend(data)
        return message_bytes

    def decode(self, data_bytes) -> int:
        return int(data_bytes.decode())
