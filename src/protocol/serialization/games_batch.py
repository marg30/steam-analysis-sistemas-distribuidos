from protocol.message import Message
from protocol.serialization.types import MessageTypes
from protocol.serialization.separator import Separator

class GamesBatchMessage(Message):
    CODE = MessageTypes.GamesBatch.value

    @classmethod
    def encode(cls, batch, *args, **kwargs) -> bytearray:
        message_bytes = bytearray()
        serialized_batch = Separator.RECORD.value.join(batch).encode()
        serialized_batch_len = len(serialized_batch).to_bytes(5,"big")
        message_bytes.extend(cls.CODE)
        message_bytes.extend(serialized_batch_len)
        message_bytes.extend(serialized_batch)
        return message_bytes

    def decode(self, data_bytes) -> list:
        return data_bytes.decode().split(Separator.FIELD.value)