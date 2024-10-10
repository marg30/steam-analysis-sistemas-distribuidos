import json
from protocol.message import Message
from protocol.serialization.types import MessageTypes

class ResultMessage(Message):
    CODE = MessageTypes.Result.value

    @classmethod
    def encode(cls, result, *args, **kwargs) -> bytearray:
        message_bytes = bytearray()
        serialized_result = json.dumps(result).encode()
        serialized_result_len = len(serialized_result).to_bytes(5,"big")
        message_bytes.extend(cls.CODE)
        message_bytes.extend(serialized_result_len)
        message_bytes.extend(serialized_result)
        return message_bytes

    def decode(self, data_bytes) -> list:
        return json.loads(data_bytes.decode())
