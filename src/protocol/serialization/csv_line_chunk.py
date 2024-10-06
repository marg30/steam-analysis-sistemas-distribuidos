from protocol.message import Message
from protocol.serialization.types import MessageTypes
from protocol.serialization.charset import SpecialCharset

class CsvChunkMessage(Message):
    CODE = None

    @classmethod
    def encode(cls, chunk, *args, **kwargs) -> bytearray:
        message_bytes = bytearray()
        serialized_chunk = chunk.encode()
        serialized_chunk_len = len(serialized_chunk).to_bytes(5,"big")
        message_bytes.extend(cls.CODE)
        message_bytes.extend(serialized_chunk_len)
        message_bytes.extend(serialized_chunk)
        return message_bytes

    def decode(self, data_bytes) -> list:
        return list(map(lambda x: x.encode(), data_bytes.decode().split(SpecialCharset.RECORD_SEPARATOR.value)))

class GamesChunkMessage(CsvChunkMessage):
    CODE = MessageTypes.GamesChunk.value

class ReviewsChunkMessage(CsvChunkMessage):
    CODE = MessageTypes.ReviewsChunk.value

class EndMessage(Message):
    CODE = MessageTypes.End.value

    @classmethod
    def encode(cls, *args, **kwargs) -> bytearray:
        message_bytes = bytearray()
        message_bytes.extend(cls.CODE)
        data = "END".encode()
        data_len = len(data).to_bytes(5,"big")
        message_bytes.extend(data_len)
        message_bytes.extend(data)
        return message_bytes

    def decode(self, data_bytes) -> tuple:
        return data_bytes
