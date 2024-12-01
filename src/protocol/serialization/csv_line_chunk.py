from protocol.message import Message
from protocol.serialization.types import MessageTypes
from protocol.serialization.charset import SpecialCharset

class CsvChunkMessage(Message):
    CODE = None

    SEQUENCE_NUMBER_LEN = 5
    DATA_LEN = 5

    @classmethod
    def encode(cls, sequence_number, chunk, *args, **kwargs) -> bytearray:
        message_bytes = bytearray()
        serialized_chunk = chunk.encode()
        serialized_chunk_len = len(serialized_chunk)
        serialized_sequence_number = sequence_number.to_bytes(cls.SEQUENCE_NUMBER_LEN, "big")
        serialized_sequence_number_len = len(serialized_sequence_number)
        message_bytes.extend(cls.CODE)
        message_bytes.extend((serialized_chunk_len + serialized_sequence_number_len).to_bytes(cls.DATA_LEN,"big"))
        message_bytes.extend(serialized_sequence_number)
        message_bytes.extend(serialized_chunk)
        return message_bytes

    def decode(self, data_bytes) -> list:
        sequence_number = int.from_bytes(data_bytes[:self.SEQUENCE_NUMBER_LEN], "big", signed=False)
        return sequence_number, list(map(lambda x: x.encode(), data_bytes[self.SEQUENCE_NUMBER_LEN:].decode().split(SpecialCharset.RECORD_SEPARATOR.value)))

class GamesChunkMessage(CsvChunkMessage):
    CODE = MessageTypes.GamesChunk.value

class ReviewsChunkMessage(CsvChunkMessage):
    CODE = MessageTypes.ReviewsChunk.value

class AckMessage(Message):
    CODE = MessageTypes.Ack.value
    SEQUENCE_NUMBER_LEN = 5

    @classmethod
    def encode(cls, sequence_number: int) -> bytearray:
        message_bytes = bytearray()
        serialized_sequence_number = sequence_number.to_bytes(cls.SEQUENCE_NUMBER_LEN, "big")
        message_bytes.extend(cls.CODE)
        message_bytes.extend((cls.SEQUENCE_NUMBER_LEN).to_bytes(5,"big"))
        message_bytes.extend(serialized_sequence_number)
        return message_bytes

    @classmethod
    def decode(self, data_bytes) -> int:
        return int.from_bytes(data_bytes, "big", signed=False)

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
