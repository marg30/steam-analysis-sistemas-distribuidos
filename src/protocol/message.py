from protocol.protocol import Protocol

class MessageMeta(type):
    def __new__(cls, name, bases, attrs):
        new_class = super().__new__(cls, name, bases, attrs)
        if "CODE" in attrs:
            Protocol.register_message(new_class)
        return new_class


class Message(metaclass=MessageMeta):

    def decode(self, data_bytes) -> list: ...

    @classmethod
    def encode(cls, *args, **kwargs) -> bytearray:
        return bytearray(cls.CODE.value)
