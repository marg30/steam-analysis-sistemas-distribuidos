import json
import base64

class Parser:

    @classmethod
    def encode(cls, msg: dict) -> bytes:
        """Encodes a dictionary message into a base64-encoded byte string."""
        return base64.b64encode(json.dumps(msg).encode())

    @classmethod
    def decode(cls, msg: bytes) -> dict:
        """Decodes a base64-encoded byte string back into a dictionary."""
        return json.loads(json.loads(base64.b64decode(msg).decode()))
