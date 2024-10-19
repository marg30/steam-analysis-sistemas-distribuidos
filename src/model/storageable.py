import base64
import json

class StorageableDict:

    def __init__(self, d):
        self._d = d
    
    @classmethod
    def load(cls, d_bytes):
        if not d_bytes:
            return None
        return json.loads(base64.b64decode(d_bytes).decode())

    def to_bytes(self):
        return base64.b64encode(json.dumps(self._d).encode())
