import time

class TTLDict:
    def __init__(self, ttl):
        self.ttl = ttl
        self.store = {}

    def __setitem__(self, key, value):
        self.store[key] = (value, time.time())

    def __getitem__(self, key):
        value, timestamp = self.store[key]
        if time.time() - timestamp < self.ttl:
            return value
        else:
            del self.store[key]
            raise KeyError(f"{key} has expired")

    def __contains__(self, key):
        if key in self.store:
            _, timestamp = self.store[key]
            if time.time() - timestamp < self.ttl:
                return True
            else:
                del self.store[key]
        return False

    def __delitem__(self, key):
        if key in self.store:
            del self.store[key]

    def keys(self):
        self._cleanup_expired()
        return self.store.keys()

    def values(self):
        self._cleanup_expired()
        return (value for value, _ in self.store.values())

    def items(self):
        self._cleanup_expired()
        return ((key, value) for key, (value, _) in self.store.items())

    def _cleanup_expired(self):
        current_time = time.time()
        keys_to_delete = [key for key, (_, timestamp) in self.store.items() if current_time - timestamp >= self.ttl]
        for key in keys_to_delete:
            del self.store[key]