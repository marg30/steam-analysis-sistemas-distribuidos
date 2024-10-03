"""Module to implement sharding of the storage"""
from typing import Dict, Optional
from pathlib import Path
from src.joiner.storage.key import StorageKey
import logging

class Shard:
    """Class to represent a shard"""
    def __init__(self, shard_id: str, base_path: Path):
        self.shard_id = shard_id
        self.base_path = base_path
        self.files = {}
        self._ensure_shard_path()

    def _ensure_shard_path(self):
        shard_path = self.base_path / self.shard_id
        shard_path.mkdir(parents=True, exist_ok=True)

    def store(self, key: str, content: bytes):
        """Stores content in the shard"""
        if key not in self.files:
            file_path = self.base_path / self.shard_id / key
            self.files[key] = file_path
        with open(self.files[key], 'wb') as f:
            f.write(content)

    def load(self, key: str) -> Optional[bytes]:
        """Loads content from the shard"""
        if not self._key_exists(key):
            logging.error("Key not found: %s", key)
            return None
        with open(self.files[key], 'rb') as f:
            return f.read()

    def _key_exists(self, key: str) -> bool:
        if key in self.files:
            return True
        if (self.base_path / self.shard_id / key).exists():
            self.files[key] = self.base_path / self.shard_id / key
            return True
        return False

class ShardManager:
    """Class to manage the shards and save/retrieve content from them"""
    shards: Dict[str, Shard] = {}

    def __init__(self, base_path: Path):
        self.base_path = base_path

    def store(self, key: StorageKey, content: bytes):
        """Stores content in the corresponding shard"""
        if key.main_key not in self.shards:
            self.shards[key.main_key] = Shard(key.main_key, self.base_path)
        self.shards[key.main_key].store(key.secondary_key, content)

    def load(self, key: StorageKey) -> Optional[bytes]:
        """Loads content from the corresponding shard"""
        if key.main_key not in self.shards:
            logging.error("Main key not found: %s", key.main_key)
            return None
        return self.shards[key.main_key].load(key.secondary_key)
