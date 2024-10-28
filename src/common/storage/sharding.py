"""Module to implement sharding of the storage"""
import logging
import shutil
from typing import Optional, List
from pathlib import Path
try:
    from common.storage.key import StorageKeys
except ImportError as e:
    from src.common.storage.key import StorageKeys

class Storageable:
    """Class to represent an object that can be stored"""
    def to_bytes(self) -> bytes:
        """Converts the object to bytes"""
        raise NotImplementedError

    @classmethod
    def from_bytes(cls, data: bytes):
        """Builds an object from bytes"""
        raise NotImplementedError

class ShardManager:
    """Class to manage the shards and save/retrieve content from them"""
    shards: set[List[str]] = set()

    def __init__(self, base_path: Path):
        self.base_path = base_path

    def store(self, key: StorageKeys, content: dict):
        """Stores content in the corresponding shard"""
        shard_path = self._shard_path(key.parents)
        if shard_path not in self.shards:
            self.shards.add(shard_path)
            self._ensure_shard_path(shard_path)
        self._store(shard_path, key.keys[-1], content)

    def load(self, keys: StorageKeys) -> Optional[bytes]:
        """Loads content from the corresponding shard"""
        shard_path = self._shard_path(keys.parents)
        if not self._shard_exists(shard_path):
            return None
        return self._load(shard_path, keys.keys[-1])

    def delete(self, keys: StorageKeys):
        """Deletes content from the corresponding shard"""
        shard_path = self._shard_path(keys.keys)
        if not self._shard_exists(shard_path):
            return
        if shard_path.is_dir():
            shutil.rmtree(shard_path)
        if shard_path.is_file():
            shard_path.unlink()
        self.shards.remove(shard_path)
        logging.info(f"[DEBUG] {shard_path}")
    
    def load_multiple(self, keys: StorageKeys) -> List[Optional[bytes]]:
        """Loads content from the corresponding shard"""
        shard_path = self._shard_path(keys.keys)
        if not self._shard_exists(shard_path):
            return []
        return self._load_from_shard(shard_path, keys.keys[-1])
    
    def load_subshard(self, keys: StorageKeys) -> List[str]:
        """Loads content from the corresponding shard"""
        shard_path = self._shard_path(keys.keys)
        if not self._shard_exists(shard_path):
            return []
        return self._load_keys_from_shard(shard_path, keys.keys[-1])

    def _list_shards(self, keys: StorageKeys) -> List[Path]:
        """List the keys in the shard"""
        shard_path = self._shard_path(str(keys).split("/"))
        if not self._shard_exists(shard_path):
            return []
        return [path for path in shard_path.iterdir()]

    def _shard_exists(self, shard_path: Path) -> bool:
        if shard_path in self.shards:
            return True
        if shard_path.exists():
            self.shards.add(shard_path)
            return True
        return False

    def _shard_path(self, keys: List[str]) -> Path:
        shard_path = self.base_path
        for key in keys:
            shard_path /= key
        return shard_path

    def _ensure_shard_path(self, shard_path: Path):
        if not shard_path.exists():
            shard_path.mkdir(parents=True, exist_ok=True)

    def _store(self, shard_path: Path, key: str, content: Storageable):
        with open(shard_path / key, 'wb') as f:
            f.write(content.to_bytes())

    def _load(self, shard_path: Path, key: str) -> Optional[bytes]:
        file_path = shard_path / key
        if not file_path.exists():
            return None
        with open(shard_path / key, 'rb') as f:
            return f.read()
        
    def _load_keys_from_shard(self, shard_path: Path, key: str) -> List[str]:
        if not shard_path.is_dir():
            logging.error("Shard path is not a directory: %s", shard_path)
            return []
        list = [f.name for f in shard_path.iterdir() if f.is_dir()]
        return list
        
    def _load_from_shard(self, shard_path: Path, key: str) -> List[Optional[bytes]]:
        if not shard_path.is_dir():
            logging.error("Shard path is not a directory: %s", shard_path)
            return []
        storage_objects = []
        for file in shard_path.iterdir():
            if file.is_file():
                with open(file, 'rb') as f:
                    data = f.read()
                    storage_objects.append(data)
        return storage_objects
