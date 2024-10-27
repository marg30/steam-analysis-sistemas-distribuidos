"""Module containing logic to store and retrieve GameInfo objects"""
from pathlib import Path
from typing import Callable, List
try:
    from common.storage.sharding import ShardManager, Storageable
    from common.storage.key import StorageKeys
except ImportError as e:
    from src.common.storage.sharding import ShardManager, Storageable
    from src.common.storage.key import StorageKeys

class Storage:
    """Object to store and retrieve objects to/from a storage"""
    # TODO: This class could receive a Lock object to
    #       ensure that only one process is writing to the storage
    def __init__(self, storage_path: Path, load_fn: Callable[[bytes], Storageable]):
        self.storage_path = storage_path
        self.shard_manager = ShardManager(storage_path)
        self.load_fn = load_fn

    def save(self, keys: StorageKeys, data: Storageable):
        """Saves an object"""
        self.shard_manager.store(keys, data)

    def get(self, keys: StorageKeys) -> Storageable:
        """Retrieves a GameInfo object from a Review object"""
        data = self.shard_manager.load(keys)
        return self.load_fn(data)
    
    def get_in_key(self, keys: StorageKeys) -> List[str]:
        """Retrieves a list of shards in the key"""
        data = self.shard_manager.load_subshard(keys)
        return data
    
    def get_all_in_key(self, keys: StorageKeys) -> List[Storageable]:
        """Retrieves all Storageable objects in key"""
        data = self.shard_manager.load_multiple(keys)
        return [self.load_fn(item) for item in data if item]

    def delete(self, keys: StorageKeys):
        """Deletes a key"""
        self.shard_manager.delete(keys)
