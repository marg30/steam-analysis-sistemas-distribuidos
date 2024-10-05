"""Module containing logic to store and retrieve GameInfo objects"""
from pathlib import Path
from src.joiner.models import GameInfo, Review
from src.joiner.storage.sharding import ShardManager
from src.joiner.storage.key import StorageKey

class GameStorage:
    """Object to store and retrieve GameInfo objects to/from a storage"""
    def __init__(self, storage_path: Path):
        self.storage_path = storage_path
        self.shard_manager = ShardManager(storage_path)

    def save(self, game: GameInfo):
        """Saves a GameInfo object"""
        key = StorageKey.from_game(game)
        self.shard_manager.store(key, game.as_bytes())

    def get_from_review(self, review: Review) -> GameInfo:
        """Retrieves a GameInfo object from a Review object"""
        key = StorageKey.from_review(review)
        data = self.shard_manager.load(key)
        if data is None:
            raise ValueError(f"GameInfo not found for review {review}")
        return GameInfo.from_bytes(data)
