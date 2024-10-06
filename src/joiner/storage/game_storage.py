"""Module to store and retrieve GameInfo objects"""
from pathlib import Path
from src.common.storage import Storage
from src.common.storage.key import StorageKeys
from src.joiner.models import GameInfo

class GameStorageKeys(StorageKeys):
    """Class to represent the keys of the GameStorage"""

    @classmethod
    def from_review(cls, review):
        """Creates a GameStorageKeys object from a Review object"""
        return cls([str(review.petition_id), str(review.app_id)])

    @classmethod
    def from_game(cls, game):
        """Creates a GameStorageKeys object from a GameInfo object"""
        return cls([str(game.petition_id), str(game.app_id)])

class GameStorage(Storage):
    """Object to store and retrieve GameInfo objects"""

    def __init__(self, storage_path: Path):
        super().__init__(storage_path, GameInfo.from_bytes)

    def get_from_review(self, review):
        """Retrieves a GameInfo object from a Review object"""
        return self.get(GameStorageKeys.from_review(review))

    def save_game(self, game):
        """Saves a GameInfo object"""
        super().save(GameStorageKeys.from_game(game), game)
