"""Module to store and retrieve GameInfo objects"""
from pathlib import Path
from src.common.storage import Storage
from src.common.storage.key import StorageKeys
from src.model.storageable import StorageableDict

class GameStorageKeys(StorageKeys):
    """Class to represent the keys of the GameStorage"""

    @classmethod
    def from_fields(cls, petition_id, app_id):
        return cls([str(petition_id), str(app_id)])

    @classmethod
    def from_review(cls, petition_id, review):
        """Creates a GameStorageKeys object from a Review object"""
        return cls([str(petition_id), str(review["app_id"])])

    @classmethod
    def from_game(cls, petition_id, game):
        """Creates a GameStorageKeys object from a GameInfo object"""
        return cls([str(petition_id), str(game["app_id"])])

    @classmethod
    def from_petition_id(cls, petition_id):
        """Creates a GameStorageKeys object for a petition_id"""
        return cls([str(petition_id)])

class GameStorage(Storage):
    """Object to store and retrieve GameInfo objects"""

    def __init__(self, storage_path: Path):
        super().__init__(storage_path, StorageableDict.load)

    def get_from_review(self, petition_id, review):
        """Retrieves a GameInfo object from a Review object"""
        return self.get(GameStorageKeys.from_review(petition_id, review))

    def save_game(self, petition_id, game):
        """Saves a GameInfo object"""
        super().save(GameStorageKeys.from_game(petition_id, game), StorageableDict(game))

    def clear(self, petition_id):
        super().delete(GameStorageKeys.from_petition_id(petition_id))
