from pathlib import Path
from common.storage import Storage, Storageable
from common.storage.key import StorageKeys
from dataclasses import asdict, dataclass
import json

@dataclass
class Game(Storageable):
    """Data model to store game playtime information."""
    app_id: int
    app_name: str
    metric: int
    last_modified_by: str = None
    previous_modified_by: str = None

    dict = asdict

    def to_bytes(self) -> bytes:
        return json.dumps(self.dict()).encode()

    @staticmethod
    def from_bytes(data: bytes) -> "Game":
        """Create a GamePlaytime object from bytes."""
        if not data:
            return None
        return Game(**json.loads(data.decode()))

@dataclass
class GameStorageKeys(StorageKeys):
    """Class to represent the keys for GamePlaytime storage."""

    @classmethod
    def from_raw_data(cls, data: dict):
        """Create a GameStorageKeys object using raw json data."""
        return cls(["game", str(data["petition_id"]), str(data["app_id"])])

    @classmethod
    def from_petition_id(cls, petition_id: int):
        """Create a GameStorageKeys object using the petition ID."""
        return cls(["game", str(petition_id)])


class GameStorage(Storage):
    """Storage class for storing GamePlaytime objects.""" 
    
    def __init__(self, storage_path: Path):
        super().__init__(storage_path, Game.from_bytes)

    def get_game(self, data: dict) -> Game:
        """Retrieve the GamePlaytime object for a specific id."""
        return self.get(GameStorageKeys.from_raw_data(data))
    
    def get_games(self, petition_id: int) -> list:
        """Retrieve the GamePlaytime objects for a specific petition_id."""
        return self.get_all_in_key(GameStorageKeys.from_petition_id(petition_id))

    def increment_game_metric(self, data: dict, value_to_add: int, last_modified_by: str):
        """Increment the metric for a specific game."""
        game = self.get_game(data)
        if not game:
            game = Game(app_id=data["app_id"], app_name=data["app_name"], metric=0)
        game.metric += value_to_add
        game.previous_modified_by = game.last_modified_by
        game.last_modified_by = last_modified_by
        self.save(GameStorageKeys.from_raw_data(data), game)

    def save_game(self, data: dict, game: Game, last_modified_by: str):
        """Save a GamePlaytime object."""
        game.last_modified_by = last_modified_by
        self.save(GameStorageKeys.from_raw_data(data), game)

    def empty_key(self, petition_id: int):
        """Empty the storage for a specific petition_id."""
        self.delete(GameStorageKeys.from_petition_id(petition_id))
