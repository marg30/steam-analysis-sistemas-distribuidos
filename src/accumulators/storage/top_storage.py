from typing import List
from pathlib import Path
from storage.game_storage import Game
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
class TopGames(Storageable):
    """Data model to store top games information."""
    games: List[Game]
    last_modified_by: str = None
    previous_modified_by: str = None
    last_top_games: List[Game] = None

    dict = asdict

    def to_bytes(self) -> bytes:
        data = {"games": [game.dict() for game in self.games]}
        return json.dumps(data).encode()

    @staticmethod
    def from_bytes(data: bytes) -> "TopGames":
        """Create a TopStorage object from bytes."""
        if not data:
            return None
        json_data = json.loads(data.decode())
        games = [Game(**game) for game in json_data["games"]]
        return TopGames(games)

@dataclass
class TopGamesKeys(StorageKeys):
    """Class to represent the keys for GamePlaytime storage."""

    @classmethod
    def from_petition_id(cls, petition_id: int):
        """Create a GameStorageKeys object using the petition ID."""
        return cls(["game", str(petition_id)])


class TopGamesStorage(Storage):
    """Storage class for storing GamePlaytime objects.""" 
    
    def __init__(self, storage_path: Path):
        super().__init__(storage_path, TopGames.from_bytes)
    
    def get_top_games(self, petition_id: int) -> list:
        """Retrieve the GamePlaytime objects for a specific petition_id."""
        return self.get(TopGamesKeys.from_petition_id(petition_id))

    def save_top_games(self, petition_id: int, top_games: TopGames, last_modified_by: str):
        """Save a GamePlaytime object."""
        top_games.previous_modified_by = top_games.last_modified_by
        top_games.last_modified_by = last_modified_by
        self.save(TopGamesKeys.from_petition_id(petition_id), top_games)

    def empty_key(self, petition_id: int):
        """Empty the storage for a specific petition_id."""
        self.delete(TopGamesKeys.from_petition_id(petition_id))