import heapq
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

    dict = asdict

    def to_bytes(self) -> bytes:
        return json.dumps(self.dict()).encode()

    @staticmethod
    def from_bytes(data: bytes) -> "Game":
        """Create a GamePlaytime object from bytes."""
        if not data:
            return Game()
        return Game(**json.loads(data.decode()))

    def __lt__(self, other):
        return self.metric < other.metric

@dataclass
class GameStorageKeys(StorageKeys):
    """Class to represent the keys for GamePlaytime storage."""

    @classmethod
    def from_raw_data(cls, petition_id: int, data: dict):
        """Create a GameStorageKeys object using raw json data."""
        return cls(["game", str(petition_id), str(data["app_id"])])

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

    def save_game_data(self, petition_id: int, data: dict):
        """Save the game playtime metric."""
        game = Game(**data)
        self.save(GameStorageKeys.from_raw_data(petition_id, data), game)

    def get_most_reviews_games(self, petition_id:int, top_n: int) -> list:
        """Retrieve the top N games with the most reviews."""
        top_games = []
        for game in self.get_games(petition_id):
            if len(top_games) < top_n:
                heapq.heappush(top_games, (game.metric, game))
            else:
                heapq.heappushpop(top_games, (game.metric, game))
        
        return [game for _, game in sorted(top_games, key=lambda x: x[0], reverse=True)]

    def clear(self, petition_id):
        super().delete(GameStorageKeys.from_petition_id(petition_id))