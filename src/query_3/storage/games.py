from pathlib import Path
from src.common.storage import Storage, Storageable
from src.common.storage.key import StorageKeys
from dataclasses import asdict, dataclass
import heapq
import json

@dataclass
class Game(Storageable):
    """Data model to store game playtime information."""
    app_id: int
    app_name: str
    number_reviews: int = 0

    dict = asdict

    def to_bytes(self) -> bytes:
        return json.dumps(self.dict()).encode()

    def __lt__(self, other: "Game") -> bool:
        """Defines the less-than operator based on number of reviews."""
        if not isinstance(other, Game):
            return NotImplemented
        return self.number_reviews < other.number_reviews

    @staticmethod
    def from_bytes(data: bytes) -> "Game":
        """Create a Game object from bytes."""
        if not data:
            return None
        return Game(**json.loads(data.decode()))
    
    def add_review(self) -> "Game":
        self.number_reviews += 1
        return self

@dataclass
class GameStorageKeys(StorageKeys):
    """Class to represent the keys for Game storage."""

    @classmethod
    def from_app_id(cls, petition_id:int, app_id: int):
        """Create a GameStorageKeys object using the game ID."""
        return cls(["positive_reviews", str(petition_id), str(app_id)])

    @classmethod
    def from_petition_id(cls, petition_id: int):
        """Create a GamePlaytimeStorageKeys object using the petition ID."""
        return cls(["positive_reviews", str(petition_id)])

class GameStorage(Storage):
    """Storage class for storing Game objects.""" 
    
    def __init__(self, storage_path: Path):
        super().__init__(storage_path, Game.from_bytes)

    def get_game(self, petition_id: int, app_id: int) -> Game:
        """Retrieve the Game object for a specific id."""
        return self.get(GameStorageKeys.from_app_id(petition_id, app_id))

    def get_games(self, petition_id: int) -> list:
        """Retrieve the GamePlaytime objects for a specific petition_id and playtime."""
        return self.get_in_key(GameStorageKeys.from_petition_id(petition_id))


    def save_game_review(self, petition_id: int, app_id: int, app_name: str):
        """Update the average playtime for a specific game."""
        game = self.get_game(petition_id, app_id)
        if not game:
            game = Game(app_id, app_name)
        game.add_review()
        key = GameStorageKeys.from_app_id(petition_id, app_id)
        self.save(key, game)

    def get_most_reviews_games(self, petition_id:int, top_n: int) -> list:
        """Retrieve the top N games with the most reviews."""
        top_games = []
        app_ids = self.get_games(petition_id)
        for app_id in app_ids:
            game = self.get_game(petition_id, app_id)
            if len(top_games) < top_n:
                heapq.heappush(top_games, (game.number_reviews, game))
            else:
                heapq.heappushpop(top_games, (game.number_reviews, game))
        
        return [game.app_name for _, game in sorted(top_games, key=lambda x: x[0], reverse=True)]