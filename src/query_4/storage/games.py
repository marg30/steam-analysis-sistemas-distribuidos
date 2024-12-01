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
    number_reviews: int = 0
    sent: bool = False
    last_modified_by: str = None
    previous_modified_by: str = None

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

    def add_reviews(self, reviews: int) -> "Game":
        self.number_reviews += reviews
        return self

    def remove_review(self) -> "Game":
        self.number_reviews -= 1
        return self

    def remove_reviews(self, reviews: int) -> "Game":
        self.number_reviews -= reviews
        return self

@dataclass
class GameStorageKeys(StorageKeys):
    """Class to represent the keys for Game storage."""

    @classmethod
    def from_app_id(cls, petition_id:int, app_id: int):
        """Create a GameStorageKeys object using the game ID."""
        return cls(["negative_reviews", str(petition_id), str(app_id)])

    @classmethod
    def from_petition_id(cls, petition_id: int):
        """Create a GamePlaytimeStorageKeys object using the petition ID."""
        return cls(["negative_reviews", str(petition_id)])

class GameStorage(Storage):
    """Storage class for storing Game objects.""" 
    
    def __init__(self, storage_path: Path):
        super().__init__(storage_path, Game.from_bytes)

    def get_game(self, petition_id: int, app_id: int) -> Game:
        """Retrieve the Game object for a specific id."""
        return self.get(GameStorageKeys.from_app_id(petition_id, app_id))

    def save_game(self, petition_id: int, game: Game, last_modified_by: int):
        """Save a Game object in storage."""
        key = GameStorageKeys.from_app_id(petition_id, game.app_id)
        game.previous_modified_by = game.last_modified_by
        game.last_modified_by = last_modified_by
        self.save(key, game)

    def clear(self, petition_id: int):
        """Clear all the games for a specific petition_id."""
        super().delete(GameStorageKeys.from_petition_id(petition_id))
