from pathlib import Path
from src.common.storage import Storage, Storageable
from src.common.storage.key import StorageKeys
from dataclasses import asdict, dataclass
import json

@dataclass
class GamePlaytime(Storageable):
    """Data model to store game playtime information."""
    app_id: int
    app_name: str

    dict = asdict

    def to_bytes(self) -> bytes:
        return json.dumps(self.dict()).encode()

    @staticmethod
    def from_bytes(data: bytes) -> "GamePlaytime":
        """Create a GamePlaytime object from bytes."""
        if not data:
            return GamePlaytime()
        return GamePlaytime(**json.loads(data.decode()))

@dataclass
class GamePlaytimeStorageKeys(StorageKeys):
    """Class to represent the keys for GamePlaytime storage."""

    @classmethod
    def from_app_id(cls, petition_id:int, app_id: int, playtime: int):
        """Create a GamePlaytimeStorageKeys object using the app id."""
        return cls(["playtime", str(petition_id), str(playtime), str(app_id)])

    @classmethod
    def from_playtime(cls, petition_id: int, playtime: int):
        """Create a GamePlaytimeStorageKeys object using the playtime."""
        return cls(["playtime", str(petition_id), str(playtime)])
    
    @classmethod
    def from_petition_id(cls, petition_id: int):
        """Create a GamePlaytimeStorageKeys object using the petition ID."""
        return cls(["playtime", str(petition_id)])


class GamePlaytimeStorage(Storage):
    """Storage class for storing GamePlaytime objects.""" 
    
    def __init__(self, storage_path: Path):
        super().__init__(storage_path, GamePlaytime.from_bytes)

    def get_game(self, petition_id: int, playtime: int, app_id: int) -> GamePlaytime:
        """Retrieve the GamePlaytime object for a specific id."""
        return self.get(GamePlaytimeStorageKeys.from_app_id(petition_id, playtime, app_id))
    
    def get_games(self, petition_id: int, playtime: int) -> list:
        """Retrieve the GamePlaytime objects for a specific petition_id and playtime."""
        return self.get_all_in_key(GamePlaytimeStorageKeys.from_playtime(petition_id, playtime))

    def get_playtimes(self, petition_id: int) -> list:
        """Retrieve the GamePlaytime objects for a specific petition_id."""
        return self.get_in_key(GamePlaytimeStorageKeys.from_petition_id(petition_id))

    def save_game_playtime(self, petition_id: int, app_id: int, app_name: str, new_playtime: int):
        """Update the average playtime for a specific game."""
        game_playtime = GamePlaytime(app_id, app_name)
        key = GamePlaytimeStorageKeys.from_app_id(petition_id, app_id, new_playtime)
        self.save(key, game_playtime)

    def get_highest_playtime_games(self, petition_id, top_n: int) -> list:
        """Retrieve the top N games with the highest playtime."""
        all_games = []
        playtimes = self.get_playtimes(petition_id)
        playtimes_int = [int(playtime) for playtime in playtimes]
        sorted_playtimes = sorted(playtimes_int, reverse=True)
        for time in sorted_playtimes:
            games = self.get_games(petition_id, time)
            game_names = [game.app_name for game in games]
            all_games.extend(game_names)
            if len(all_games) >= top_n:
                return all_games[:top_n]
        return all_games[:top_n]