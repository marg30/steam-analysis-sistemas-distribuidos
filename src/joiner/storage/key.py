"""Module that contains the StorageKey class"""
from dataclasses import dataclass
from src.joiner.models import GameInfo, Review

@dataclass
class StorageKey:
    """Class to represent a key to be used in the storage"""
    petition_id: int
    app_id: int

    @classmethod
    def from_game(cls, game: GameInfo):
        """Creates a StorageKey from a GameInfo object"""
        return cls(petition_id=game.petition_id, app_id=game.app_id)

    @classmethod
    def from_review(cls, review: Review):
        """Creates a StorageKey from a Review object"""
        return cls(petition_id=review.petition_id, app_id=review.app_id)

    @property
    def main_key(self):
        """Returns the main key of the StorageKey"""
        return str(self.petition_id)

    @property
    def secondary_key(self):
        """Returns the secondary key of the StorageKey"""
        return str(self.app_id)
