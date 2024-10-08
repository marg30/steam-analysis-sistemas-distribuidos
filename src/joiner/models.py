"""Module to define the data classes used in the joiner"""
from enum import Enum
from dataclasses import dataclass, asdict
from typing import List
from src.common.storage.sharding import Storageable

class SpecialCharset(Enum):
    FIELD_RECORD_SEPARATOR = b'\x1e'

@dataclass
class BaseData:
    """Base class for all data classes"""
    petition_id: int
    app_id: int
    name: str

    dict = asdict

@dataclass
class End:
    """Class to represent the end of a petition"""
    petition_id: int
    processed_records: int
    type: str = "END"

    dict = asdict


@dataclass
class GameInfo(BaseData, Storageable):
    """Class to represent a game"""
    release_date: str
    genres: List[str]
    average_playtime: int

    dict = asdict

    def to_bytes(self) -> bytes:
        return SpecialCharset.FIELD_RECORD_SEPARATOR.value.join([
            str(self.petition_id).encode(),
            str(self.app_id).encode(),
            self.name.encode(),
            self.release_date.encode(),
            ','.join(self.genres).encode(),
            str(self.average_playtime).encode(),
        ])

    @staticmethod
    def from_bytes(data: bytes) -> 'GameInfo':
        fields = data.split(SpecialCharset.FIELD_RECORD_SEPARATOR.value)
        return GameInfo(
            petition_id=int(fields[0]),
            app_id=int(fields[1]),
            name=fields[2].decode(),
            release_date=fields[3].decode(),
            genres=fields[4].decode().split(','),
            average_playtime=int(fields[5].decode())
        )


@dataclass
class Review(BaseData):
    """Class to represent a review"""
    app_id: int
    name: str
    review_text: str
    score: int

    dict = asdict

class JoinedData:
    """Class to represent a GameInfo object and a Review object joined"""
    def __init__(self, game: GameInfo, review: Review):
        self.petition_id = game.petition_id
        self.app_id = game.app_id
        self.name=game.name,
        self.release_date = game.release_date
        self.genres = game.genres
        self.average_playtime = game.average_playtime
        self.review_text = review.review_text
        self.score = review.score

    def dict(self):
        """Returns the object as a dictionary"""
        return {
            'petition_id': self.petition_id,
            'app_id': self.app_id,
            'name': self.name,
            'release_date': self.release_date,
            'genres': self.genres,
            'average_playtime': self.average_playtime,
            'review_text': self.review_text,
            'score': self.score
        }
