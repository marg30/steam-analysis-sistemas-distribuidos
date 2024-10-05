"""Module to define the data classes used in the joiner"""
from dataclasses import dataclass
from typing import List

FIELD_RECORD_SEPARATOR = b'\x1e'
LABELS_SEPARATOR = b'\x1f'
DATASET_SEPARATOR = b'\x1d'

@dataclass
class BaseData:
    """Base class for all data classes"""
    petition_id: int
    app_id: int
    name: str

    def as_bytes(self) -> bytes:
        """Returns the object as a byte array"""
        fields = [
            str(self.petition_id).encode(),
            str(self.app_id).encode(),
            self.name.encode()
        ]
        msg = bytearray()
        for f in fields:
            msg += f + FIELD_RECORD_SEPARATOR
        return bytes(msg[:-1])

    @classmethod
    def from_bytes(cls, data: bytes):
        """Creates a BaseData object from a byte array"""
        fields = data.split(FIELD_RECORD_SEPARATOR)
        return cls(
            petition_id=int(fields[0]),
            app_id=int(fields[1]),
            name=fields[2].decode()
        )

@dataclass
class End:
    """Class to represent the end of a petition"""
    petition_id: int

    def as_bytes(self) -> bytes:
        """Returns the object as a byte array"""
        return str(self.petition_id).encode()

    @classmethod
    def from_bytes(cls, data: bytes):
        """Creates a GameEnd object from a byte array"""
        return cls(petition_id=int(data))

@dataclass
class GameInfo(BaseData):
    """Class to represent a game"""
    release_date: str
    genres: List[str]
    average_playtime: int
    platforms: List[str]

    def as_bytes(self):
        msg = super().as_bytes() + FIELD_RECORD_SEPARATOR
        genres = bytearray()
        for g in self.genres:
            genres += g.encode() + LABELS_SEPARATOR
        platforms = bytearray()
        for p in self.platforms:
            platforms += p.encode() + LABELS_SEPARATOR
        fields = [
            self.release_date.encode(),
            bytes(genres[:-1]),
            str(self.average_playtime).encode(),
            bytes(platforms[:-1])
        ]
        for f in fields:
            msg += f + FIELD_RECORD_SEPARATOR
        return bytes(msg[:-1])

    @classmethod
    def from_bytes(cls, data: bytes):
        fields = data.split(FIELD_RECORD_SEPARATOR)
        genres = [g.decode() for g in fields[4].split(LABELS_SEPARATOR)]
        platforms = [p.decode() for p in fields[6].split(LABELS_SEPARATOR)]
        return cls(
            petition_id=int(fields[0]),
            app_id=int(fields[1]),
            name=fields[2].decode(),
            release_date=fields[3].decode(),
            genres=genres,
            average_playtime=int(fields[5]),
            platforms=platforms
        )

@dataclass
class Review(BaseData):
    """Class to represent a review"""
    app_id: int
    name: str
    review_text: str
    score: int

    def as_bytes(self):
        msg = super().as_bytes() + FIELD_RECORD_SEPARATOR
        fields = [
            self.review_text.encode(),
            str(self.score).encode()
        ]
        for f in fields:
            msg += f + FIELD_RECORD_SEPARATOR
        return bytes(msg[:-1])

    @classmethod
    def from_bytes(cls, data: bytes):
        fields = data.split(FIELD_RECORD_SEPARATOR)
        return cls(
            petition_id=int(fields[0]),
            app_id=int(fields[1]),
            name=fields[2].decode(),
            review_text=fields[3].decode(),
            score=int(fields[4])
        )

class JoinedData:
    """Class to represent a GameInfo object and a Review object joined"""
    def __init__(self, game: GameInfo, review: Review):
        self.game = game
        self.review = review

    def __str__(self) -> str:
        return f"{self.game.name} - {self.review.score}"

    def as_bytes(self) -> bytes:
        """Returns the object as a byte array"""
        return self.game.as_bytes() + DATASET_SEPARATOR + self.review.as_bytes()

    @classmethod
    def from_bytes(cls, data: bytes) -> 'JoinedData':
        """Creates a JoinedData object from a byte array"""
        fields = data.split(DATASET_SEPARATOR)
        game = GameInfo.from_bytes(fields[0])
        review = Review.from_bytes(fields[1])
        return cls(game, review)
