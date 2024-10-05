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
    
@dataclass
class GameInfoSimplified(BaseData):
    """Message from the Genre Filter to the Year Filter."""
    release_date: str
    average_playtime: int

    def as_bytes(self) -> bytes:
        """Serialize the message into bytes."""
        base = super().as_bytes() + FIELD_RECORD_SEPARATOR
        fields = [
            self.release_date.encode(),
            str(self.average_playtime).encode()
        ]
        msg = bytearray(base)
        for f in fields:
            msg += f + FIELD_RECORD_SEPARATOR
        return bytes(msg[:-1])

    @classmethod
    def from_bytes(cls, data: bytes):
        """Deserialize bytes into a GenreToYearMessage object."""
        fields = data.split(FIELD_RECORD_SEPARATOR)
        base_data = BaseData.from_bytes(data)
        return cls(
            petition_id=base_data.petition_id,
            app_id=base_data.app_id,
            name=base_data.name,
            release_date=fields[3].decode(),
            average_playtime=int(fields[4])
        )
    
    @classmethod
    def from_game(cls, game: GameInfo) -> 'GameInfoSimplified':
        """Create a GameInfoSimplified object from a GameInfo object."""
        return cls(
            petition_id=game.petition_id,
            app_id=game.app_id,
            name=game.name,
            release_date=game.release_date,
            average_playtime=game.average_playtime
        )
    
@dataclass
class ReviewInfoSimplified(BaseData):
    """Message from the Genre Filter to the Sentiment Analysis Filter."""
    review_text: str
    genres: List[str]
    score: int

    def as_bytes(self) -> bytes:
        """Serialize the message into bytes."""
        msg = super().as_bytes() + FIELD_RECORD_SEPARATOR
        genres = bytearray()
        for g in self.genres:
            genres += g.encode() + LABELS_SEPARATOR
        fields = [
            self.review_text.encode(),
            bytes(genres[:-1]),
            str(self.score).encode()
        ]
        for f in fields:
            msg += f + FIELD_RECORD_SEPARATOR
        return bytes(msg[:-1])

    @classmethod
    def from_bytes(cls, data: bytes):
        """Deserialize bytes into a GenreToSentimentMessage object."""
        fields = data.split(FIELD_RECORD_SEPARATOR)
        genres = [g.decode() for g in fields[4].split(LABELS_SEPARATOR)]
        base_data = BaseData.from_bytes(data)
        return cls(
            petition_id=base_data.petition_id,
            app_id=base_data.app_id,
            name=base_data.name,
            review_text=fields[3].decode(),
            genres=genres,
            score=int(fields[5])
        )
    
    @classmethod
    def from_review(cls, review: Review, genres: List[str]) -> 'ReviewInfoSimplified':
        """Create a ReviewInfoSimplified object from a Review object."""
        return cls(
            petition_id=review.petition_id,
            app_id=review.app_id,
            name=review.name,
            review_text=review.review_text,
            genres=genres,
            score=review.score
        )