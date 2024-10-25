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

    def dict(self):
        """Returns the object as a dictionary"""
        return {
            'petition_id': self.petition_id,
            'app_id': self.app_id,
            'release_date': self.release_date,
            'genres': self.genres,
            'average_playtime': self.average_playtime,
            'review_text': self.review_text,
            'score': self.score
        }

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
        self.petition_id = game.petition_id
        self.app_id = game.app_id
        self.name = game.name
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
    def from_dict(cls, data: dict) -> 'GameInfoSimplified':
        """Create a GameInfoSimplified object from a dictionary."""
        return cls(
            petition_id=data['petition_id'],
            app_id=data['app_id'],
            name=data['name'],
            release_date=data['release_date'],
            average_playtime=data['average_playtime']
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
    
    @classmethod
    def from_dict(cls, data: dict) -> 'ReviewInfoSimplified':
        """Create a ReviewInfoSimplified object from a dictionary."""
        return cls(
            petition_id=data['petition_id'],
            app_id=data['app_id'],
            name=data['name'],
            review_text=data['review_text'],
            score=data['score'],
            genres=data['genres']
        )