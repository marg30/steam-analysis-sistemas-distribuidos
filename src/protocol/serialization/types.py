from enum import Enum

class MessageTypes(Enum):
    GamesBatch = b'1'
    GamesEnd = b'2'
    ReviewsBatch = b'3'
    ReviewsEnd = b'4'
