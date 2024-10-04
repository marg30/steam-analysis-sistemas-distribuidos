from enum import Enum

class MessageTypes(Enum):
    GamesChunk = b'1'
    ReviewsChunk = b'2'
