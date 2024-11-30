from enum import Enum

class MessageTypes(Enum):
    GamesChunk = b'1'
    ReviewsChunk = b'2'
    End = b'3'
    Result = b'4'
    NewRequest = b'5'
    ThankYou = b'6'
    Announce = b'7'
    AnnounceAck = b'8'
    Ack = b'9'