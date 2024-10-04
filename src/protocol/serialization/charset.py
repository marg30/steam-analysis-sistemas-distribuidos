from enum import Enum

class SpecialCharset(Enum):
    FIELD_SEPARATOR = ","
    RECORD_SEPARATOR = "\n"
    INCOMPLETE_RECORD = "‽"
