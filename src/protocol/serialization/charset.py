from enum import Enum

class SpecialCharset(Enum):
    FIELD_SEPARATOR = ","
    RECORD_SEPARATOR = "\n"
    INCOMPLETE_RECORD = "‽"

    def blength(self):
        """Returns the byte length of the value"""
        return len(self.value.encode())
