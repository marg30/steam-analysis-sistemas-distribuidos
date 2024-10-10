"""Module containing logic to parse input data"""
from typing import Any
import csv
import sys
import logging
from src.joiner.utils.model_factory import ModelFactory, InputMessageTypes

csv.field_size_limit(sys.maxsize)

class InputMessageParser:
    """Class that parses an input message"""
    @staticmethod
    def parse(msg: bytes) -> Any:
        """Parses the input message"""
        try:
            petition_id = int.from_bytes(msg[:4], byteorder='big')
            message_type = InputMessageTypes(int.from_bytes(msg[4:5], byteorder='big'))
            if message_type == InputMessageTypes.END:
                data = [int.from_bytes(msg[5:9], byteorder='big')]
            elif message_type in [InputMessageTypes.GAME, InputMessageTypes.REVIEW]:
                data = CsvLineParser().parse_bytes(msg[5:])
            else:
                logging.info("Unhandled message type: %s", message_type)
                return None
            return ModelFactory.build(data, petition_id, message_type)
        except Exception as e:
            logging.error("Error parsing input message: %s, %s", e, msg)
            return None

class CsvLineParser:
    """Class that parses an input CSV line"""

    def parse_bytes(self, data: bytearray) -> Any:
        """Parses the CSV line"""
        try:
            msg = data.decode()
            reader = csv.reader([msg], delimiter=',', quotechar='"')
            return next(reader)
        except Exception as e:
            logging.error("Error parsing CSV line: %s, %s", e, bytearray)
            return None
