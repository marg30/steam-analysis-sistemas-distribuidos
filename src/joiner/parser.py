"""Module containing logic to parse input data"""
from typing import Any
import csv
import logging
from src.joiner.utils.model_factory import ModelFactory

class InputMessageParser:
    """Class that parses an input message"""
    @staticmethod
    def parse(msg: bytes) -> Any:
        """Parses the input message"""
        try:
            petition_id = int.from_bytes(msg[:4], byteorder='big')
            data = CsvLineParser().parse_bytes(msg[4:])
            return ModelFactory.build(data, petition_id)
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
