"""Module containing logic to parse input data"""
from typing import Any
import csv
import logging

class CsvLineParser:
    """Class that parses an input CSV line"""

    def parse_bytes(self, bytearray: bytearray) -> Any:
        """Parses the CSV line"""
        try:
            msg = bytearray.decode()
            reader = csv.reader([msg], delimiter=',', quotechar='"')
            return self._handle_data(next(reader))
        except Exception as e:
            with open('/test/error_bytes','wb') as f:
                f.write(bytearray)
            raise ValueError("JAJAAJAJ")
            logging.error("Error parsing CSV line: %s, %s", e, bytearray)
            return None

    def _handle_data(self, data: list) -> dict:
        logging.debug("Parsing data: %s", data)
        print(data)
