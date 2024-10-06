from common.config import BaseConfig
LOGGING_LEVEL_KEY="LOGGING_LEVEL"

class FilterConfig(BaseConfig):
    """Class to read the filter configuration dynamically"""

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.logging_level = self.read(LOGGING_LEVEL_KEY)

    def get_filter_count(self, filter_name):
        """Retrieve the number of processes for a given filter"""
        key = f"{filter_name.upper()}_FILTER_COUNT"
        return int(self.read(key))
