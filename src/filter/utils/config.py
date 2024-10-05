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

    def get_input_type(self, filter_name):
        """Retrieve the input type (queue or exchange) for a given filter"""
        key = f"{filter_name.upper()}_FILTER_INPUT"
        return self.read(key)
    
    def get_input_name(self, filter_name):
        """Retrieve the input name for a given filter"""
        key = f"{filter_name.upper()}_FILTER_INPUT_NAME"
        return self.read(key)

    def get_output_queues(self, filter_name):
        """Retrieve the output queues for a given filter"""
        key = f"{filter_name.upper()}_FILTER_OUTPUT_QUEUES"
        return self.read(key).split(',')

    def get_output_rules(self, filter_name, queue_index):
        """Retrieve the filtering rules for a specific output queue"""
        key = f"{filter_name.upper()}_FILTER_OUTPUT_RULES_{queue_index}"
        return self.read(key).split(',')
