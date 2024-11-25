from common.config import BaseConfig

LOGGING_LEVEL_KEY = "LOGGING_LEVEL"
NODE_ID = "NODE_ID"
PRE_AMOUNT = "PRE_AMOUNT"
CONSUMERS = "CONSUMERS"
NODE_NAME_KEY = "NODE_NAME"

class LanguageConfig(BaseConfig):
    """Class to read the filter configuration dynamically"""

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
        self.node_id = int(self.read(NODE_ID))
        self.node_name = self.read(NODE_NAME_KEY)
        self.pre_amount = int(self.read(PRE_AMOUNT))
        self.consumers = int(self.read(CONSUMERS))
