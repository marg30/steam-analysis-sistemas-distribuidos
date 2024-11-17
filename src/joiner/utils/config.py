from src.common.config import BaseConfig

MAX_WORKERS_KEY="MAX_WORKERS"
LOGGING_LEVEL_KEY="LOGGING_LEVEL"
NODE_ID_KEY="NODE_ID"
NODE_NAME_KEY="NODE_NAME"

class JoinerConfig(BaseConfig):
    """Class to read the joiner configuration"""

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.max_workers = int(self.read(MAX_WORKERS_KEY))
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
        self.node_id = int(self.read(NODE_ID_KEY))
        self.node_name = self.read(NODE_NAME_KEY)