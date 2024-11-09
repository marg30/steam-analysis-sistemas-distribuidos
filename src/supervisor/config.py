from common.config import BaseConfig

LOGGING_LEVEL_KEY = "LOGGING_LEVEL"
NODES_TO_CHECK_KEY = "NODES_TO_CHECK"


class SupervisorConfig(BaseConfig):

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
        self.nodes_to_check = self.read(NODES_TO_CHECK_KEY).split(",")
