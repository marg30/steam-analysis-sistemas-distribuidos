from common.config import BaseConfig

LOGGING_LEVEL_KEY = "LOGGING_LEVEL"
NODES_TO_CHECK_KEY = "NODES_TO_CHECK"
NODE_ID_KEY = "NODE_ID"
TIME_BETWEEN_STATUS_KEY = "TIME_BETWEEN_STATUS"
NODE_NAME_KEY = "NODE_NAME"
CONSENSUS_TIMEOUT_KEY = "CONSENSUS_TIMEOUT"
RECOVERY_COOLDOWN_KEY = "RECOVERY_COOLDOWN"

class SupervisorConfig(BaseConfig):

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
        self.nodes_to_check = self.read(NODES_TO_CHECK_KEY).split(",")
        self.node_id = int(self.read(NODE_ID_KEY))
        self.time_between_status = int(self.read(TIME_BETWEEN_STATUS_KEY))
        self.consensus_timeout = int(self.read(CONSENSUS_TIMEOUT_KEY))
        self.node_name = self.read(NODE_NAME_KEY)
        self.recovery_cooldown = int(self.read(RECOVERY_COOLDOWN_KEY))
