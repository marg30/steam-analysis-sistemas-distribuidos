from common.config import BaseConfig
from pathlib import Path

CLIENT_ID_KEY = "CLIENT_ID"
SERVER_IP_KEY = "SERVER_IP"
SERVER_PORT_KEY = "SERVER_PORT"
LOGGING_LEVEL_KEY = "LOGGING_LEVEL"
DATA_DIR_PATH_KEY = "DATA_DIR_PATH"
GAMES_FNAME_KEY = "GAMES_FNAME"
REVIEWS_FNAME_KEY = "REVIEWS_FNAME"
GAMES_BATCH_SIZE_KEY = "GAMES_BATCH_SIZE"
REVIEWS_BATCH_SIZE_KEY = "REVIEWS_BATCH_SIZE"
SEND_TWICE_KEY = "SEND_TWICE"

class ClientConfig(BaseConfig):

    def __init__(self, config_fname):
        super().__init__(config_fname)
        self.id = self.read(CLIENT_ID_KEY)
        self.server_ip = self.read(SERVER_IP_KEY)
        self.server_port = int(self.read(SERVER_PORT_KEY))
        self.logging_level = self.read(LOGGING_LEVEL_KEY)
        self.data_path = Path(self.read(DATA_DIR_PATH_KEY))
        self.games_path = self.data_path / self.read(GAMES_FNAME_KEY)
        self.reviews_path = self.data_path / self.read(REVIEWS_FNAME_KEY)
        self.games_batch_size = int(self.read(GAMES_BATCH_SIZE_KEY))
        self.reviews_batch_size = int(self.read(REVIEWS_BATCH_SIZE_KEY))
        self.send_twice = self.read_boolean(SEND_TWICE_KEY, fail_on_missing=False)
