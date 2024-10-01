from abc import ABC
from configparser import ConfigParser
import os

class BaseConfig(ABC):

    def __init__(self, config_fname):
        self.config = ConfigParser(os.environ)
        self.config.read(config_fname)

    def read(self, key):
        return os.getenv(key, self.config["DEFAULT"][key])