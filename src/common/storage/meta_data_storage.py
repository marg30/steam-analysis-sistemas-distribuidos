import json
import logging
import os

from pathlib import Path

class MetaData:

    def __init__(self, file_path, state):
        self.file_path: Path = file_path
        self.state: dict = state

    @classmethod
    def from_path(cls, file_path: Path):
        if not file_path.exists() or file_path.stat().st_size ==0:
            logging.info(f"[{cls.__name__}] Storage file not found or empty. Creating a new MetaData instance.")
            return MetaData(file_path, {})
        with open(file_path) as f:
            return MetaData(file_path, json.load(f))

    def __store(self):
        os.makedirs(self.file_path.parent, exist_ok=True)
        tmp_fname = f"{self.file_path}.tmp"
        with open(tmp_fname, "w") as f:
            json.dump(self.state, f)
        os.replace(tmp_fname, self.file_path)
    
    def __enter__(self):
        return self.state

    def __exit__(self, exc_type, exc_value, traceback):
        if exc_type is None:
            self.__store()

class MetaDataStorage:
    """Object to store and retrieve MetaData data"""

    def __init__(self, base_storage_path: Path = Path("/meta_data")):
        self.base_storage_path = base_storage_path
        self.loaded_meta_datas = {}

    def __load(self, petition_id):
        metadata_path = self.base_storage_path / str(petition_id)
        self.loaded_meta_datas[petition_id] = MetaData.from_path(metadata_path)

    def get(self, petition_id) -> MetaData:
        if not petition_id in self.loaded_meta_datas:
            self.__load(petition_id)
        return self.loaded_meta_datas[petition_id]
