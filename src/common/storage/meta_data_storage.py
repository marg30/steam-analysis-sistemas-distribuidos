import json
import os
import logging
from dataclasses import asdict, dataclass, field
from pathlib import Path
try:
    from common.storage.sharding import Storageable
except ImportError as e:
    from src.common.storage.sharding import Storageable
import math



@dataclass
class MetaData(Storageable):
    """Data model to store game playtime debugrmation."""
    processed: int = 0
    ends_received: int = 0
    to_process: int = math.inf
    to_forward: dict = field(default_factory=dict)

    dict = asdict

    def to_bytes(self) -> bytes:
        return json.dumps(self.dict()).encode()

    @staticmethod
    def from_bytes(data: bytes) -> "MetaData":
        """Create a MetaData object from bytes."""
        if not data:
            return MetaData()  # Return default MetaData if no data
        return MetaData(**json.loads(data.decode()))

class MetaDataStorage:
    """Object to store and retrieve MetaData data"""

    def __init__(self, storage_path: Path):
        self.storage_path = storage_path

    def increase_ends_received(self, petition_id: int):
        meta_data = self.load_from_file(petition_id)
        meta_data.ends_received += 1
        self.save_to_file(petition_id, meta_data)
        logging.debug(f"Updating ends in meta data for petition id {petition_id}, {meta_data.dict()}")

    def increase_processed(self, petition_id: int):
        meta_data = self.load_from_file(petition_id)
        meta_data.processed += 1
        self.save_to_file(petition_id, meta_data)
        logging.debug(f"Updating processed in meta data for petition id {petition_id}, {meta_data.dict()}")


    def increase_to_process(self, petition_id: int, to_process: int):
        meta_data = self.load_from_file(petition_id)
        if meta_data.to_process == math.inf:
            meta_data.to_process = 0
        meta_data.to_process += to_process
        self.save_to_file(petition_id, meta_data)
        logging.debug(f"Updating to process in meta data for petition id {petition_id}, {meta_data.dict()}")

    def increase_to_forward(self, petition_id: int, key:str):
        meta_data = self.load_from_file(petition_id)
        processed = meta_data.to_forward.get(key, 0) + 1
        meta_data.to_forward[key] = processed
        self.save_to_file(petition_id, meta_data)
        logging.debug(f"Updating to forward in meta data for petition id {petition_id}, {meta_data.dict()}")

    def load_from_file(self, petition_id: int) -> "MetaData":
        """Load MetaData from a file specific to a petition ID."""
        file_path = os.path.join(self.storage_path, f"{petition_id}.json")
        if not os.path.exists(file_path):
            logging.debug(f"Creating new MetaData for petition id {petition_id}")
            return MetaData()  # Return default MetaData if file doesn't exist

        with open(file_path, "rb") as f:
            data = f.read()
            return MetaData.from_bytes(data)

    def save_to_file(self, petition_id: int, meta_data: MetaData):
        """Save MetaData to a file specific to a petition ID."""
        os.makedirs(self.storage_path, exist_ok=True)
        file_path = os.path.join(self.storage_path, f"{petition_id}.json")
        
        with open(file_path, "wb") as f:
            f.write(meta_data.to_bytes())

    def clear(self, petition_id: int):
        """Clears filter state data"""
        file_path = os.path.join(self.storage_path, f"{petition_id}.json")
        if os.path.exists(file_path):
            os.remove(file_path)
