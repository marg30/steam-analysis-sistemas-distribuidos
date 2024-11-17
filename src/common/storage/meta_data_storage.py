import json
import os
import logging
from dataclasses import asdict, dataclass, field
from pathlib import Path
from atomicwrites import atomic_write
try:
    from common.storage.sharding import Storageable
except ImportError as e:
    from src.common.storage.sharding import Storageable
import math



@dataclass
class MetaDataForPetition(Storageable):
    """Data model to store meta data information for a petition."""
    processed: int = 0
    ends_received: int = 0
    to_process: int = math.inf
    to_forward: dict = field(default_factory=dict)

    dict = asdict

    def to_bytes(self) -> bytes:
        return json.dumps(self.dict()).encode()

    @staticmethod
    def from_bytes(data: bytes) -> "MetaDataForPetition":
        """Create a MetaData object from bytes."""
        if not data:
            return MetaDataForPetition()  # Return default MetaData if no data
        return MetaDataForPetition(**json.loads(data.decode()))
    
@dataclass
class MetaData(Storageable):
    """Data model to store meta data information."""
    petitions: dict = field(default_factory=dict)

    dict = asdict

    def to_bytes(self) -> bytes:
        """Serialize the petitions dictionary to bytes."""
        serialized = {k: v.dict() for k, v in self.petitions.items()}
        return json.dumps(serialized).encode()

    @staticmethod
    def from_bytes(data: bytes) -> "MetaData":
        """Create a MetaData object from bytes."""
        if not data:
            return MetaData()
        petitions_data = json.loads(data.decode())
        petitions = {
            k: MetaDataForPetition(**v) for k, v in petitions_data.items()
        }
        return MetaData(petitions=petitions)

class MetaDataStorage:
    """Object to store and retrieve MetaData data"""

    def __init__(self, storage_path: Path):
        self.storage_file = storage_path / "meta_data_file"
        self.meta_data = self._load_all()

    def _load_all(self) -> MetaData:
        """Load metadata from the storage file."""
        if not self.storage_file.exists() or self.storage_file.stat().st_size == 0:
            logging.info("Storage file not found or empty. Creating a new MetaData instance.")
            return MetaData()
        try:
            with open(self.storage_file, "rb") as f:
                return MetaData.from_bytes(f.read())
        except (json.JSONDecodeError, IOError) as e:
            logging.error(f"Failed to load metadata: {e}")
            return MetaData()

    def _save_all(self):
        """Save metadata to the storage file."""
        os.makedirs(self.storage_file.parent, exist_ok=True)
        with open(self.storage_file, "wb") as f:
            f.write(self.meta_data.to_bytes())

    def get_meta_data_for_petition(self, petition_id: int) -> MetaDataForPetition:
        """Retrieve or create metadata for a given petition ID."""
        return self.meta_data.petitions.setdefault(petition_id, MetaDataForPetition())

    def update_meta_data(self, petition_id: int, **kwargs):
        """Update specific fields of metadata for a petition."""
        meta = self.get_meta_data_for_petition(petition_id)
        for key, value in kwargs.items():
            if hasattr(meta, key):
                setattr(meta, key, value)
        self._save_all()
        logging.debug(f"Updated metadata for petition {petition_id}: {meta.dict()}")

    def increase_to_forward(self, petition_id: int, key: str):
        """Increment the count for a specific key in the to_forward dictionary."""
        meta_data = self.get_meta_data_for_petition(petition_id)
        meta_data.to_forward[key] = meta_data.to_forward.get(key, 0) + 1
        self.update_meta_data(petition_id, to_forward=meta_data.to_forward)

    def increase_ends_received(self, petition_id: int):
        """Increment the ends_received count for a specific petition ID."""
        meta_data = self.get_meta_data_for_petition(petition_id)
        self.update_meta_data(petition_id, ends_received=meta_data.ends_received + 1)

    def increase_to_process(self, petition_id: int, to_process: int):
        """Increment the to_process count for a specific petition ID."""
        meta_data = self.get_meta_data_for_petition(petition_id)
        if meta_data.to_process == math.inf:
            self.update_meta_data(petition_id, to_process=to_process)
        else:
            self.update_meta_data(petition_id, to_process=meta_data.to_process + to_process)  

    def increase_processed(self, petition_id: int):
        """Increment the processed count for a specific petition ID."""
        meta_data = self.get_meta_data_for_petition(petition_id)
        self.update_meta_data(petition_id, processed=meta_data.processed + 1)


    def clear_petition(self, petition_id: int):
        """Remove metadata for a specific petition ID."""
        if petition_id in self.meta_data.petitions:
            del self.meta_data.petitions[petition_id]
            self._save_all()
            logging.info(f"Cleared metadata for petition {petition_id}")
