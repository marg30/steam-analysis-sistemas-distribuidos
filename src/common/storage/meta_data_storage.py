import json
from enum import Enum
import os
import logging
from dataclasses import asdict, dataclass, field
from pathlib import Path
try:
    from common.storage.sharding import Storageable
except ImportError as e:
    from src.common.storage.sharding import Storageable
import math

class ProcessState(int, Enum):
    """Enum to represent the state of a petition."""
    NOT_STARTED = 0
    METADATA_STORED = 1
    RESULTS_STORED = 2
    FINISHED = 3

    def __eq__(self, other):
        if isinstance(other, int):
            return self.value == other
        if not isinstance(other, ProcessState):
            return False
        return self.value == other.value


@dataclass
class MetaDataForPetition(Storageable):
    """Data model to store meta data information for a petition."""
    processed: int = 0
    ends_received: int = 0
    to_process: int = math.inf
    to_forward: dict = field(default_factory=dict)
    msg_statuses: dict = field(default_factory=dict)
    adhoc_statuses: dict = field(default_factory=dict)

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
    to_clear: list = field(default_factory=list)

    dict = asdict

    def to_bytes(self) -> bytes:
        """Serialize the petitions dictionary to bytes."""
        serialized = {
            "petitions": {k: v.dict() for k, v in self.petitions.items()},
            "to_clear": self.to_clear,
        }
        return json.dumps(serialized).encode()

    @staticmethod
    def from_bytes(data: bytes) -> "MetaData":
        """Create a MetaData object from bytes."""
        if not data:
            return MetaData()
        petitions_data = json.loads(data.decode())
        petitions = {
            k: MetaDataForPetition(**v) for k, v in petitions_data["petitions"].items()
        }
        return MetaData(petitions=petitions, to_clear=petitions_data["to_clear"])

class MetaDataStorage:
    """Object to store and retrieve MetaData data"""

    def __init__(self, storage_path: Path):
        self.storage_file = storage_path / "meta_data_file"
        self.tmp_storage_file = storage_path / "meta_data_file.tmp"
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
        with open(self.tmp_storage_file, "wb") as f:
            f.write(self.meta_data.to_bytes())
        os.replace(self.tmp_storage_file, self.storage_file)

    def get_meta_data_for_petition(self, petition_id: str) -> MetaDataForPetition:
        """Retrieve or create metadata for a given petition ID."""
        try:
            return self.meta_data.petitions[petition_id]
        except KeyError:
            logging.info(f"Metadata not found for petition {petition_id}. Creating new metadata.")
            return self.meta_data.petitions.setdefault(petition_id, MetaDataForPetition())

    def get_petitions_to_clear(self) -> list:
        """Retrieve the list of petitions to clear."""
        return self.meta_data.to_clear

    def update_meta_data(self, petition_id: int, **kwargs):
        """Update specific fields of metadata for a petition."""
        meta = self.get_meta_data_for_petition(petition_id)
        for field, increment in kwargs.items():
            if hasattr(meta, field):
                current_value = getattr(meta, field)
                logging.info(f"Metadata for petition {petition_id} - {field}: current value: {current_value} - increment: {increment}")
                # Handle increments for dicts separately
                if isinstance(current_value, dict) and isinstance(increment, dict):
                    for key, value in increment.items():
                        current_value[key] = current_value.get(key, 0) + value
                else:
                    if current_value == math.inf:
                        setattr(meta, field, increment)
                    else:
                        setattr(meta, field, current_value + increment)
        logging.debug(f"Updated metadata for petition {petition_id}: {meta.dict()}")

    def increase_to_forward(self, petition_id: int, key: str):
        """Increment the count for a specific key in the to_forward dictionary."""
        self.update_meta_data(petition_id, to_forward={ key: 1 })

    def update_with_end_information(self, petition_id: int, to_process: int, ends_received: int = 1):
        """Update metadata with end information for a specific petition ID."""
        self.update_meta_data(petition_id, to_process=to_process, ends_received=ends_received)

    def increase_processed(self, petition_id: int):
        """Increment the processed count for a specific petition ID."""
        self.update_meta_data(petition_id, processed=1)

    def decrease_processed(self, petition_id: int):
        """Decrement the processed count for a specific petition ID."""
        self.update_meta_data(petition_id, processed=-1)

    def clear_petition(self, petition_id: int):
        """Remove metadata for a specific petition ID."""
        if petition_id in self.meta_data.petitions:
            del self.meta_data.petitions[petition_id]
            logging.info(f"Cleared metadata for petition {petition_id}")

    def add_to_clear(self, petition_id: int):
        """Add a petition ID to the list of petitions to clear."""
        self.meta_data.to_clear.append(petition_id)
        logging.info(f"Added petition {petition_id} to the list of petitions to clear")

    def rm_from_clear(self, petition_id: int):
        """Remove a petition ID from the list of petitions to clear."""
        if petition_id in self.meta_data.to_clear:
            self.meta_data.to_clear.remove(petition_id)
            logging.info(f"Removed petition {petition_id} from the list of petitions to clear")

    def store(self):
        """Store metadata to the storage file."""
        self._save_all()
        logging.info("Stored metadata to file")

    def update_status(self, petition_id, sequence, status):
        petition_md = self.get_meta_data_for_petition(petition_id)
        petition_md.msg_statuses[sequence] = status

    def update_adhoc_status(self, petition_id, statuses):
        petition_md = self.get_meta_data_for_petition(petition_id)
        for key, status in statuses.items():
            if isinstance(status, dict):
                updated_status = petition_md.adhoc_statuses.get(key, {})
                updated_status.update(status)
                petition_md.adhoc_statuses[key] = updated_status
            else:
                petition_md.adhoc_statuses[key] = status

    def get_status(self, petition_id, sequence):
        try:
            return self.get_meta_data_for_petition(petition_id).msg_statuses[sequence]
        except KeyError:
            logging.info(f"Status not found for petition {petition_id} and sequence {sequence}")
            return ProcessState.NOT_STARTED

    def get_adhoc_status(self, petition_id, key, default=None, raise_on_key_error=False):
        if raise_on_key_error:
            return self.get_meta_data_for_petition(petition_id).adhoc_statuses[key]
        return self.get_meta_data_for_petition(petition_id).adhoc_statuses.get(key, default)
