from protocol.serialization.charset import SpecialCharset

def csv_chunk_generator(file_path, max_chunk_size):
    """Read a CSV file and yield a chunk of rows in batches
    with length less than `max_chunk_size`."""
    with open(file_path, mode='r') as file:
        batch = ""
        for row in file:
            available_len = max_chunk_size - len(batch)
            if len(row) < available_len:
                batch += row
                continue

            batch += row[:available_len]
            batch += SpecialCharset.INCOMPLETE_RECORD.value
            yield batch
            batch = row[available_len:]
        if batch:
            yield batch
