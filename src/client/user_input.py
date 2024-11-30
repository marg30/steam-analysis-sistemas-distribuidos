"""Util module for CSV reading"""

def csv_chunk_generator(file_path, max_chunk_size, skip_header=False):
    """Read a CSV file and yield a chunk of rows in batches
    with length less than `max_chunk_size`."""
    sequence_number = 1
    with open(file_path, mode='r') as file:
        if skip_header:
            next(file)
        batch = ""
        for row in file:
            available_len = max_chunk_size - len(batch)
            if len(row) < available_len:
                batch += row
                continue

            batch += row
            yield sequence_number, batch
            sequence_number += 1
            batch = ""
        if batch:
            yield batch
