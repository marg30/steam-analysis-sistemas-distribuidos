import csv

def csv_batch_generator(file_path, batch_size):
    """Read a CSV file and yield rows in batches of `batch_size`."""
    with open(file_path, mode='r') as file:
        batch = []
        for row in file:
            batch.append(row)
            if len(batch) == batch_size:
                yield batch
                batch = []
        if batch:
            yield batch
