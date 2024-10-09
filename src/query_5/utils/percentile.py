import heapq

class PercentileCalculator:
    def __init__(self, target_percentile: float):
        self.target_percentile = target_percentile
        self.max_heap = []
        self.max_heap_len = 0
        self.min_heap = []
        self.min_heap_len = 0
        self.total_elements = 0

    def new_record(self, record: int):
        """Add a new record to the calculator."""
        if not self.max_heap or record < -self.max_heap[0]:
            heapq.heappush(self.max_heap, -record)
            self.max_heap_len += 1
        else:
            heapq.heappush(self.min_heap, record)
            self.min_heap_len += 1

        self._balance_heaps()

    def _balance_heaps(self):
        """Balance the heaps."""
        total_elements = self.max_heap_len + self.min_heap_len
        max_heap_target_size = int(self.target_percentile * total_elements)
        if self.max_heap_len > max_heap_target_size:
            heapq.heappush(self.min_heap, -heapq.heappop(self.max_heap))
            self.max_heap_len -= 1
            self.min_heap_len += 1
        elif self.max_heap_len < max_heap_target_size:
            heapq.heappush(self.max_heap, -heapq.heappop(self.min_heap))
            self.max_heap_len += 1
            self.min_heap_len -= 1

    def get_percentile(self) -> int:
        """Calculate the percentile."""
        if self.total_elements % 2 == 0:
            return (-self.max_heap[0] + self.min_heap[0]) / 2
        return -self.max_heap[0]
