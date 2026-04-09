"""
Batch processing with automatic retry and progress tracking.
"""

import time
import random
from typing import Any, Callable, Iterator, List, Optional, TypeVar
from concurrent.futures import ThreadPoolExecutor, as_completed

from scripts.checkpoint import CheckpointManager

T = TypeVar('T')


class RetryableError(Exception):
    """Exception indicating a transient failure that should be retried."""
    
    def __init__(self, message: str, retry_after: Optional[int] = None):
        super().__init__(message)
        self.retry_after = retry_after


class PermanentError(Exception):
    """Exception indicating a permanent failure that should not be retried."""
    pass


class BatchProcessor:
    """
    Process items in batches with automatic retry and progress tracking.
    
    Usage:
        processor = BatchProcessor(
            task_name="api_calls",
            batch_size=50,
            retry_attempts=3
        )
        
        for result in processor.process_items(items, process_fn):
            save_result(result)
    """
    
    def __init__(
        self,
        task_name: str,
        batch_size: int = 100,
        retry_attempts: int = 3,
        retry_delay: float = 5.0,
        max_retry_delay: float = 300.0,
        exponential_base: float = 2.0,
        checkpoint_interval: int = 1,
        parallel_workers: int = 1
    ):
        """
        Initialize batch processor.
        
        Args:
            task_name: Unique name for this task
            batch_size: Number of items per batch
            retry_attempts: Max retry attempts for transient failures
            retry_delay: Initial delay between retries (seconds)
            max_retry_delay: Maximum retry delay (seconds)
            exponential_base: Exponential backoff multiplier
            checkpoint_interval: Save checkpoint every N batches
            parallel_workers: Number of parallel workers (1 = sequential)
        """
        self.task_name = task_name
        self.batch_size = batch_size
        self.retry_attempts = retry_attempts
        self.retry_delay = retry_delay
        self.max_retry_delay = max_retry_delay
        self.exponential_base = exponential_base
        self.checkpoint_interval = checkpoint_interval
        self.parallel_workers = parallel_workers
        
        self.checkpoint = CheckpointManager(task_name)
        self.stats = {
            'processed': 0,
            'succeeded': 0,
            'failed': 0,
            'retried': 0,
            'batches': 0
        }
    
    def process_items(
        self,
        items: List[Any],
        process_fn: Callable[[Any], T],
        id_fn: Optional[Callable[[Any], str]] = None
    ) -> Iterator[T]:
        """
        Process all items, yielding successful results.
        
        Args:
            items: Items to process
            process_fn: Function to process each item
            id_fn: Function to extract item ID (default: str(item))
            
        Yields:
            Successful results
        """
        if id_fn is None:
            id_fn = lambda x: str(x)
        
        # Filter out already completed items
        remaining = self.checkpoint.get_remaining(
            [{'id': id_fn(item), 'item': item} for item in items],
            id_key='id'
        )
        remaining_items = [r['item'] for r in remaining]
        
        print(f"Processing {len(remaining_items)}/{len(items)} items "
              f"({len(items) - len(remaining_items)} already completed)")
        
        # Process in batches
        batches = self._chunk(remaining_items, self.batch_size)
        
        for batch_num, batch in enumerate(batches, 1):
            results = self._process_batch(batch, process_fn, id_fn, batch_num)
            
            for result in results:
                if result['success']:
                    self.stats['succeeded'] += 1
                    yield result['data']
                else:
                    self.stats['failed'] += 1
            
            self.stats['batches'] += 1
            
            # Save checkpoint periodically
            if batch_num % self.checkpoint_interval == 0:
                print(f"Batch {batch_num}: {self.stats['succeeded']} succeeded, "
                      f"{self.stats['failed']} failed")
    
    def _process_batch(
        self,
        batch: List[Any],
        process_fn: Callable[[Any], T],
        id_fn: Callable[[Any], str],
        batch_num: int
    ) -> List[dict]:
        """Process a single batch with retry logic."""
        results = []
        
        for item in batch:
            item_id = id_fn(item)
            result = self._process_with_retry(item, process_fn, item_id)
            results.append(result)
            self.stats['processed'] += 1
        
        return results
    
    def _process_with_retry(
        self,
        item: Any,
        process_fn: Callable[[Any], T],
        item_id: str
    ) -> dict:
        """Process single item with retry logic."""
        last_error = None
        
        for attempt in range(self.retry_attempts):
            try:
                result = process_fn(item)
                self.checkpoint.mark_complete(item_id, result)
                return {'success': True, 'id': item_id, 'data': result}
                
            except RetryableError as e:
                last_error = e
                self.stats['retried'] += 1
                
                if attempt < self.retry_attempts - 1:
                    delay = self._calculate_delay(attempt, e.retry_after)
                    print(f"Retry {attempt + 1}/{self.retry_attempts} for {item_id} "
                          f"after {delay:.1f}s: {e}")
                    time.sleep(delay)
                    
            except PermanentError as e:
                last_error = e
                break  # Don't retry permanent errors
                
            except Exception as e:
                # Unknown error - treat as permanent
                last_error = e
                print(f"Unexpected error processing {item_id}: {e}")
                break
        
        # All retries exhausted or permanent error
        error_msg = str(last_error) if last_error else "Unknown error"
        self.checkpoint.mark_failed(item_id, error_msg)
        return {'success': False, 'id': item_id, 'error': error_msg}
    
    def _calculate_delay(self, attempt: int, retry_after: Optional[int]) -> float:
        """Calculate retry delay with exponential backoff and jitter."""
        if retry_after is not None:
            return retry_after
        
        delay = self.retry_delay * (self.exponential_base ** attempt)
        delay = min(delay, self.max_retry_delay)
        
        # Add jitter (±25%)
        jitter = delay * 0.25 * (2 * random.random() - 1)
        return delay + jitter
    
    def _chunk(self, items: List[Any], size: int) -> Iterator[List[Any]]:
        """Split items into chunks."""
        for i in range(0, len(items), size):
            yield items[i:i + size]
    
    def get_stats(self) -> dict:
        """Get processing statistics."""
        checkpoint_stats = self.checkpoint.get_stats()
        return {
            **checkpoint_stats,
            **self.stats,
            'batch_size': self.batch_size,
            'retry_attempts': self.retry_attempts
        }
    
    def reset(self):
        """Reset checkpoint and statistics."""
        self.checkpoint.reset()
        self.stats = {
            'processed': 0,
            'succeeded': 0,
            'failed': 0,
            'retried': 0,
            'batches': 0
        }


class ParallelBatchProcessor(BatchProcessor):
    """Batch processor with parallel execution support."""
    
    def __init__(self, *args, parallel_workers: int = 4, **kwargs):
        super().__init__(*args, **kwargs)
        self.parallel_workers = parallel_workers
    
    def _process_batch(
        self,
        batch: List[Any],
        process_fn: Callable[[Any], T],
        id_fn: Callable[[Any], str],
        batch_num: int
    ) -> List[dict]:
        """Process batch in parallel."""
        results = []
        
        with ThreadPoolExecutor(max_workers=self.parallel_workers) as executor:
            futures = {
                executor.submit(
                    self._process_with_retry, item, process_fn, id_fn(item)
                ): item
                for item in batch
            }
            
            for future in as_completed(futures):
                result = future.result()
                results.append(result)
        
        return results


# Convenience functions

def process_with_retry(
    items: List[Any],
    process_fn: Callable[[Any], T],
    task_name: str = "default",
    **kwargs
) -> Iterator[T]:
    """
    Convenience function for simple batch processing.
    
    Usage:
        for result in process_with_retry(urls, fetch_url, task_name="crawl"):
            print(result)
    """
    processor = BatchProcessor(task_name, **kwargs)
    yield from processor.process_items(items, process_fn)
