"""
High-level task execution framework with progress reporting.
"""

import time
import json
from typing import Any, Callable, Dict, List, Optional, Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta

from scripts.checkpoint import CheckpointManager
from scripts.batch_processor import BatchProcessor, RetryableError


@dataclass
class TaskConfig:
    """Configuration for task execution."""
    task_name: str
    batch_size: int = 100
    checkpoint_interval: int = 1
    report_interval: int = 60  # seconds
    max_retries: int = 3
    retry_delay: float = 5.0
    parallel_workers: int = 1
    save_results: bool = True
    results_file: Optional[str] = None


@dataclass  
class ProgressReport:
    """Progress report data structure."""
    task_name: str
    total_items: int
    completed_items: int
    failed_items: int
    percentage: float
    elapsed_time: timedelta
    estimated_remaining: Optional[timedelta]
    items_per_second: float
    current_batch: int
    total_batches: int
    
    def to_dict(self) -> dict:
        return {
            'task_name': self.task_name,
            'total_items': self.total_items,
            'completed_items': self.completed_items,
            'failed_items': self.failed_items,
            'percentage': round(self.percentage, 2),
            'elapsed_seconds': self.elapsed_time.total_seconds(),
            'estimated_remaining_seconds': (
                self.estimated_remaining.total_seconds() 
                if self.estimated_remaining else None
            ),
            'items_per_second': round(self.items_per_second, 2),
            'current_batch': self.current_batch,
            'total_batches': self.total_batches,
            'timestamp': datetime.now().isoformat()
        }
    
    def __str__(self) -> str:
        eta = f"ETA: {self.estimated_remaining}" if self.estimated_remaining else "ETA: calculating..."
        return (f"[{self.task_name}] {self.percentage:.1f}% "
                f"({self.completed_items}/{self.total_items}) "
                f"| {self.items_per_second:.2f} items/s | {eta}")


class ProgressReporter:
    """Reports progress to multiple destinations."""
    
    def __init__(
        self,
        task_name: str,
        report_interval: int = 60,
        callbacks: Optional[List[Callable[[ProgressReport], None]]] = None,
        log_file: Optional[str] = None
    ):
        self.task_name = task_name
        self.report_interval = report_interval
        self.callbacks = callbacks or []
        self.log_file = log_file
        self.last_report_time = 0
        self.start_time = time.time()
    
    def report(self, progress: ProgressReport, force: bool = False):
        """Report progress if interval has passed or forced."""
        current_time = time.time()
        
        if force or (current_time - self.last_report_time >= self.report_interval):
            # Call all registered callbacks
            for callback in self.callbacks:
                try:
                    callback(progress)
                except Exception as e:
                    print(f"Callback error: {e}")
            
            # Log to file
            if self.log_file:
                self._log_to_file(progress)
            
            self.last_report_time = current_time
    
    def _log_to_file(self, progress: ProgressReport):
        """Append progress to log file."""
        try:
            with open(self.log_file, 'a', encoding='utf-8') as f:
                f.write(json.dumps(progress.to_dict()) + '\n')
        except Exception as e:
            print(f"Failed to write log: {e}")


class TaskRunner:
    """
    High-level task execution with checkpointing and progress reporting.
    
    Usage:
        config = TaskConfig(
            task_name="extract_data",
            batch_size=100,
            report_interval=30
        )
        
        runner = TaskRunner(config)
        
        def process_batch(batch):
            return [process_item(item) for item in batch]
        
        results = runner.run(items, process_batch)
    """
    
    def __init__(
        self,
        config: TaskConfig,
        report_callbacks: Optional[List[Callable[[ProgressReport], None]]] = None
    ):
        self.config = config
        self.checkpoint = CheckpointManager(config.task_name)
        self.reporter = ProgressReporter(
            task_name=config.task_name,
            report_interval=config.report_interval,
            callbacks=report_callbacks or [self._default_callback],
            log_file=f".checkpoints/{config.task_name}_progress.log"
        )
        self.start_time = time.time()
        self.results: List[Any] = []
    
    def run(
        self,
        items: List[Any],
        process_fn: Callable[[List[Any]], List[Any]],
        item_id_fn: Optional[Callable[[Any], str]] = None
    ) -> List[Any]:
        """
        Execute task with checkpointing and progress reporting.
        
        Args:
            items: All items to process
            process_fn: Function that processes a batch of items
            item_id_fn: Function to extract item ID
            
        Returns:
            List of all successful results
        """
        # Get remaining items
        if item_id_fn:
            remaining = self.checkpoint.get_remaining(
                [{'id': item_id_fn(item), 'item': item} for item in items],
                id_key='id'
            )
            remaining_items = [r['item'] for r in remaining]
        else:
            remaining_items = [
                item for item in items 
                if str(item) not in self.checkpoint.get_completed()
            ]
        
        total_items = len(items)
        remaining_count = len(remaining_items)
        completed_count = total_items - remaining_count
        
        print(f"Task: {self.config.task_name}")
        print(f"Total: {total_items}, Remaining: {remaining_count}, "
              f"Completed: {completed_count}")
        
        if remaining_count == 0:
            print("All items already completed!")
            return self._load_previous_results()
        
        # Process in batches
        batch_size = self.config.batch_size
        batches = self._chunk(remaining_items, batch_size)
        total_batches = (remaining_count + batch_size - 1) // batch_size
        
        for batch_num, batch in enumerate(batches, 1):
            try:
                # Process batch
                batch_results = process_fn(batch)
                
                # Save results
                if batch_results:
                    self.results.extend(batch_results)
                    
                    if self.config.save_results:
                        self._save_results_incrementally(batch_results)
                
                # Mark items as complete
                for item in batch:
                    item_id = item_id_fn(item) if item_id_fn else str(item)
                    self.checkpoint.mark_complete(item_id)
                
                # Report progress
                completed_count += len(batch)
                progress = self._create_progress(
                    total_items, completed_count, 
                    len(self.checkpoint.get_failed()),
                    batch_num, total_batches
                )
                self.reporter.report(progress)
                
            except Exception as e:
                print(f"Batch {batch_num} failed: {e}")
                # Mark batch as failed
                for item in batch:
                    item_id = item_id_fn(item) if item_id_fn else str(item)
                    self.checkpoint.mark_failed(item_id, str(e))
        
        # Final report
        final_progress = self._create_progress(
            total_items, completed_count,
            len(self.checkpoint.get_failed()),
            total_batches, total_batches
        )
        self.reporter.report(final_progress, force=True)
        
        return self.results
    
    def run_single(
        self,
        items: List[Any],
        process_fn: Callable[[Any], Any],
        item_id_fn: Optional[Callable[[Any], str]] = None
    ) -> List[Any]:
        """
        Execute task processing items one at a time.
        
        This is useful when items can't be processed in parallel batches.
        """
        def batch_process(batch):
            return [process_fn(item) for item in batch]
        
        return self.run(items, batch_process, item_id_fn)
    
    def _create_progress(
        self,
        total: int,
        completed: int,
        failed: int,
        current_batch: int,
        total_batches: int
    ) -> ProgressReport:
        """Create progress report."""
        elapsed = time.time() - self.start_time
        percentage = (completed / total * 100) if total > 0 else 100
        
        # Calculate items per second
        items_per_second = completed / elapsed if elapsed > 0 else 0
        
        # Estimate remaining time
        remaining_items = total - completed
        if items_per_second > 0:
            remaining_seconds = remaining_items / items_per_second
            estimated_remaining = timedelta(seconds=int(remaining_seconds))
        else:
            estimated_remaining = None
        
        return ProgressReport(
            task_name=self.config.task_name,
            total_items=total,
            completed_items=completed,
            failed_items=failed,
            percentage=percentage,
            elapsed_time=timedelta(seconds=int(elapsed)),
            estimated_remaining=estimated_remaining,
            items_per_second=items_per_second,
            current_batch=current_batch,
            total_batches=total_batches
        )
    
    def _chunk(self, items: List[Any], size: int) -> Iterator[List[Any]]:
        """Split items into chunks."""
        for i in range(0, len(items), size):
            yield items[i:i + size]
    
    def _save_results_incrementally(self, results: List[Any]):
        """Save results to file incrementally."""
        if not self.config.results_file:
            self.config.results_file = f".checkpoints/{self.config.task_name}_results.jsonl"
        
        try:
            with open(self.config.results_file, 'a', encoding='utf-8') as f:
                for result in results:
                    f.write(json.dumps(result, ensure_ascii=False) + '\n')
        except Exception as e:
            print(f"Failed to save results: {e}")
    
    def _load_previous_results(self) -> List[Any]:
        """Load results from previous run."""
        if not self.config.results_file:
            self.config.results_file = f".checkpoints/{self.config.task_name}_results.jsonl"
        
        results = []
        try:
            with open(self.config.results_file, 'r', encoding='utf-8') as f:
                for line in f:
                    if line.strip():
                        results.append(json.loads(line))
        except FileNotFoundError:
            pass
        
        return results
    
    def _default_callback(self, progress: ProgressReport):
        """Default progress callback (prints to console)."""
        print(progress)
    
    def get_stats(self) -> dict:
        """Get task statistics."""
        checkpoint_stats = self.checkpoint.get_stats()
        return {
            **checkpoint_stats,
            'total_processed': len(self.results),
            'config': {
                'batch_size': self.config.batch_size,
                'max_retries': self.config.max_retries,
                'parallel_workers': self.config.parallel_workers
            }
        }


# Convenience functions for common patterns

def run_with_checkpoint(
    task_name: str,
    items: List[Any],
    process_fn: Callable[[Any], Any],
    **kwargs
) -> List[Any]:
    """
    Simple checkpointed execution.
    
    Usage:
        results = run_with_checkpoint(
            "my_task",
            urls,
            lambda url: fetch(url),
            batch_size=50,
            report_interval=30
        )
    """
    config = TaskConfig(task_name=task_name, **kwargs)
    runner = TaskRunner(config)
    return runner.run_single(items, process_fn)


def quick_resume(
    task_name: str,
    all_items: List[Any],
    process_fn: Callable[[Any], Any],
    id_key: str = 'id'
) -> Iterator[Any]:
    """
    Resume from checkpoint or start fresh.
    
    Usage:
        for result in quick_resume("task", items, process_item):
            print(result)
    """
    cp = CheckpointManager(task_name)
    remaining = cp.get_remaining(all_items, id_key)
    
    for item in remaining:
        try:
            result = process_fn(item)
            item_id = item.get(id_key, str(item))
            cp.mark_complete(item_id, result)
            yield result
        except Exception as e:
            item_id = item.get(id_key, str(item))
            cp.mark_failed(item_id, str(e))
