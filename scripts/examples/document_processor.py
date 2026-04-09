#!/usr/bin/env python3
"""
Example: Document processing with checkpointing.

This example shows how to process documents with:
- Checkpointing for resumability
- Batch processing with retry
- Progress reporting
"""

import json
import time
from scripts.task_runner import TaskRunner, TaskConfig
from scripts.batch_processor import RetryableError


# Simulated document fetcher
def fetch_document(doc_id: str) -> dict:
    """Simulate fetching a document (with occasional failures)."""
    import random
    
    # Simulate occasional transient failures
    if random.random() < 0.1:  # 10% failure rate
        raise RetryableError(f"Network error fetching {doc_id}")
    
    # Simulate processing time
    time.sleep(0.01)
    
    return {
        'id': doc_id,
        'content': f'Content of document {doc_id}',
        'word_count': random.randint(100, 1000)
    }


def process_documents():
    """Process documents with checkpointing."""
    
    # Document IDs to process
    doc_ids = [f"doc_{i:04d}" for i in range(1000)]
    
    # Configuration
    config = TaskConfig(
        task_name="document_processing",
        batch_size=50,
        checkpoint_interval=2,  # Save every 2 batches
        report_interval=5,       # Report every 5 seconds
        max_retries=3
    )
    
    # Progress callback - could send to Slack, email, etc.
    def on_progress(progress):
        print(f"\n[Progress Update]")
        print(f"  Completed: {progress.completed_items}/{progress.total_items}")
        print(f"  Percentage: {progress.percentage:.1f}%")
        print(f"  Speed: {progress.items_per_second:.2f} items/sec")
        if progress.estimated_remaining:
            print(f"  ETA: {progress.estimated_remaining}")
    
    # Create runner
    runner = TaskRunner(config, report_callbacks=[on_progress])
    
    # Define batch processing function
    def process_batch(batch_ids):
        """Process a batch of document IDs."""
        results = []
        for doc_id in batch_ids:
            try:
                doc = fetch_document(doc_id)
                results.append(doc)
            except RetryableError:
                # Will be retried automatically
                raise
        return results
    
    # Run the task
    print("Starting document processing...")
    print(f"Total documents: {len(doc_ids)}")
    print(f"Batch size: {config.batch_size}")
    print("-" * 50)
    
    results = runner.run(doc_ids, process_batch)
    
    # Summary
    stats = runner.get_stats()
    print("\n" + "=" * 50)
    print("Task Complete!")
    print(f"Processed: {stats['completed']}")
    print(f"Failed: {stats['failed']}")
    print(f"Total time: {stats['total_time_minutes']:.1f} minutes")
    print("=" * 50)
    
    return results


if __name__ == "__main__":
    # Run the example
    # You can interrupt this with Ctrl+C and run again - it will resume
    try:
        results = process_documents()
        print(f"\nTotal results collected: {len(results)}")
    except KeyboardInterrupt:
        print("\n\nInterrupted! Run again to resume from checkpoint.")
