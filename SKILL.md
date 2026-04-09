---
name: resilient-task-runner
description: Robust long-running task execution with checkpointing, batch processing, and progress tracking. Use when executing tasks that (1) take longer than 10 minutes, (2) involve external API calls that may fail, (3) need to be resumable after interruption, or (4) require progress monitoring. Provides checkpoint management, batch processing framework, automatic retry with exponential backoff, and progress reporting.
---

# Resilient Task Runner

A robust task execution framework for long-running, interruptible operations.

## When to Use This Skill

Use this skill when:
- Task expected to take >10 minutes
- External API calls that may fail (rate limits, timeouts)
- Need ability to resume after interruption
- Processing large datasets in batches
- Need progress tracking and reporting

## Core Concepts

### Checkpoints
Checkpoints save task progress to disk, enabling resumption after interruption.

```python
from scripts.checkpoint import CheckpointManager

cp = CheckpointManager("task_name")
completed = cp.get_completed_items()  # Load previous progress
to_process = [item for item in all_items if item not in completed]

for item in to_process:
    result = process(item)
    cp.mark_complete(item, result)  # Save immediately
```

### Batch Processing
Process items in batches with automatic retry and progress tracking.

```python
from scripts.batch_processor import BatchProcessor

processor = BatchProcessor(
    task_name="extract_reviews",
    batch_size=100,
    retry_attempts=3
)

for result in processor.process_items(items, process_fn):
    save_result(result)
```

### Progress Reporting
Automatic progress reporting to file and/or callback.

```python
from scripts.task_runner import TaskRunner

runner = TaskRunner(
    task_name="my_task",
    total_items=1000,
    report_interval=50,  # Report every 50 items
    report_callback=lambda p: send_to_user(p)
)

runner.run(items, process_fn)
```

## Quick Start

### 1. Simple Checkpoint Example

```python
from scripts.checkpoint import CheckpointManager

cp = CheckpointManager("school_reviews")

# Get remaining items (skips already completed)
items = cp.get_remaining(all_items)

for item in items:
    try:
        result = process_item(item)
        cp.mark_complete(item['id'], result)
    except Exception as e:
        cp.mark_failed(item['id'], str(e))

# Get summary
stats = cp.get_stats()
print(f"Completed: {stats['completed']}, Failed: {stats['failed']}")
```

### 2. Batch Processing with Retry

```python
from scripts.batch_processor import BatchProcessor, RetryableError

processor = BatchProcessor(
    task_name="api_calls",
    batch_size=50,
    retry_attempts=3,
    retry_delay=5  # seconds
)

def fetch_data(item):
    # Raises RetryableError for transient failures
    response = api_call(item)
    if response.status == 429:  # Rate limit
        raise RetryableError("Rate limited", retry_after=60)
    return response.json()

results = processor.process_items(items, fetch_data)
```

### 3. Full Task Runner with Monitoring

```python
from scripts.task_runner import TaskRunner, TaskConfig

config = TaskConfig(
    task_name="full_extraction",
    batch_size=100,
    checkpoint_interval=10,  # Save every 10 batches
    report_interval=30,      # Report every 30 seconds
    max_retries=3
)

runner = TaskRunner(config)

# Define processing function
def process_batch(batch):
    results = []
    for item in batch:
        doc = fetch_document(item['url'])
        extracted = extract_reviews(doc)
        results.append(extracted)
    return results

# Run with automatic checkpointing
results = runner.run(items, process_batch)
```

## Scripts Reference

### checkpoint.py
Core checkpoint management.

**Key Classes:**
- `CheckpointManager`: Main checkpoint interface
- `CheckpointData`: Data structure for checkpoint storage

**Key Methods:**
- `get_completed()`: Get set of completed item IDs
- `get_remaining(all_items)`: Filter to uncompleted items
- `mark_complete(item_id, result)`: Mark item as done
- `mark_failed(item_id, error)`: Mark item as failed
- `get_stats()`: Get completion statistics

### batch_processor.py
Batch processing with retry logic.

**Key Classes:**
- `BatchProcessor`: Process items in batches
- `RetryableError`: Exception for transient failures

**Key Methods:**
- `process_items(items, fn)`: Process all items
- `process_batch(batch, fn)`: Process single batch

### task_runner.py
High-level task execution framework.

**Key Classes:**
- `TaskRunner`: Main task execution interface
- `TaskConfig`: Configuration for task execution
- `ProgressReporter`: Progress reporting utility

## Best Practices

### 1. Design Idempotent Operations
Ensure `process_fn` can be safely re-run on same item:

```python
def process_item(item):
    # Check if already processed (idempotent)
    if check_exists(item['id']):
        return load_result(item['id'])
    
    result = expensive_operation(item)
    save_result(item['id'], result)
    return result
```

### 2. Use Meaningful Item IDs
Item IDs should uniquely identify work units:

```python
# Good: Document URL + section
item_id = f"{doc_url}#section{section_num}"

# Good: Batch number + index
item_id = f"batch{batch_num}_item{idx}"

# Bad: Just index (changes if list changes)
item_id = str(idx)
```

### 3. Handle Transient Failures
Distinguish between retryable and permanent errors:

```python
from scripts.batch_processor import RetryableError

def process_with_retry(item):
    try:
        return api.call(item)
    except RateLimitError as e:
        raise RetryableError(str(e), retry_after=e.retry_after)
    except AuthError as e:
        # Permanent error - don't retry
        raise PermanentError(str(e))
```

### 4. Set Appropriate Batch Sizes
Balance speed vs. recovery cost:

| Batch Size | Best For |
|------------|----------|
| 10-50 | Fast API calls, high failure rate |
| 100-500 | Normal processing, moderate failure rate |
| 1000+ | Slow operations, low failure rate |

### 5. Monitor Progress
Always report progress for long tasks:

```python
runner = TaskRunner(
    task_name="my_task",
    report_interval=60,  # Every minute
    report_callback=lambda p: print(f"Progress: {p.percentage}%")
)
```

## Integration with Subagents

Use this skill when orchestrating subagents:

```python
# Main session (you)
from scripts.checkpoint import CheckpointManager

cp = CheckpointManager("distributed_task")
items = cp.get_remaining(all_items)

# Spawn subagent for each batch
for batch in chunks(items, 100):
    spawn_subagent(f"process_batch", batch)
    
# Monitor progress
cp.wait_for_completion(timeout=3600)
stats = cp.get_stats()
report_to_user(stats)
```

## Error Handling

### Transient Errors (Retry)
- Network timeouts
- Rate limits (429)
- Service temporarily unavailable (503)

### Permanent Errors (Don't Retry)
- Authentication failures (401)
- Invalid arguments (400)
- Resource not found (404)

## File Organization

Checkpoints are stored in `.checkpoints/`:
```
.checkpoints/
├── {task_name}_completed.json    # Completed item IDs
├── {task_name}_failed.json       # Failed items with errors
├── {task_name}_stats.json        # Statistics
└── {task_name}_latest.json       # Latest checkpoint
```

## Examples

See `scripts/examples/` for complete working examples:
- `document_processor.py`: Process documents with checkpointing
- `api_crawler.py`: Crawl API with rate limiting and retry
- `parallel_processor.py`: Distribute work across subagents
