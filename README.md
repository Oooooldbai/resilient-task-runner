# Resilient Task Runner

A robust Python framework for long-running, interruptible task execution with checkpointing, batch processing, and progress tracking.

## Features

- ✅ **Checkpoint Management** - Save and resume task progress
- ✅ **Batch Processing** - Process items in batches with automatic retry
- ✅ **Progress Reporting** - Real-time progress tracking with callbacks
- ✅ **Error Recovery** - Distinguish between transient and permanent failures
- ✅ **Exponential Backoff** - Smart retry with jitter
- ✅ **Atomic Saves** - Checkpoints are written atomically to prevent corruption

## Installation

Copy the `scripts/` folder to your project:

```bash
cp -r scripts/ /path/to/your/project/
```

Or install as a package:

```bash
pip install -e .
```

## Quick Start

### 1. Simple Checkpoint Example

```python
from scripts.checkpoint import CheckpointManager

# Initialize checkpoint manager
cp = CheckpointManager("my_task")

# Get items to process (automatically excludes completed)
items_to_process = cp.get_remaining(all_items)

for item in items_to_process:
    result = process(item)
    cp.mark_complete(item['id'], result)

# Get statistics
stats = cp.get_stats()
print(f"Completed: {stats['completed']}, Failed: {stats['failed']}")
```

### 2. Batch Processing with Retry

```python
from scripts.batch_processor import BatchProcessor, RetryableError

processor = BatchProcessor(
    task_name="api_calls",
    batch_size=50,
    retry_attempts=3
)

def fetch_data(item):
    try:
        return api.call(item)
    except RateLimitError as e:
        raise RetryableError("Rate limited", retry_after=60)

for result in processor.process_items(items, fetch_data):
    save_result(result)
```

### 3. Full Task Runner

```python
from scripts.task_runner import TaskRunner, TaskConfig

config = TaskConfig(
    task_name="data_extraction",
    batch_size=100,
    report_interval=30,  # seconds
    max_retries=3
)

def on_progress(progress):
    print(f"{progress.percentage:.1f}% complete, "
          f"ETA: {progress.estimated_remaining}")

runner = TaskRunner(config, report_callbacks=[on_progress])
results = runner.run(items, process_batch)
```

## Use Cases

- **Web Scraping** - Crawl large datasets with resume capability
- **API Data Extraction** - Handle rate limits and transient failures
- **Document Processing** - Process thousands of documents in batches
- **ETL Pipelines** - Extract, transform, load with checkpointing
- **ML Data Preparation** - Preprocess large datasets reliably

## Architecture

```
┌─────────────────────────────────────────────┐
│              Task Runner                     │
│  (High-level orchestration & reporting)      │
└──────────────┬──────────────────────────────┘
               │
┌──────────────▼──────────────────────────────┐
│           Batch Processor                    │
│  (Batching, retry logic, error handling)     │
└──────────────┬──────────────────────────────┘
               │
┌──────────────▼──────────────────────────────┐
│          Checkpoint Manager                  │
│  (Persistence, resume, statistics)           │
└─────────────────────────────────────────────┘
```

## Checkpoint Storage

Checkpoints are stored in `.checkpoints/` directory:

```
.checkpoints/
├── {task_name}_checkpoint.json    # Progress checkpoint
└── {task_name}_progress.log       # Progress log
```

## Advanced Usage

### Custom Progress Callbacks

```python
def send_to_slack(progress):
    slack_client.post_message(
        f"Task {progress.task_name}: "
        f"{progress.percentage:.1f}% complete"
    )

def send_email(progress):
    if progress.percentage >= 100:
        email_client.send("Task complete!")

runner = TaskRunner(
    config,
    report_callbacks=[send_to_slack, send_email]
)
```

### Parallel Processing

```python
from scripts.batch_processor import ParallelBatchProcessor

processor = ParallelBatchProcessor(
    task_name="parallel_task",
    batch_size=100,
    parallel_workers=4  # Process 4 items concurrently
)
```

### Handling Different Error Types

```python
from scripts.batch_processor import RetryableError, PermanentError

def process_item(item):
    try:
        result = api.call(item)
    except RateLimitError as e:
        # Will retry with backoff
        raise RetryableError(str(e), retry_after=e.retry_after)
    except AuthError as e:
        # Won't retry - permanent failure
        raise PermanentError(str(e))
    return result
```

## Examples

See `scripts/examples/` for complete working examples:

- `document_processor.py` - Process documents with checkpointing
- `feishu_processor.py` - Feishu API integration example

Run an example:

```bash
python scripts/examples/document_processor.py
```

## Configuration Options

### TaskConfig Options

| Option | Default | Description |
|--------|---------|-------------|
| `task_name` | required | Unique task identifier |
| `batch_size` | 100 | Items per batch |
| `checkpoint_interval` | 1 | Save every N batches |
| `report_interval` | 60 | Report every N seconds |
| `max_retries` | 3 | Max retry attempts |
| `retry_delay` | 5.0 | Initial retry delay (seconds) |
| `parallel_workers` | 1 | Parallel workers (1 = sequential) |

### BatchProcessor Options

| Option | Default | Description |
|--------|---------|-------------|
| `task_name` | required | Unique task identifier |
| `batch_size` | 100 | Items per batch |
| `retry_attempts` | 3 | Max retry attempts |
| `retry_delay` | 5.0 | Initial delay between retries |
| `max_retry_delay` | 300.0 | Maximum retry delay |
| `exponential_base` | 2.0 | Exponential backoff multiplier |

## Best Practices

1. **Use Meaningful Task Names** - Task names should be unique and descriptive
2. **Design Idempotent Operations** - Processing same item twice should be safe
3. **Choose Appropriate Batch Sizes** - Balance speed vs. recovery cost
4. **Distinguish Error Types** - Use `RetryableError` vs `PermanentError`
5. **Monitor Progress** - Always set up progress reporting for long tasks

## License

MIT License - see LICENSE file for details.

## Contributing

Contributions welcome! Please:
1. Fork the repository
2. Create a feature branch
3. Add tests for new functionality
4. Submit a pull request
