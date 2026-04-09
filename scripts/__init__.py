"""
Resilient Task Runner - Robust long-running task execution.

This package provides:
- CheckpointManager: Save and resume task progress
- BatchProcessor: Process items in batches with retry
- TaskRunner: High-level task execution with progress reporting

Quick start:
    from scripts.checkpoint import CheckpointManager
    from scripts.batch_processor import BatchProcessor
    from scripts.task_runner import TaskRunner, TaskConfig
"""

__version__ = "1.0.0"

from scripts.checkpoint import CheckpointManager
from scripts.batch_processor import BatchProcessor, RetryableError, PermanentError
from scripts.task_runner import TaskRunner, TaskConfig, ProgressReport

__all__ = [
    'CheckpointManager',
    'BatchProcessor',
    'RetryableError',
    'PermanentError',
    'TaskRunner',
    'TaskConfig',
    'ProgressReport',
]
