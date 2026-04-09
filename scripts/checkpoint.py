"""
Checkpoint management for resilient task execution.

Provides persistence of task progress to enable resumption after interruption.
"""

import json
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Set
from dataclasses import dataclass, asdict


@dataclass
class CheckpointData:
    """Data structure for checkpoint storage."""
    task_name: str
    completed: Set[str]
    failed: Dict[str, str]  # item_id -> error message
    results: Dict[str, Any]  # item_id -> result data
    started_at: float
    last_updated: float
    version: int = 1
    
    def to_dict(self) -> dict:
        return {
            'task_name': self.task_name,
            'completed': list(self.completed),
            'failed': self.failed,
            'results': self.results,
            'started_at': self.started_at,
            'last_updated': self.last_updated,
            'version': self.version
        }
    
    @classmethod
    def from_dict(cls, data: dict) -> 'CheckpointData':
        return cls(
            task_name=data['task_name'],
            completed=set(data.get('completed', [])),
            failed=data.get('failed', {}),
            results=data.get('results', {}),
            started_at=data.get('started_at', time.time()),
            last_updated=data.get('last_updated', time.time()),
            version=data.get('version', 1)
        )


class CheckpointManager:
    """
    Manages checkpoints for long-running tasks.
    
    Usage:
        cp = CheckpointManager("my_task")
        
        # Get items to process (excludes completed)
        to_process = cp.get_remaining(all_items)
        
        for item in to_process:
            result = process(item)
            cp.mark_complete(item['id'], result)
    """
    
    def __init__(self, task_name: str, checkpoint_dir: str = ".checkpoints"):
        """
        Initialize checkpoint manager.
        
        Args:
            task_name: Unique name for this task
            checkpoint_dir: Directory to store checkpoint files
        """
        self.task_name = task_name
        self.checkpoint_dir = Path(checkpoint_dir)
        self.checkpoint_dir.mkdir(parents=True, exist_ok=True)
        
        self.data = self._load_or_create()
    
    def _get_checkpoint_path(self) -> Path:
        """Get path to checkpoint file."""
        return self.checkpoint_dir / f"{self.task_name}_checkpoint.json"
    
    def _load_or_create(self) -> CheckpointData:
        """Load existing checkpoint or create new one."""
        path = self._get_checkpoint_path()
        if path.exists():
            try:
                with open(path, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                return CheckpointData.from_dict(data)
            except (json.JSONDecodeError, KeyError) as e:
                print(f"Warning: Corrupted checkpoint, starting fresh: {e}")
        
        return CheckpointData(
            task_name=self.task_name,
            completed=set(),
            failed={},
            results={},
            started_at=time.time(),
            last_updated=time.time()
        )
    
    def _save(self):
        """Save checkpoint to disk."""
        path = self._get_checkpoint_path()
        self.data.last_updated = time.time()
        
        # Write to temp file first, then rename (atomic operation)
        temp_path = path.with_suffix('.tmp')
        with open(temp_path, 'w', encoding='utf-8') as f:
            json.dump(self.data.to_dict(), f, indent=2, ensure_ascii=False)
        temp_path.rename(path)
    
    def get_completed(self) -> Set[str]:
        """Get set of completed item IDs."""
        return self.data.completed.copy()
    
    def get_failed(self) -> Dict[str, str]:
        """Get dict of failed items with error messages."""
        return self.data.failed.copy()
    
    def get_remaining(self, all_items: List[dict], id_key: str = 'id') -> List[dict]:
        """
        Filter list to only items not yet completed.
        
        Args:
            all_items: List of items to process
            id_key: Key to use as item identifier
            
        Returns:
            List of items not yet completed
        """
        completed = self.data.completed
        failed = set(self.data.failed.keys())
        done = completed | failed
        
        return [item for item in all_items if item.get(id_key) not in done]
    
    def mark_complete(self, item_id: str, result: Any = None):
        """
        Mark an item as completed.
        
        Args:
            item_id: Unique identifier for the item
            result: Optional result data to store
        """
        self.data.completed.add(item_id)
        if result is not None:
            self.data.results[item_id] = result
        self._save()
    
    def mark_failed(self, item_id: str, error: str):
        """
        Mark an item as failed.
        
        Args:
            item_id: Unique identifier for the item
            error: Error message
        """
        self.data.failed[item_id] = error
        self._save()
    
    def get_result(self, item_id: str) -> Optional[Any]:
        """Get stored result for an item."""
        return self.data.results.get(item_id)
    
    def get_stats(self) -> dict:
        """
        Get completion statistics.
        
        Returns:
            Dict with completed_count, failed_count, total_time, etc.
        """
        total_time = time.time() - self.data.started_at
        completed = len(self.data.completed)
        failed = len(self.data.failed)
        
        return {
            'task_name': self.task_name,
            'completed': completed,
            'failed': failed,
            'total': completed + failed,
            'total_time_seconds': total_time,
            'total_time_minutes': total_time / 60,
            'started_at': self.data.started_at,
            'last_updated': self.data.last_updated
        }
    
    def reset(self):
        """Reset checkpoint (clear all progress)."""
        self.data = CheckpointData(
            task_name=self.task_name,
            completed=set(),
            failed={},
            results={},
            started_at=time.time(),
            last_updated=time.time()
        )
        self._save()
    
    def delete(self):
        """Delete checkpoint file."""
        path = self._get_checkpoint_path()
        if path.exists():
            path.unlink()


# Convenience functions for simple use cases

def quick_checkpoint(task_name: str) -> CheckpointManager:
    """Quickly create a checkpoint manager."""
    return CheckpointManager(task_name)


def resume_or_start(task_name: str, all_items: List[dict], id_key: str = 'id') -> List[dict]:
    """
    Convenience function: Get remaining items from checkpoint.
    
    Usage:
        items = resume_or_start("my_task", all_items)
        for item in items:
            process(item)
            checkpoint_manager.mark_complete(item['id'])
    """
    cp = CheckpointManager(task_name)
    return cp.get_remaining(all_items, id_key)
