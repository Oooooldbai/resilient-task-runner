#!/usr/bin/env python3
"""
Example: Feishu document processing with checkpointing.

Shows how to use resilient-task-runner with Feishu API calls.
"""

import time
from typing import List, Dict, Any

# Mock feishu_fetch_doc for demonstration
# In real use: from your_feishu_module import fetch_doc
class MockFeishuAPI:
    def fetch_doc(self, doc_id: str) -> dict:
        """Mock document fetch - replace with actual API call."""
        import random
        
        # Simulate API rate limiting
        if random.random() < 0.05:
            raise Exception("429: Rate limited")
        
        # Simulate occasional failures
        if random.random() < 0.03:
            raise Exception("503: Service unavailable")
        
        time.sleep(0.05)  # Simulate network latency
        
        return {
            'doc_id': doc_id,
            'title': f'Document {doc_id}',
            'content': f'Content of document {doc_id}...',
            'word_count': random.randint(500, 5000)
        }


def process_feishu_documents():
    """Process Feishu documents with resilience."""
    
    from scripts.task_runner import TaskRunner, TaskConfig
    from scripts.batch_processor import RetryableError
    
    # Document IDs to fetch
    doc_urls = [
        "https://my.feishu.cn/wiki/DocA",
        "https://my.feishu.cn/wiki/DocB",
        # ... more docs
    ]
    
    # Or load from file
    # with open('doc_list.txt') as f:
    #     doc_urls = [line.strip() for line in f]
    
    # Extract doc IDs from URLs
    def extract_doc_id(url: str) -> str:
        """Extract document ID from Feishu URL."""
        # Example: https://my.feishu.cn/wiki/AbCdEfGh
        return url.split('/')[-1]
    
    doc_items = [
        {'id': extract_doc_id(url), 'url': url}
        for url in doc_urls
    ]
    
    # Configure task
    config = TaskConfig(
        task_name="feishu_doc_extraction",
        batch_size=10,           # Feishu API: smaller batches
        checkpoint_interval=1,   # Save after each batch
        report_interval=30,      # Report every 30 seconds
        max_retries=5,           # More retries for API calls
        retry_delay=10.0,        # Start with 10 second delay
        results_file="feishu_docs_extracted.jsonl"
    )
    
    api = MockFeishuAPI()
    
    def fetch_with_retry(item: dict) -> dict:
        """Fetch document with retry logic."""
        try:
            result = api.fetch_doc(item['id'])
            return {
                'doc_id': item['id'],
                'url': item['url'],
                'title': result['title'],
                'word_count': result['word_count'],
                'status': 'success'
            }
        except Exception as e:
            error_msg = str(e)
            if '429' in error_msg or '503' in error_msg:
                # Transient error - retry with backoff
                retry_after = 60 if '429' in error_msg else None
                raise RetryableError(error_msg, retry_after=retry_after)
            else:
                # Permanent error
                raise
    
    # Progress callback - send to Feishu group
    def report_to_feishu(progress):
        """Send progress report to Feishu."""
        message = (
            f"📊 Extraction Progress\n"
            f"Completed: {progress.completed_items}/{progress.total_items}\n"
            f"Percentage: {progress.percentage:.1f}%\n"
            f"Speed: {progress.items_per_second:.2f} docs/sec"
        )
        # In real use: send_message_to_feishu(message)
        print(message)
    
    # Create runner
    runner = TaskRunner(config, report_callbacks=[report_to_feishu])
    
    # Execute
    print(f"Processing {len(doc_items)} Feishu documents...")
    print("This task can be interrupted and resumed.")
    print("-" * 50)
    
    results = runner.run_single(doc_items, fetch_with_retry, 
                                 item_id_fn=lambda x: x['id'])
    
    # Summary
    stats = runner.get_stats()
    print("\n" + "=" * 50)
    print("✅ Extraction Complete")
    print(f"Documents processed: {stats['completed']}")
    print(f"Failed: {stats['failed']}")
    print(f"Time: {stats['total_time_minutes']:.1f} minutes")
    print(f"Results saved to: {config.results_file}")
    print("=" * 50)
    
    return results


# Real-world pattern for school reviews extraction
def extract_school_reviews():
    """
    Real example: Extract school reviews from Feishu Wiki documents.
    
    This is the pattern used for the school_reviews extraction task.
    """
    from scripts.task_runner import TaskRunner, TaskConfig
    from scripts.checkpoint import CheckpointManager
    
    # Define document batches
    batches = [
        {'id': 'batch_pudong', 'docs': ['doc1', 'doc2', 'doc3']},
        {'id': 'batch_xuhui', 'docs': ['doc4', 'doc5', 'doc6']},
        {'id': 'batch_jingan', 'docs': ['doc7', 'doc8', 'doc9']},
        # ... more batches
    ]
    
    config = TaskConfig(
        task_name="school_reviews_extraction",
        batch_size=1,  # One batch at a time
        checkpoint_interval=1,
        report_interval=60
    )
    
    def process_batch(batch_info: dict) -> dict:
        """Process one batch of documents."""
        batch_id = batch_info['id']
        doc_ids = batch_info['docs']
        
        results = []
        for doc_id in doc_ids:
            # Fetch and extract
            # doc = feishu_fetch_doc(doc_id)
            # reviews = extract_reviews(doc)
            # results.extend(reviews)
            pass
        
        return {
            'batch_id': batch_id,
            'doc_count': len(doc_ids),
            'extracted_count': len(results),
            'results': results
        }
    
    runner = TaskRunner(config)
    
    # Process with checkpointing
    all_results = runner.run(batches, process_batch, 
                            item_id_fn=lambda x: x['id'])
    
    # Aggregate results
    total_reviews = sum(r['extracted_count'] for r in all_results)
    print(f"Total reviews extracted: {total_reviews}")
    
    return all_results


if __name__ == "__main__":
    # Run the example
    try:
        results = process_feishu_documents()
    except KeyboardInterrupt:
        print("\n\nInterrupted! Check checkpoint to resume.")
        print("Run again to continue from where it stopped.")
