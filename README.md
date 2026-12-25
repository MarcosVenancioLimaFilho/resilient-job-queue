# Resilient Job Queue

A Python FIFO job queue using `collections.deque` with JSON persistence, retry limits, and dead-letter quarantine for failed jobs.

## Current Status
Initial setup in progress.

## Goals
- Process jobs in arrival order (FIFO) using `deque` (`append` / `popleft`).
- Retry failed jobs up to a configured limit (`max_retries`).
- Move exhausted jobs to a separate failed/dead-letter JSON file.