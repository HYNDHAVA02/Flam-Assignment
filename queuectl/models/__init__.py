"""Data models for QueueCTL."""

from queuectl.models.job import Job, JobState
from queuectl.models.config import QueueConfig

__all__ = ['Job', 'JobState', 'QueueConfig']
