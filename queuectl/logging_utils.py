"""Structured logging utilities for QueueCTL."""

import logging
import json
from datetime import datetime
from typing import Dict, Any, Optional


class StructuredLogger:
    """Structured logger that outputs JSON-formatted log messages."""
    
    def __init__(self, name: str, context: Optional[Dict[str, Any]] = None):
        """Initialize structured logger.
        
        Args:
            name: Logger name (typically module or component name)
            context: Default context to include in all log messages
        """
        self.logger = logging.getLogger(name)
        self.context = context or {}
        
        # Set default log level
        if not self.logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter('%(message)s'))
            self.logger.addHandler(handler)
            self.logger.setLevel(logging.INFO)
    
    def _format_message(
        self,
        level: str,
        message: str,
        extra: Optional[Dict[str, Any]] = None
    ) -> str:
        """Format log message as JSON.
        
        Args:
            level: Log level (INFO, WARNING, ERROR, etc.)
            message: Log message
            extra: Additional context fields
            
        Returns:
            str: JSON-formatted log message
        """
        log_entry = {
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'level': level,
            'message': message,
            **self.context
        }
        
        if extra:
            log_entry.update(extra)
        
        return json.dumps(log_entry)
    
    def info(self, message: str, **kwargs) -> None:
        """Log info message.
        
        Args:
            message: Log message
            **kwargs: Additional context fields
        """
        self.logger.info(self._format_message('INFO', message, kwargs))
    
    def warning(self, message: str, **kwargs) -> None:
        """Log warning message.
        
        Args:
            message: Log message
            **kwargs: Additional context fields
        """
        self.logger.warning(self._format_message('WARNING', message, kwargs))
    
    def error(self, message: str, **kwargs) -> None:
        """Log error message.
        
        Args:
            message: Log message
            **kwargs: Additional context fields
        """
        self.logger.error(self._format_message('ERROR', message, kwargs))
    
    def debug(self, message: str, **kwargs) -> None:
        """Log debug message.
        
        Args:
            message: Log message
            **kwargs: Additional context fields
        """
        self.logger.debug(self._format_message('DEBUG', message, kwargs))
    
    def with_context(self, **kwargs) -> 'StructuredLogger':
        """Create a new logger with additional context.
        
        Args:
            **kwargs: Additional context fields to add
            
        Returns:
            StructuredLogger: New logger with merged context
        """
        new_context = {**self.context, **kwargs}
        return StructuredLogger(self.logger.name, new_context)


def setup_logging(level: str = 'INFO') -> None:
    """Setup logging configuration for the application.
    
    Args:
        level: Log level (DEBUG, INFO, WARNING, ERROR)
    """
    logging.basicConfig(
        level=getattr(logging, level.upper()),
        format='%(message)s'
    )
