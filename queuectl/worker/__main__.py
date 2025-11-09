"""Entry point for running worker as a module.

Usage:
    python -m queuectl.worker
"""

from queuectl.worker.worker import main

if __name__ == '__main__':
    main()
