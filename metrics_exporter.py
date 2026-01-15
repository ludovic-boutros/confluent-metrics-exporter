#!/usr/bin/env python3
"""
Entry point wrapper for Confluent Cloud Metrics Exporter.

This script allows running the exporter without needing to use Python's -m flag.
Simply run: python metrics_exporter.py
"""

import sys
import os

# Add the project root to Python path
project_root = os.path.dirname(os.path.abspath(__file__))
if project_root not in sys.path:
    sys.path.insert(0, project_root)

# Import and run main function
from src.main import main

if __name__ == "__main__":
    sys.exit(main())
