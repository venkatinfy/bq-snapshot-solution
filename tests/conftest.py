"""Pytest setup: make scripts/snapshot_manager.py importable as a module."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts"))
