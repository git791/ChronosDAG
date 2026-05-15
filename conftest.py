# conftest.py — pytest root configuration
#
# Placing this file here marks the project root for both pytest and IDE
# language servers (Pylance, Pyright, etc.), ensuring test imports resolve
# correctly without needing to mutate sys.path manually.
#
# It also makes the src modules (engine, reconstruct, …) importable from
# the tests/ subdirectory without any package boilerplate.

import sys
import os

# Ensure the engine source directory is on sys.path so
# `from engine import ContextEngine` works inside tests/
sys.path.insert(0, os.path.dirname(__file__))
