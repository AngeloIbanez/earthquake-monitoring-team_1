#!/usr/bin/env python3
"""Root CLI entrypoint delegating to `src.pipelines.ingest` (Course Project contract)."""

from src.pipelines.ingest import main

if __name__ == "__main__":
    main()
