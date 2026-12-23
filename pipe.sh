#!/bin/bash

# 1. Activate the virtual environment
# Use 'source venv/bin/activate' on Linux/macOS
# Use 'source venv/Scripts/activate' if using Git Bash on Windows
source venv/bin/activate

# 2. Run batch processing (waits until finished)
python scripts/02_batch_processing.py

# 3. Run the streaming consumer in the background (&) and save its Process ID
python scripts/04_streaming.py &
STREAM_PID=$!

# 4. Wait 3 seconds for Spark to initialize, then start the generator
sleep 3
python scripts/03_stream_generator.py

# 5. Stop the background streaming consumer when the generator finishes or is stopped
kill $STREAM_PID
