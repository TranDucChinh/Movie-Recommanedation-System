#!/bin/bash
set -e

# Run your custom script to submit Spark jobs.
echo "Running Spark job submission script..."
bash ./submit_jobs.sh

# Kick off the batch training job inside the container so it runs right after compose up.
echo "Running batch training job..."
python /app/batch_layer/batch_train.py || echo "Batch training failed (continuing startup)"

# Now, execute the original command to start the Jupyter server.
echo "Starting Jupyter server..."
exec jupyter lab --ip=0.0.0.0 --no-browser --allow-root --NotebookApp.token='' --NotebookApp.password=''

