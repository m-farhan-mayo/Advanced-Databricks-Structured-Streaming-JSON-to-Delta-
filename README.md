# Advanced-Databricks-Structured-Streaming-JSON-to-Delta

This repository is a collection of hands-on examples demonstrating advanced, production-grade patterns for Databricks Structured Streaming. The project focuses on ingesting real-time JSON data, processing it, and writing it to Delta Lake using sophisticated techniques.

It moves beyond simple stream-to-sink operations and covers critical production needs like data archiving, real-time aggregations, and complex parallel writes using foreachBatch.

Key Concepts & Project Recall (File Breakdown)
Here is what each script demonstrates:

Databricks_JSON_Streaming_to_Delta_with_Archiving.py

Purpose: This is the primary ingestion pipeline. It's configured to watch a directory for incoming JSON files.

Key Feature (Archiving): This script implements a crucial production pattern. After a JSON file is successfully read and processed by the stream, it is automatically archived (moved to a different directory). This prevents the file from being read again, ensures exactly-once processing, and keeps the ingestion directory clean. This is likely implemented using the .option("cleanSource", "archive") in the readStream command.

streaming_delta_aggregation_output.py

Purpose: This script demonstrates real-time analytics on the stream.

Key Feature (Aggregation): It reads from the "Bronze" Delta stream and performs a stateful aggregation (e.g., GROUP BY with count(), sum(), or avg()). This is used for building live dashboards, like counting events per minute. It writes these aggregated results to a "Gold" Delta table, likely using an OutputMode like Update or Complete.

streaming_foreachbatch_multiple_sinks.py

Purpose: This script showcases one of the most powerful and flexible features in Structured Streaming.

Key Feature (foreachBatch): This pipeline uses the .foreachBatch() function. This allows you to run custom batch-style code on each micro-batch of the stream.

Multiple Sinks: The primary use case demonstrated here is writing a single stream to multiple destinations at the same time. For example, in one micro-batch, you can:

Write the main data to a "Silver" Delta table.

Write an aggregated version to a "Gold" Delta table.

Write any error/bad records to a "quarantine" table.
