import sqlite3
import pandas as pd
from mcp.server.fastmcp import FastMCP

# Initialize the server
mcp = FastMCP("Pipeline Interrogator")

# --- Infrastructure Simulation ---
def setup_mock_data_warehouse():
    """Sets up an in-memory database to simulate BigQuery."""
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    data = {
        "job_id": ["job_101", "job_102", "job_103", "job_104"],
        "status": ["SUCCESS", "FAILED", "SUCCESS", "SUCCESS"],
        "rows_processed": [1500, 0, 2300, 4100],
        "error_message": [None, "Timeout writing to target table", None, None],
        "timestamp": ["2026-07-03T10:00:00Z", "2026-07-03T10:15:00Z", "2026-07-04T09:00:00Z", "2026-07-04T09:30:00Z"]
    }
    df = pd.DataFrame(data)
    df.to_sql("pipeline_runs", conn, index=False)
    return conn

db_conn = setup_mock_data_warehouse()

# --- 1. Resources: Exposing Cloud Logs ---
# Resources are data the LLM can pull into its context window.
@mcp.resource("s3://cloudflow-logs/recent-errors.log", description="Recent S3 pipeline error logs")
def read_s3_error_logs() -> str:
    """Read the most recent pipeline error logs from the S3 bucket."""
    return """
    [2026-07-03 10:14:55] ERROR: Connection timeout on node worker-3
    [2026-07-03 10:15:00] FATAL: Timeout writing to target table 'prod_dataset.daily_metrics'
    [2026-07-03 10:15:01] INFO: Pipeline job_102 terminated with status FAILED.
    """

# --- 2. Tools: Taking Action ---
# Tools are functions the LLM can call to execute logic.
@mcp.tool()
def query_bigquery(sql_query: str) -> str:
    """
    Execute a read-only SQL query against the BigQuery pipeline_runs table.
    The table schema is: job_id (TEXT), status (TEXT), rows_processed (INTEGER), error_message (TEXT), timestamp (TEXT).
    """
    try:
        df = pd.read_sql_query(sql_query, db_conn)
        return df.to_json(orient="records")
    except Exception as e:
        return f"Error executing query: {str(e)}"

if __name__ == "__main__":
    # Run the server using stdio transport (required for local clients)
    mcp.run(transport='stdio')