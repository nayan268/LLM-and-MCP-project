import sqlite3
import pandas as pd
import io
import matplotlib
import matplotlib.pyplot as plt
from mcp.server.fastmcp import FastMCP, Image

# Use the Agg backend for matplotlib so it doesn't try to open a GUI window
# which causes issues in server environments without a display.
matplotlib.use('Agg')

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

@mcp.resource("config://pipeline-env.json", description="Pipeline environment configuration")
def read_system_config() -> str:
    """Returns the current environment configuration as a JSON string."""
    import json
    return json.dumps({
        "environment": "production",
        "region": "us-east-1",
        "auto_retry_enabled": False,
        "max_memory_gb": 16
    }, indent=2)

@mcp.resource("s3://cloudflow-logs/recent-errors.log", description="Recent S3 pipeline error logs")
def read_s3_error_logs() -> str:
    """Read the most recent pipeline error logs from the S3 bucket."""
    return """
    [2026-07-03 10:14:55] ERROR: Connection timeout on node worker-3
    [2026-07-03 10:15:00] FATAL: Timeout writing to target table 'prod_dataset.daily_metrics'
    [2026-07-03 10:15:01] INFO: Pipeline job_102 terminated with status FAILED.
    """

# ADVANCED FEATURE: Resource Templates
# This allows the LLM to dynamically construct URIs based on parameters.
@mcp.resource("s3://cloudflow-logs/{year}/{month}/{day}.log")
def read_historical_logs(year: str, month: str, day: str) -> str:
    """Read historical logs for a specific date using a resource template."""
    # In a real app, this would use boto3 to fetch the specific S3 object
    if year == "2026" and month == "07" and day == "03":
        return f"[{year}-{month}-{day} 10:15:00] FATAL: Timeout writing to target table\n[{year}-{month}-{day} 10:14:55] ERROR: Connection timeout on node worker-3"
    return f"No errors recorded for {year}-{month}-{day}."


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

# ADVANCED FEATURE: Rich Media Tools
# This returns an image to the client, demonstrating multimodal capabilities.
@mcp.tool()
def generate_pipeline_chart() -> Image:
    """Generates a bar chart showing the number of rows processed per job. Returns an Image object."""
    df = pd.read_sql_query("SELECT job_id, rows_processed, status FROM pipeline_runs", db_conn)
    
    # Create plot
    plt.figure(figsize=(8, 4))
    
    # Color successful jobs blue, failed jobs red
    colors = ['red' if status == 'FAILED' else 'blue' for status in df['status']]
    
    plt.bar(df['job_id'], df['rows_processed'], color=colors)
    plt.title('Rows Processed by Pipeline Job')
    plt.xlabel('Job ID')
    plt.ylabel('Rows Processed')
    
    # Save to bytes
    buf = io.BytesIO()
    plt.savefig(buf, format='png')
    plt.close()
    
    # FastMCP Image object handles the base64 encoding automatically for the MCP response
    image_data = buf.getvalue()
    return Image(data=image_data, format="png")


@mcp.tool()
def restart_pipeline_job(job_id: str) -> str:
    """
    Restarts a failed pipeline job by resetting its status to PENDING in the database.
    Use this ONLY after diagnosing the root cause.
    """
    try:
        cursor = db_conn.cursor()
        # Check if job exists and its current status
        cursor.execute("SELECT status FROM pipeline_runs WHERE job_id = ?", (job_id,))
        result = cursor.fetchone()
        
        if not result:
            return f"Error: Job {job_id} not found."
        if result[0] != "FAILED":
            return f"Error: Job {job_id} is currently {result[0]}. Only FAILED jobs can be restarted."
        
        # Update the job safely
        cursor.execute(
            "UPDATE pipeline_runs SET status = 'PENDING', error_message = NULL, rows_processed = 0 WHERE job_id = ?", 
            (job_id,)
        )
        db_conn.commit()
        return f"Successfully queued job {job_id} for restart. Status set to PENDING."
    except Exception as e:
        return f"Database error during restart: {str(e)}"

@mcp.tool()
def search_cloud_logs(keyword: str, max_results: int = 5) -> str:
    """
    Searches all available cloud logs for a specific keyword. 
    Useful for tracking down specific error codes or worker nodes efficiently.
    """
    # Simulated massive log corpus
    logs = [
        "[2026-07-03 10:14:55] ERROR: Connection timeout on node worker-3",
        "[2026-07-03 10:14:58] WARN: Memory usage exceeding 85% on node worker-3",
        "[2026-07-03 10:15:00] FATAL: Timeout writing to target table 'prod_dataset.daily_metrics'",
        "[2026-07-04 09:12:00] INFO: Node worker-3 recovered.",
        "[2026-07-04 09:25:00] WARN: API rate limit approaching for destination warehouse."
    ]
    
    # Filter logs based on keyword
    results = [line for line in logs if keyword.lower() in line.lower()]
    
    if not results:
        return f"No logs found containing the keyword: '{keyword}'"
    
    return "\n".join(results[:max_results])


# --- 3. Prompts: Standardized Workflows ---
# Prompts are predefined templates the client can request to initiate a complex workflow.

@mcp.prompt()
def generate_incident_report(job_id: str) -> str:
    """Creates a standardized prompt for the LLM to investigate a specific failed job."""
    return f"""
    Please generate an official Incident Report for pipeline failure: {job_id}.
    
    To do this, you must:
    1. Read the `config://pipeline-env.json` resource to check the environment configuration.
    2. Query the database using the `query_bigquery` tool to get the exact failure timestamp and error message for {job_id}.
    3. Use the `search_cloud_logs` tool to look for specific keywords related to the error message (e.g., node names or table names).
    4. Generate a chart of recent job performance using `generate_pipeline_chart` to include in your report.
    5. If the error appears to be a transient issue (like a timeout) and `auto_retry_enabled` is False, use the `restart_pipeline_job` tool to restart it!
    6. Format your response using the standard company template:
       - Incident ID & Environment
       - Root Cause Analysis
       - Corrective Action Taken (Did you restart it?)
       - Recommended Long-term Fix
    """

if __name__ == "__main__":
    # Run the server using stdio transport (required for local clients)
    mcp.run(transport='stdio')