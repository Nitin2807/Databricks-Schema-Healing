import os
import sys
from dotenv import load_dotenv

load_dotenv()

print("=" * 60)
print("PHASE 0.5: CAPABILITY PROBE")
print("=" * 60)

# 1. Probe Gemini API
gemini_key = os.getenv("GEMINI_API_KEY")
print(f"[*] Probing Gemini API Key: {gemini_key[:8]}...{gemini_key[-4:] if gemini_key else 'None'}")
try:
    from google import genai
    client = genai.Client(api_key=gemini_key)
    # Try gemini-2.5-flash or gemini-2.0-flash
    response = client.models.generate_content(
        model="gemini-2.5-flash",
        contents="Say 'Gemini API verified!' in 3 words.",
    )
    print(f"[+] Gemini response: {response.text.strip()}")
except Exception as e:
    print(f"[-] Gemini probe failed: {e}")

# 2. Probe Databricks SDK & SQL Warehouse
host = os.getenv("DATABRICKS_HOST")
token = os.getenv("DATABRICKS_TOKEN")
warehouse_id = os.getenv("DATABRICKS_SQL_WAREHOUSE_ID")

print(f"\n[*] Probing Databricks Host: {host}")
print(f"[*] Warehouse ID: {warehouse_id}")

try:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import (
        StatementParameterListItem, 
        QueryTag, 
        ExecuteStatementRequestOnWaitTimeout
    )
    
    w = WorkspaceClient(host=host, token=token)
    
    # Check current user / auth
    current_user = w.current_user.me()
    print(f"[+] Databricks Authenticated as: {current_user.user_name} (ID: {current_user.id})")
    
    # Check Warehouse status
    wh = w.warehouses.get(id=warehouse_id)
    wh_size = getattr(wh, 'cluster_size', getattr(wh, 'size', 'unknown'))
    print(f"[+] Warehouse name: '{wh.name}' | State: {wh.state} | Size: {wh_size}")
    
    # Execute a simple statement
    print("\n[*] Testing Statement Execution API (SELECT 1 AS probe)...")
    res = w.statement_execution.execute_statement(
        warehouse_id=warehouse_id,
        statement="SELECT 1 AS probe, current_timestamp() AS ts, current_catalog() AS cat, current_database() AS db",
        wait_timeout="50s",
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE
    )
    print(f"[+] Statement status: {res.status.state}")
    if res.result and res.result.data_array:
        print(f"[+] Result row: {res.result.data_array[0]}")
        
    # List Catalogs
    print("\n[*] Inspecting Unity Catalog Catalogs...")
    catalogs = [c.name for c in w.catalogs.list()]
    print(f"[+] Available Catalogs: {catalogs}")

except Exception as e:
    print(f"[-] Databricks probe failed: {e}")
    sys.exit(1)

print("\n[+] All core probes completed successfully!")
