from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import oracledb
from neo4j import GraphDatabase

# The configuration matrix
DB_PAIRS = [
    {
        "pair_id": "branch_north",
        "oracle_dsn": "CN3/123456@100.88.21.81:1521/orcl",
        "oracle_schema": "CN3",
        "neo4j_uri": "neo4j://100.88.21.81:7689",  
        "neo4j_auth": ("neo4j", "Newpassword")
    },
    {
        "pair_id": "branch_south",
        "oracle_dsn": "CN2/123456@100.76.74.97:1521/orcl",
        "oracle_schema": "CN2",
        "neo4j_uri": "neo4j://100.76.74.97:7687",  
        "neo4j_auth": ("neo4j", "Password!1")
    },
]
default_args = {
    'owner': 'data_platform', 
    'start_date': datetime(2026, 1, 1),
    'retries': 0  # Fail fast for connectivity tests
}

def verify_target_pair_connectivity(config):
    """
    Attempts connection to both Oracle and Neo4j endpoints.
    Logs detailed input/output information for debugging.
    """
    pair_id = config["pair_id"]
    errors_found = []
    
    print(f"\n{'='*60}")
    print(f"🚀 STARTING DETAILED NETWORK TEST FOR: {pair_id}")
    print(f"{'='*60}\n")
    
    # ---------------------------------------------------------
    # Test 1: Oracle Connection
    # ---------------------------------------------------------
    print(f"--- 1. ORACLE DATABASE TEST ---")
    
    # Parse DSN to hide the password in the logs
    try:
        dsn_split = config["oracle_dsn"].split('@')
        user_part = dsn_split[0].split('/')[0]
        safe_dsn = f"{user_part}/[HIDDEN_PASSWORD]@{dsn_split[1]}" if len(dsn_split) > 1 else "[UNPARSEABLE DSN]"
    except Exception:
        safe_dsn = "Could not parse DSN for safe logging."

    print(f" [INPUT] Attempting to connect with DSN: {safe_dsn}")
    
    try:
        oracle_conn = oracledb.connect(config["oracle_dsn"])
        db_version = oracle_conn.version
        oracle_conn.close()
        print(f" [OUTPUT] 🟢 SUCCESS! Connected to Oracle Database (Version: {db_version})\n")
    except Exception as e:
        err_msg = f"Oracle Error ({type(e).__name__}): {str(e)}"
        print(f" [OUTPUT] 🔴 FAILURE! {err_msg}\n")
        errors_found.append(err_msg)

    # ---------------------------------------------------------
    # Test 2: Neo4j Connection
    # ---------------------------------------------------------
    print(f"--- 2. NEO4J GRAPH DATABASE TEST ---")
    
    uri = config["neo4j_uri"]
    user = config["neo4j_auth"][0]
    
    print(f" [INPUT] Protocol & Host: {uri}")
    print(f" [INPUT] Authenticating as User: '{user}' (Password: [HIDDEN])")
    
    try:
        with GraphDatabase.driver(uri, auth=config["neo4j_auth"]) as driver:
            # verify_connectivity raises an error if it fails
            driver.verify_connectivity()
            
            # If successful, let's run a tiny query to get the server info as proof
            with driver.session() as session:
                result = session.run("RETURN 'Active' AS status")
                status = result.single()["status"]
                
        print(f" [OUTPUT] 🟢 SUCCESS! Handshake complete. Session Test Status: {status}\n")
    except Exception as e:
        err_msg = f"Neo4j Error ({type(e).__name__}): {str(e)}"
        print(f" [OUTPUT] 🔴 FAILURE! {err_msg}\n")
        errors_found.append(err_msg)

    print(f"{'='*60}")
    
    # Evaluate final status of this branch pair
    if errors_found:
        summary = " | ".join(errors_found)
        raise RuntimeError(f"Test failed for {pair_id}. Details: {summary}")
    else:
        print(f"✅ ALL TESTS PASSED SUCCESSFULLY FOR {pair_id}!\n")


# Main DAG Definition
with DAG(
    'utility_network_connection_test', 
    default_args=default_args, 
    schedule_interval=None, 
    catchup=False,
    description='Detailed diagnostic tool to test Oracle & Neo4j configurations'
) as dag:

    for config in DB_PAIRS:
        pair_id = config['pair_id']
        
        PythonOperator(
            task_id=f"test_connection_{pair_id}",
            python_callable=verify_target_pair_connectivity,
            op_kwargs={'config': config}
        )