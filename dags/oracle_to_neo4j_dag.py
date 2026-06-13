from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import oracledb
import pandas as pd
import gc  # Explicit Garbage Collector to clear RAM cache
import warnings
from neo4j import GraphDatabase

# Silence the SQLAlchemy database connection warnings from Pandas
warnings.filterwarnings("ignore", category=UserWarning, module="pandas")

# 1. Define your distributed network pairs map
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

default_args = {'owner': 'data_platform', 'start_date': datetime(2026, 1, 1)}

def run_pipeline_for_pair(config):
    """Executes a pure, high-speed node migration using isolated CREATE queries."""
    pair_id = config["pair_id"]
    print(f"\n{'='*70}")
    print(f"🚀 STARTING FAST NODE MIGRATION FOR PAIR: {pair_id.upper()}")
    print(f"{'='*70}\n")
    
    # Connectors
    oracle_conn = oracledb.connect(config["oracle_dsn"])
    neo4j_driver = GraphDatabase.driver(config["neo4j_uri"], auth=config["neo4j_auth"])
    schema = config["oracle_schema"]
    
    # Memory chunk profile configuration
    CHUNK_SIZE = 5000  
    
    # Step 1: Discover Tables
    print(f"🔍 [STEP 1] Fetching table names from Oracle owner schema: '{schema}'...")
    tables_df = pd.read_sql(f"SELECT TABLE_NAME FROM ALL_TABLES WHERE OWNER = '{schema}'", con=oracle_conn)
    print(f"📊 Total tables discovered: {len(tables_df)}\n")
    
    with neo4j_driver.session() as session:
        # Step 2: Extract & Bulk Create Isolated Nodes
        print(f"📦 [STEP 2] Migrating tables as Isolated Graph Nodes...")
        
        for idx, table in enumerate(tables_df['TABLE_NAME'], 1):
            print(f"\n👉 [{idx}/{len(tables_df)}] XỬ LÝ BẢNG: {schema}.{table}")
            
            # Pure blind append query—no MERGE, no NULL constraint checks, no failures
            batch_query = f"""
                UNWIND $batch AS row
                CREATE (n:{table})
                SET n = row
            """
            
            print(f"   📥 [DATA EXTRACT & STREAMING] Đang stream dữ liệu qua chunks...")
            data_chunks = pd.read_sql(f"SELECT * FROM {schema}.{table}", con=oracle_conn, chunksize=CHUNK_SIZE)
            
            total_records_processed = 0
            for chunk_df in data_chunks:
                if chunk_df.empty:
                    continue

                # Convert Dates/Objects to strings systematically to avoid Neo4j driver crashes
                for col in chunk_df.columns:
                    if chunk_df[col].dtype == 'object' or pd.api.types.is_datetime64_any_dtype(chunk_df[col]):
                        # Normalize string values to prevent casting formatting bugs (.0 decimal extensions)
                        chunk_df[col] = chunk_df[col].astype(str).str.replace(r'\.0$', '', regex=True)
                        chunk_df[col] = chunk_df[col].replace({'None': None, 'NaT': None, 'nan': None, 'NULL': None, 'null': None})

                # Convert NaN/NaT objects cleanly back into Python native None types
                chunk_df = chunk_df.where(pd.notnull(chunk_df), None)
                records = chunk_df.to_dict(orient="records")
                
                # Submit current chunk to Neo4j
                session.run(batch_query, batch=records)
                total_records_processed += len(records)
                
                # Immediate cache teardown for the current chunk iteration
                del records
                del chunk_df
                gc.collect()

            print(f"   🟢 [SUCCESS] Đã chèn thành công {total_records_processed} isolated nodes từ bảng '{table}'.")
            
        # Cleanup root tracking components
        del tables_df
        gc.collect()

    neo4j_driver.close()
    oracle_conn.close()
    print(f"\n{'='*70}")
    print(f"🏁 FINISHED FAST NODE MIGRATION FOR PAIR: {pair_id.upper()}")
    print(f"{'='*70}\n")


# Main DAG Orchestration Generator Loop
with DAG('distributed_oracle_to_neo4j', default_args=default_args, schedule_interval=None, catchup=False) as dag:
    for config in DB_PAIRS:
        task = PythonOperator(
            task_id=f"sync_pipeline_{config['pair_id']}",
            python_callable=run_pipeline_for_pair,
            op_kwargs={'config': config}
        )