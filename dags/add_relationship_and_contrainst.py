from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from neo4j import GraphDatabase

# ==========================================
# 1. CẤU HÌNH THÔNG TIN KẾT NỐI NEO4J
# ==========================================
NEO4J_INSTANCES = [
    {
        "name": "DB_CHI_NHANH_1",
        "uri": "neo4j://100.88.21.81:7689", 
        "user": "neo4j",
        "password": "Newpassword"
    },
    {
        "name": "DB_CHI_NHANH_2",
        "uri": "neo4j://100.76.74.97:7687",
        "user": "neo4j",
        "password": "Password!1"
    }
]

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

# ==========================================
# 2. HÀM TRỢ GIÚP (DRY PRINCIPLE)
# ==========================================
def execute_query_on_all_dbs(query, description):
    """Hàm chạy Cypher Auto-commit (Bắt buộc để chạy được CALL IN TRANSACTIONS)"""
    for db in NEO4J_INSTANCES:
        try:
            # Sử dụng context manager 'with' cho driver để tự động giải phóng cổng kết nối an toàn
            with GraphDatabase.driver(db["uri"], auth=(db["user"], db["password"])) as driver:
                with driver.session() as session:
                    print(f"[{db['name']}] Đang thực hiện tác vụ: {description}...")
                    result = session.run(query)
                    result.consume()  # Ép Airflow đợi server Neo4j xử lý xong hoàn toàn tất cả các lô
                    print(f"[{db['name']}] Thành công: {description}")
        except Exception as e:
            print(f"[{db['name']}] LỖI NGHIÊM TRỌNG TẠI BƯỚC '{description}': {e}")
            raise e

# ==========================================
# 3. ĐỊNH NGHĨA LOGIC CÁC TÁC VỤ
# ==========================================

def init_constraints_and_indexes():
    """Khởi tạo toàn bộ Unique Constraints và Indexes để tăng tốc độ MATCH cặp khóa ngoại"""
    constraints = [
        "CREATE CONSTRAINT chinhanh_pk IF NOT EXISTS FOR (n:CHINHANH) REQUIRE n.MACN IS UNIQUE",
        "CREATE CONSTRAINT khachhang_pk IF NOT EXISTS FOR (n:KHACHHANG) REQUIRE n.MAKH IS UNIQUE",
        "CREATE CONSTRAINT nhanvien_pk IF NOT EXISTS FOR (n:NHANVIEN) REQUIRE n.MANV IS UNIQUE",
        "CREATE CONSTRAINT dichvu_pk IF NOT EXISTS FOR (n:DICHVU) REQUIRE n.MADV IS UNIQUE",
        "CREATE CONSTRAINT sanpham_pk IF NOT EXISTS FOR (n:SANPHAM) REQUIRE n.MASP IS UNIQUE",
        "CREATE CONSTRAINT banbida_pk IF NOT EXISTS FOR (n:BANBIDA) REQUIRE n.MABAN IS UNIQUE",
        "CREATE CONSTRAINT hoadon_pk IF NOT EXISTS FOR (n:HOADON) REQUIRE n.MAHD IS UNIQUE",
        "CREATE CONSTRAINT cthd_pk IF NOT EXISTS FOR (n:CTHD) REQUIRE n.MACTHD IS UNIQUE"
    ]
    
    indexes = [
        "CREATE INDEX nhanvien_macn_idx IF NOT EXISTS FOR (n:NHANVIEN) ON (n.MACN)",
        "CREATE INDEX banbida_macn_idx IF NOT EXISTS FOR (n:BANBIDA) ON (n.MACN)",
        "CREATE INDEX banbida_madv_idx IF NOT EXISTS FOR (n:BANBIDA) ON (n.MADV)",
        "CREATE INDEX hoadon_manv_idx IF NOT EXISTS FOR (n:HOADON) ON (n.MANV)",
        "CREATE INDEX hoadon_maban_idx IF NOT EXISTS FOR (n:HOADON) ON (n.MABAN)",
        "CREATE INDEX hoadon_makh_idx IF NOT EXISTS FOR (n:HOADON) ON (n.MAKH)",
        "CREATE INDEX hoadon_macn_idx IF NOT EXISTS FOR (n:HOADON) ON (n.MACN)",
        "CREATE INDEX cthd_mahd_idx IF NOT EXISTS FOR (n:CTHD) ON (n.MAHD)",
        "CREATE INDEX cthd_masp_idx IF NOT EXISTS FOR (n:CTHD) ON (n.MASP)",
        "CREATE INDEX khoql_macn_idx IF NOT EXISTS FOR (n:KHO_QUANLY) ON (n.MACN)",
        "CREATE INDEX khoql_masp_idx IF NOT EXISTS FOR (n:KHO_QUANLY) ON (n.MASP)",
        "CREATE INDEX khonv_macn_idx IF NOT EXISTS FOR (n:KHO_NVBH) ON (n.MACN)",
        "CREATE INDEX khonv_masp_idx IF NOT EXISTS FOR (n:KHO_NVBH) ON (n.MASP)"
    ]
    
    for c in constraints:
        execute_query_on_all_dbs(c, f"Cài đặt ràng buộc dữ liệu: {c}")
    for i in indexes:
        execute_query_on_all_dbs(i, f"Tạo mục lục tìm kiếm: {i}")

def link_infrastructure():
    """Liên kết Bàn Bida với Chi Nhánh và Dịch vụ đi kèm"""
    q1 = """
    MATCH (b:BANBIDA) WHERE b.MACN IS NOT NULL AND NOT (b)-[:THUOC_CHINHANH]->()
    CALL { WITH b MATCH (cn:CHINHANH {MACN: b.MACN}) MERGE (b)-[:THUOC_CHINHANH]->(cn) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q1, "Nối kết cấu hạ tầng: BANBIDA -> CHINHANH")
    
    q2 = """
    MATCH (b:BANBIDA) WHERE b.MADV IS NOT NULL AND NOT (b)-[:SUDUNG_DV]->()
    CALL { WITH b MATCH (dv:DICHVU {MADV: b.MADV}) MERGE (b)-[:SUDUNG_DV]->(dv) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q2, "Nối kết cấu hạ tầng: BANBIDA -> DICHVU")

def link_hr_and_orders():
    """Liên kết Nhân sự và các dữ liệu liên quan đến luồng Hóa đơn phát sinh tại bàn bida"""
    q1 = """
    MATCH (nv:NHANVIEN) WHERE nv.MACN IS NOT NULL AND NOT (nv)-[:LAM_TAI]->()
    CALL { WITH nv MATCH (cn:CHINHANH {MACN: nv.MACN}) MERGE (nv)-[:LAM_TAI]->(cn) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q1, "Liên kết Nhân viên với Chi nhánh gốc")
    
    q2 = """
    MATCH (hd:HOADON) WHERE hd.MANV IS NOT NULL AND NOT (hd)-[:LAP_BOI]->()
    CALL { WITH hd MATCH (nv:NHANVIEN {MANV: hd.MANV}) MERGE (hd)-[:LAP_BOI]->(nv) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q2, "Liên kết Hóa đơn với Nhân viên thu ngân")
    
    q3 = """
    MATCH (hd:HOADON) WHERE hd.MABAN IS NOT NULL AND NOT (hd)-[:CHOI_TAI]->()
    CALL { WITH hd MATCH (b:BANBIDA {MABAN: hd.MABAN}) MERGE (hd)-[:CHOI_TAI]->(b) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q3, "Liên kết Hóa đơn về vị trí Bàn Bida khách chơi")
    
    q4 = """
    MATCH (hd:HOADON) WHERE hd.MAKH IS NOT NULL AND NOT (hd)-[:CUA_KHACH]->()
    CALL { WITH hd MATCH (kh:KHACHHANG {MAKH: hd.MAKH}) MERGE (hd)-[:CUA_KHACH]->(kh) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q4, "Liên kết Hóa đơn với thành viên Khách hàng")
    
    q5 = """
    MATCH (hd:HOADON) WHERE hd.MACN IS NOT NULL AND NOT (hd)-[:THUOC_CN]->()
    CALL { WITH hd MATCH (cn:CHINHANH {MACN: hd.MACN}) MERGE (hd)-[:THUOC_CN]->(cn) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q5, "Xác định cơ sở hạch toán: HOADON -> CHINHANH")

def link_cthd_relationships():
    """TÁC VỤ TRỌNG TÂM: Xử lý chia gói cuốn chiếu 5.000 dòng để triệt tiêu lỗi RAM (OOM)"""
    q1 = """
    MATCH (ct:CTHD) WHERE ct.MAHD IS NOT NULL AND NOT (ct)-[:THUOC_HOADON]->()
    CALL { WITH ct MATCH (hd:HOADON {MAHD: ct.MAHD}) MERGE (ct)-[:THUOC_HOADON]->(hd) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q1, "Liên kết gia tăng: CTHD -> HOADON (Batching)")
    
    q2 = """
    MATCH (ct:CTHD) WHERE ct.MASP IS NOT NULL AND NOT (ct)-[:CO_SANPHAM]->()
    CALL { WITH ct MATCH (sp:SANPHAM {MASP: ct.MASP}) MERGE (ct)-[:CO_SANPHAM]->(sp) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q2, "Liên kết gia tăng: CTHD -> SANPHAM (Batching)")

def link_inventory():
    """Liên kết luồng dữ liệu kho quản lý tổng và kho bán lẻ của nhân viên phục vụ"""
    q1 = """
    MATCH (k:KHO_QUANLY) WHERE k.MACN IS NOT NULL AND NOT (k)-[:THUOC_KHO_CN]->()
    CALL { WITH k MATCH (cn:CHINHANH {MACN: k.MACN}) MERGE (k)-[:THUOC_KHO_CN]->(cn) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q1, "Liên kết KHO_QUANLY -> CHINHANH")
    
    q2 = """
    MATCH (k:KHO_QUANLY) WHERE k.MASP IS NOT NULL AND NOT (k)-[:QUAN_LY_SP]->()
    CALL { WITH k MATCH (sp:SANPHAM {MASP: k.MASP}) MERGE (k)-[:QUAN_LY_SP]->(sp) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q2, "Liên kết KHO_QUANLY -> SANPHAM")
    
    q3 = """
    MATCH (k:KHO_NVBH) WHERE k.MACN IS NOT NULL AND NOT (k)-[:THUOC_KHO_NV]->()
    CALL { WITH k MATCH (cn:CHINHANH {MACN: k.MACN}) MERGE (k)-[:THUOC_KHO_NV]->(cn) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q3, "Liên kết KHO_NVBH -> CHINHANH")
    
    q4 = """
    MATCH (k:KHO_NVBH) WHERE k.MASP IS NOT NULL AND NOT (k)-[:BAN_SP]->()
    CALL { WITH k MATCH (sp:SANPHAM {MASP: k.MASP}) MERGE (k)-[:BAN_SP]->(sp) } IN TRANSACTIONS OF 5000 ROWS
    """
    execute_query_on_all_dbs(q4, "Liên kết KHO_NVBH -> SANPHAM")


# ==========================================
# 4. KHỞI TẠO VÀ ĐIỀU PHỐI WORKFLOW PIPELINE
# ==========================================
with DAG(
    'neo4j_multi_database_linking_workflow',
    default_args=default_args,
    description='Pipeline xử lý đồ thị bida phân cấp lớn - Cơ chế chống tràn bộ nhớ',
    schedule_interval=None,
    catchup=False,
    tags=['neo4j', 'production_ready', 'incremental_update']
) as dag:

    task_init_schema = PythonOperator(task_id='init_constraints_and_indexes', python_callable=init_constraints_and_indexes)
    task_link_infra = PythonOperator(task_id='link_infrastructure', python_callable=link_infrastructure)
    task_link_hr_orders = PythonOperator(task_id='link_hr_and_orders', python_callable=link_hr_and_orders)
    task_link_cthd = PythonOperator(task_id='link_cthd_relationships', python_callable=link_cthd_relationships)
    task_link_inventory = PythonOperator(task_id='link_inventory', python_callable=link_inventory)

    # Khởi động tuần tự theo cây phụ thuộc tuyến tính
    task_init_schema >> task_link_infra >> task_link_hr_orders >> task_link_cthd >> task_link_inventory