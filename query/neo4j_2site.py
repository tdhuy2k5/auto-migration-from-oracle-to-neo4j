import time
from neo4j import GraphDatabase

def get_total_db_hits(profile_node):
    """Hàm đệ quy gom DB Hits từ cây PROFILE"""
    if not profile_node: 
        return 0
    hits = getattr(profile_node, 'db_hits', 0)
    if hits == 0 and isinstance(profile_node, dict):
        hits = profile_node.get('dbHits', 0)
        
    children = getattr(profile_node, 'children', [])
    if not children and isinstance(profile_node, dict):
        children = profile_node.get('children', [])
        
    for child in children:
        hits += get_total_db_hits(child)
    return hits

def run_autotrace_benchmark(site_name, uri, user, pwd):
    cypher_query = """PROFILE MATCH (cn:CHINHANH)-[:THUOC_CN]-(hd:HOADON)-[:LAP_BOI]-(nv:NHANVIEN)
    MATCH (hd)-[:CUA_KHACH]-(kh:KHACHHANG)
    MATCH (hd)-[:THUOC_HOADON]-(ct:CTHD)-[:CO_SANPHAM]-(sp:SANPHAM)
    RETURN 
        hd.MAHD AS MaHoaDon,
        cn.MACN AS MaChiNhanh,
        nv.MANV AS MaNhanVienLap,
        kh.MAKH AS MaKhachHang,
        COUNT(DISTINCT sp) AS SoChungLoaiSanPham,
        SUM(ct.SOLUONG * ct.DONGIA) AS TongTienHoaDon
    ORDER BY TongTienHoaDon DESC
    LIMIT 100
    """
    
    try:
        with GraphDatabase.driver(uri, auth=(user, pwd), connection_timeout=5.0) as driver:
            records, summary, keys = driver.execute_query(cypher_query, timeout=40.0)
        
        # BÓC TÁCH MÈTRIC CHUẨN AUTOTRACE
        db_work_time = summary.result_available_after  # Thời gian Server chạy Query (ms)
        network_stream_time = summary.result_consumed_after # Thời gian streaming qua mạng về client (ms)
        total_wall_time = db_work_time + network_stream_time
        
        profile = summary.profile
        db_hits = get_total_db_hits(profile) if profile else 0
        
        return {
            "Site": site_name,
            "Status": "SUCCESS",
            "Metrics": {
                "db_time_ms": db_work_time,
                "net_time_ms": network_stream_time,
                "total_time_ms": total_wall_time,
                "db_hits": db_hits,
                "rows_processed": len(records)
            }
        }
    except Exception as e:
        return {"Site": site_name, "Status": f"FAIL ({str(e)[:15]})", "Metrics": None}

def print_oracle_style_autotrace(result):
    """Hàm format đầu ra clone y hệt bảng dữ liệu thống kê của Oracle Autotrace"""
    print(f"\nAutotrace Statistics Report for: {result['Site']}")
    print("-" * 65)
    
    if result['Status'] != "SUCCESS":
        print(f" Query execution failed: {result['Status']}")
        print("-" * 65)
        return

    m = result['Metrics']
    # Định dạng các hàng giống hệt thông số trace hệ thống của Oracle
    stats = [
        (f"{m['total_time_ms']:,}  elapsed time (ms)", "Tổng thời gian phản hồi toàn trình"),
        (f"{m['db_time_ms']:,}  CPU/DB execution time (ms)", "Thời gian xử lý thuật toán tại Server"),
        (f"{m['net_time_ms']:,}  SQL*Net roundtrips/stream time (ms)", "Thời gian đóng gói & truyền tải qua mạng"),
        (f"{m['db_hits']:,}  consistent gets (DB Hits)", "Số thực thể/liên kết hệ thống đã truy vết"),
        (f"{m['rows_processed']:,}  rows processed", "Số lượng bản ghi trả về cho Client")
    ]
    
    for stat_line, description in stats:
        print(f"      {stat_line:<45} | {description}")
    print("-" * 65)

if __name__ == "__main__":
    # Cấu hình IP của bạn
    res1 = run_autotrace_benchmark("Neo4j - Site 1 (Remote)", "bolt://100.88.21.81:7689", "neo4j", "Newpassword")
    res2 = run_autotrace_benchmark("Neo4j - Site 2 (Remote)", "bolt://100.76.74.97:7687", "neo4j", "Password!1")
    
    print("="*80)
    print(f"{'ORACLE AUTOTRACE SIMULATION FOR NEO4J MIGRATION':^80}")
    print("="*80)
    
    print_oracle_style_autotrace(res1)
    print_oracle_style_autotrace(res2)