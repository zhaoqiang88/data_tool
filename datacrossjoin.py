import csv
import os
import tempfile
from pathlib import Path
import pandas as pd
from tqdm import tqdm
import time
import traceback

# ======================
# 【配置：完全按你要求】
# 1.csv 有表头，从第二行开始
# 2.csv、3.csv 无表头
# ======================
FILE_CONFIG = [
    # (文件, ID类型, ID列, 分隔符, 编码, 保留列, 是否有表头, 跳过几行)
    ("1.csv", "index", 0, ",", "utf-8",  [0,1,2,3], True,  0),   # 有表头，从第二行读
    ("2.csv", "index", 1, ",", "gbk",    [0,1,5], False, 0),   # 无表头
    ("3.csv", "index", 2, ",", "gb2312",  [0,1,2,5], False, 0), # 无表头
]

FINAL_KEY = "user_id"
OUTPUT_FILE = "final_result.csv"
AGG_OUTPUT_FILE = "final_aggregated.csv"

CHUNK_SIZE = 100000
LEFT_MAIN_FILE = "1.csv"

# ======================
# 聚合配置
# ======================
GROUP_BY_COLS = ["1_col_3"]
AGG_CONFIG = {
    
    "2_col_0": ["count"],
    "2_col_5": ["sum", "mean"],
    "3_col_0": ["count"],
    "3_col_1": ["count", "sum"],
    "3_col_5": ["count","sum","mean"]
}

# ======================
# 工具函数
# ======================
def get_file_lines(fname, enc="utf-8"):
    try:
        with open(fname, encoding=enc) as f:
            return sum(1 for _ in f)
    except Exception:
        return 1000000

# ======================
# 【已修复】统一列名：无论有无表头，全部重命名为 col_0, col_1...
# ======================
def load_whitelist():
    print("🔍 读取主文件并构建白名单...")
    main_cfg = next(c for c in FILE_CONFIG if c[0] == LEFT_MAIN_FILE)
    fname, key_type, key_val, sep, enc, _, has_header, skip_rows = main_cfg

    white_set = set()
    total = get_file_lines(fname, enc)

    with tqdm(total=total, desc="加载白名单", unit="行", mininterval=0.1) as pbar:
        for chunk in pd.read_csv(
            fname,
            chunksize=CHUNK_SIZE,
            encoding=enc,
            sep=sep,
            header=0 if has_header else None,
            skiprows=skip_rows,
            engine="python"
        ):
            # ======================
            # 【核心修复】强制统一列名为 col_0, col_1, col_2...
            # 无论有无表头，全部重命名！
            # ======================
            chunk.columns = [f"col_{i}" for i in range(chunk.shape[1])]

            # 读取ID
            ids = chunk[f"col_{key_val}"].astype(str).str.strip()
            white_set.update(ids.dropna())
            pbar.update(len(chunk))

    print(f"✅ 白名单完成，共 {len(white_set)} 个ID\n")
    return white_set

# ======================
# 处理文件（统一列名逻辑）
# ======================
def process_file(cfg, whitelist):
    fname, key_type, key_val, sep, enc, keep_cols, has_header, skip_rows = cfg
    prefix = Path(fname).stem
    tmp = tempfile.mktemp(suffix=".csv")
    first = True
    is_main = (fname == LEFT_MAIN_FILE)

    print(f"📂 处理 {fname} (表头={has_header}, 跳过={skip_rows}行)")
    total_lines = get_file_lines(fname, enc)

    with tqdm(total=total_lines, desc=f"处理 {fname}", unit="行", mininterval=0.1) as pbar:
        for chunk in pd.read_csv(
            fname,
            chunksize=CHUNK_SIZE,
            encoding=enc,
            sep=sep,
            header=0 if has_header else None,
            skiprows=skip_rows,
            engine="python"
        ):
            # ======================
            # 【统一】全部重命名为 col_0, col_1...
            # ======================
            chunk.columns = [f"col_{i}" for i in range(chunk.shape[1])]

            use_cols = [f"col_{c}" for c in keep_cols]
            chunk = chunk[use_cols]

            id_ser = chunk[f"col_{key_val}"].astype(str).str.strip()
            if not is_main:
                chunk = chunk[id_ser.isin(whitelist)]

            chunk.rename(columns={f"col_{key_val}": FINAL_KEY}, inplace=True)
            chunk.columns = [f"{prefix}_{c}" if c != FINAL_KEY else c for c in chunk.columns]
            chunk.sort_values(FINAL_KEY, inplace=True, ignore_index=True)

            chunk.to_csv(tmp, mode="w" if first else "a", header=first, index=False, encoding="utf-8")
            first = False
            pbar.update(len(chunk))

    return tmp

# ======================
# 左连接（已修复）
# ======================
def left_join_all(temp_files, file_list):
    readers, fps = [], []
    f_idx = {f: i for i, f in enumerate(file_list)}
    main_idx = f_idx[LEFT_MAIN_FILE]

    for f in temp_files:
        fp = open(f, "r", encoding="utf-8")
        readers.append(csv.DictReader(fp))
        fps.append(fp)

    row_buf = [next(r, None) for r in readers]
    out = open(OUTPUT_FILE, "w", newline="", encoding="utf-8")
    writer = None
    total = get_file_lines(temp_files[main_idx], enc="utf-8")

    print("\n🚀 左连接中...")
    with tqdm(total=total, desc="合并") as pbar:
        while row_buf[main_idx]:
            cid = row_buf[main_idx][FINAL_KEY].strip()
            row = row_buf[main_idx].copy()

            for i in range(len(readers)):
                if i == main_idx: continue
                while row_buf[i] and row_buf[i][FINAL_KEY].strip() < cid:
                    row_buf[i] = next(readers[i], None)
                if row_buf[i] and row_buf[i][FINAL_KEY].strip() == cid:
                    row.update(row_buf[i])

            if not writer:
                writer = csv.DictWriter(out, fieldnames=row.keys())
                writer.writeheader()
            writer.writerow(row)

            row_buf[main_idx] = next(readers[main_idx], None)
            pbar.update(1)

    for fp in fps: fp.close()
    out.close()
    print("✅ 左连接完成")

# ======================
# 聚合 + 空值→其他
# ======================
def pandas_aggregate():
    print("\n📦 读取合并数据...")
    df_list = []
    total = get_file_lines(OUTPUT_FILE)

    with tqdm(total=total, desc="读取数据") as pbar:
        for chunk in pd.read_csv(OUTPUT_FILE, chunksize=CHUNK_SIZE):
            df_list.append(chunk)
            pbar.update(len(chunk))

    df = pd.concat(df_list, ignore_index=True)
    print(f"✅ 数据加载完成，共 {len(df)} 行")

    # 空值 → 其他
    print("🔧 空值填充为：其他")
    #for col in df.columns:
    #    if col.isin(GROUP_BY_COLS):
    #        df[col] = df[col].replace({"": None, "nan": None, "NaN": None}).fillna("其他")
    
    df[GROUP_BY_COLS] = df[GROUP_BY_COLS].replace({"": None, "nan": None, "NaN": None}).fillna("其他")
    print(df)
    # 聚合
    print("🔧 分组聚合中...")
    agg_result = df.groupby(GROUP_BY_COLS, as_index=False).agg(AGG_CONFIG)
    agg_result.columns = [f"{col}_{func}" for col, func in agg_result.columns]
    agg_result.to_csv(AGG_OUTPUT_FILE, index=False, encoding="utf-8")

    print(f"✅ 聚合完成：{AGG_OUTPUT_FILE}")

# ======================
# 主程序
# ======================
if __name__ == "__main__":
    print("=" * 70)
    print("    终极修复版：统一列名 + 表头支持 + 白名单正常 + 空值处理")
    print("=" * 70)

    temp_files = []
    try:
        whitelist = load_whitelist()
        file_list = [c[0] for c in FILE_CONFIG]

        for cfg in FILE_CONFIG:
            temp_files.append(process_file(cfg, whitelist))

        left_join_all(temp_files, file_list)
        pandas_aggregate()

        print("\n🎉 全部完成！")
    except Exception as e:
        traceback.print_exc()
    finally:
        for f in temp_files:
            try: os.remove(f)
            except: pass