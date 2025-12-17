import os
import pandas as pd
from pathlib import Path
from tqdm import tqdm
import warnings

warnings.filterwarnings('ignore')


def parquet_to_csv_recursive(source_root: str, target_root: str):
    """
    递归将source_root下所有.parquet文件转换为.csv文件，保存到target_root，保持目录结构

    Args:
        source_root: 源文件夹根路径（包含log-parquet、metric-parquet、trace-parquet的文件夹）
        target_root: 目标文件夹根路径（转换后的csv文件将保存在这里）
    """
    # 检查源文件夹是否存在
    source_path = Path(source_root)
    if not source_path.exists():
        print(f"错误：源文件夹不存在 - {source_root}")
        return

    # 创建目标文件夹（如果不存在）
    target_path = Path(target_root)
    target_path.mkdir(parents=True, exist_ok=True)
    print(f"目标文件夹已创建/存在：{target_root}")

    # 查找所有.parquet文件（递归遍历）
    parquet_files = list(source_path.rglob("*.parquet"))
    if not parquet_files:
        print("警告：未找到任何.parquet文件")
        return

    print(f"找到 {len(parquet_files)} 个.parquet文件，开始转换...")

    # 遍历所有parquet文件并转换
    success_count = 0
    fail_count = 0
    failed_files = []

    for parquet_file in tqdm(parquet_files, desc="转换进度"):
        try:
            # 计算相对路径（相对于源根目录）
            relative_path = parquet_file.relative_to(source_path)

            # 构建目标csv文件路径（替换扩展名）
            csv_filename = relative_path.with_suffix(".csv")
            csv_file_path = target_path / csv_filename

            # 创建目标文件的父目录（如果不存在）
            csv_file_path.parent.mkdir(parents=True, exist_ok=True)

            # 读取parquet文件
            df = pd.read_parquet(parquet_file, engine="auto")

            # 保存为csv文件（index=False不保存索引列）
            df.to_csv(csv_file_path, index=False, encoding="utf-8-sig")

            success_count += 1

        except Exception as e:
            fail_count += 1
            failed_files.append({
                "file": str(parquet_file),
                "error": str(e)
            })
            continue

    # 输出转换结果汇总
    print("\n" + "=" * 50)
    print(f"转换完成！")
    print(f"成功转换：{success_count} 个文件")
    print(f"转换失败：{fail_count} 个文件")

    # 如果有失败的文件，输出详细信息
    if failed_files:
        print("\n失败文件详情：")
        for idx, fail_info in enumerate(failed_files, 1):
            print(f"{idx}. 文件：{fail_info['file']}")
            print(f"   错误：{fail_info['error']}")
            print()


if __name__ == "__main__":
    # -------------------------- 请修改以下配置 --------------------------
    # 源文件夹根路径：包含 log-parquet、metric-parquet、trace-parquet 的文件夹路径
    SOURCE_ROOT = r"D:\code_storage\python\LangChainPractice\2025-06-06"  # 例如：r"D:\data\parquet_files"

    # 目标文件夹根路径：转换后的csv文件将保存在这里
    TARGET_ROOT = r"D:\code_storage\python\LangChainPractice\2025-06-06-csv"  # 例如：r"D:\data\csv_files"
    # -------------------------------------------------------------------

    # 执行转换
    parquet_to_csv_recursive(SOURCE_ROOT, TARGET_ROOT)