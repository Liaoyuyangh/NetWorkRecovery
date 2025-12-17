import numpy as np
import matplotlib.pyplot as plt
from datetime import datetime, timedelta

# 参数设置
num_points = 120
start_time = datetime.now()
time_interval = 1  # 每秒一个点

# 生成时间序列
time_series = [start_time + timedelta(seconds=i * time_interval) for i in range(num_points)]

# --- 1. 主趋势：中心50，平稳小幅波动 ---
t = np.linspace(0, 4 * np.pi, num_points)
base_trend = 50 + 3 * np.sin(t)  # 缓慢小幅波动

# --- 2. 次级扰动：自然轻微起伏 ---
secondary_wave = 2 * np.sin(10 * t + np.random.rand() * 2 * np.pi)

# --- 3. 微小随机噪声 ---
random_jitter = np.random.normal(0, 1, num_points)

# --- 4. 综合结果 ---
values = base_trend + secondary_wave + random_jitter

# --- 5. 偶尔出现大的波动 ---
for i in range(0, num_points, np.random.randint(15, 30)):
    if np.random.rand() < 0.4:  # 40%概率触发大波动
        jump = np.random.uniform(-30, 30)  # 大幅上升或下降
        end = min(num_points, i + np.random.randint(3, 6))  # 持续几个点
        values[i:end] += jump

# 限制范围 0~100
values = np.clip(values, 0, 100)

# === 输出时间-数值列表 ===
time_value_list = [
    (time_series[i].strftime("%Y-%m-%d %H:%M:%S"), round(float(values[i]), 2))
    for i in range(num_points)
]

print("=== 时间与数值列表（平稳为主，偶尔大波动） ===")
print(time_value_list)

# 绘图
plt.figure(figsize=(10, 5))
plt.plot(time_series, values, '-o', color='darkorange', linewidth=1.8, markersize=4)
plt.title("时间序列：平稳为主，偶尔大波动（中心约50，范围0~100）")
plt.xlabel("时间")
plt.ylabel("数值")
plt.grid(True, linestyle='--', alpha=0.6)
plt.tight_layout()
plt.show()
