import os
import pandas as pd
import matplotlib.pyplot as plt
import numpy as np

PROJECT_ROOT = os.path.dirname(os.path.abspath(__file__))
RESULTS_DIR = os.path.join(PROJECT_ROOT, "results")
CHARTS_DIR = os.path.join(RESULTS_DIR, "charts")

os.makedirs(RESULTS_DIR, exist_ok=True)
os.makedirs(CHARTS_DIR, exist_ok=True)

# Benchmark results file
BENCHMARK_FILE = os.path.join(
    RESULTS_DIR,
    "benchmark_results_repeated.csv"
)

if not os.path.exists(BENCHMARK_FILE):
    raise FileNotFoundError(
        f"Benchmark results file not found:\n{BENCHMARK_FILE}\n\n"
        "Please run benchmarking.py first."
    )

df = pd.read_csv(BENCHMARK_FILE)

print("=" * 60)
print("VISUALIZATION GENERATOR")
print("=" * 60)

print(f"\nProject directory: {PROJECT_ROOT}")
print(f"Results directory: {RESULTS_DIR}")
print(f"Charts directory: {CHARTS_DIR}")
print(f"Benchmark file: {BENCHMARK_FILE}")

print("\nBenchmark data:")
print(df.to_string(index=False))


sizes = df["data_size"].astype(int).values

batch_means = df["batch_mean"].astype(float).values
batch_stds = df["batch_std"].astype(float).values

realtime_means = df["realtime_mean"].astype(float).values
realtime_stds = df["realtime_std"].astype(float).values

batch_throughput = sizes / batch_means
realtime_throughput = sizes / realtime_means

fig, ax = plt.subplots(figsize=(10, 6))

x = np.arange(len(sizes))
width = 0.35

bars1 = ax.bar(
    x - width / 2,
    batch_means,
    width,
    yerr=batch_stds,
    capsize=5,
    label="Batch"
)

bars2 = ax.bar(
    x + width / 2,
    realtime_means,
    width,
    yerr=realtime_stds,
    capsize=5,
    label="Kafka-based Streaming"
)

ax.set_yscale("log")

ax.set_xlabel("Number of Orders", fontsize=12)
ax.set_ylabel(
    "Processing Time (seconds, log scale)",
    fontsize=12
)

ax.set_title(
    "Batch vs Kafka-based Streaming Processing Time",
    fontsize=14,
    fontweight="bold"
)

ax.set_xticks(x)
ax.set_xticklabels([f"{s:,}" for s in sizes])

ax.legend(fontsize=11)
ax.grid(axis="y", alpha=0.3)

for bar, value in zip(bars1, batch_means):
    ax.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height() * 1.15,
        f"{value:.4f}s",
        ha="center",
        va="bottom",
        fontsize=9
    )

for bar, value in zip(bars2, realtime_means):
    ax.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height() * 1.15,
        f"{value:.2f}s",
        ha="center",
        va="bottom",
        fontsize=9
    )

plt.tight_layout()

chart1 = os.path.join(
    CHARTS_DIR,
    "processing_time_comparison.png"
)

plt.savefig(
    chart1,
    dpi=200,
    bbox_inches="tight"
)

plt.close()

print(f"\nChart 1 saved: {chart1}")

fig, ax = plt.subplots(figsize=(10, 6))

ax.errorbar(
    sizes,
    batch_means,
    yerr=batch_stds,
    marker="o",
    linewidth=2,
    markersize=8,
    capsize=5,
    label="Batch"
)

ax.errorbar(
    sizes,
    realtime_means,
    yerr=realtime_stds,
    marker="s",
    linewidth=2,
    markersize=8,
    capsize=5,
    label="Kafka-based Streaming"
)

ax.set_yscale("log")

ax.set_xlabel("Number of Orders", fontsize=12)

ax.set_ylabel(
    "Processing Time (seconds, log scale)",
    fontsize=12
)

ax.set_title(
    "Scalability: Processing Time vs Data Volume",
    fontsize=14,
    fontweight="bold"
)

ax.set_xticks(sizes)
ax.set_xticklabels([f"{s:,}" for s in sizes])

ax.legend(fontsize=11)
ax.grid(alpha=0.3)

for s, value in zip(sizes, batch_means):
    ax.annotate(
        f"{value:.4f}s",
        (s, value),
        textcoords="offset points",
        xytext=(0, 10),
        ha="center",
        fontsize=9
    )

for s, value in zip(sizes, realtime_means):
    ax.annotate(
        f"{value:.2f}s",
        (s, value),
        textcoords="offset points",
        xytext=(0, -18),
        ha="center",
        fontsize=9
    )

plt.tight_layout()

chart2 = os.path.join(
    CHARTS_DIR,
    "scalability_analysis.png"
)

plt.savefig(
    chart2,
    dpi=200,
    bbox_inches="tight"
)

plt.close()

print(f"Chart 2 saved: {chart2}")

fig, ax = plt.subplots(figsize=(10, 6))

bars1 = ax.bar(
    x - width / 2,
    batch_throughput,
    width,
    label="Batch"
)

bars2 = ax.bar(
    x + width / 2,
    realtime_throughput,
    width,
    label="Kafka-based Streaming"
)

ax.set_yscale("log")

ax.set_xlabel("Number of Orders", fontsize=12)

ax.set_ylabel(
    "Orders per Second (log scale)",
    fontsize=12
)

ax.set_title(
    "Throughput Comparison: Batch vs Kafka-based Streaming",
    fontsize=14,
    fontweight="bold"
)

ax.set_xticks(x)
ax.set_xticklabels([f"{s:,}" for s in sizes])

ax.legend(fontsize=11)
ax.grid(axis="y", alpha=0.3)

for bar, value in zip(bars1, batch_throughput):
    ax.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height() * 1.15,
        f"{value:,.0f}",
        ha="center",
        va="bottom",
        fontsize=9
    )

for bar, value in zip(bars2, realtime_throughput):
    ax.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height() * 1.15,
        f"{value:,.0f}",
        ha="center",
        va="bottom",
        fontsize=9
    )

plt.tight_layout()

chart3 = os.path.join(
    CHARTS_DIR,
    "throughput_comparison.png"
)

plt.savefig(
    chart3,
    dpi=200,
    bbox_inches="tight"
)

plt.close()

print(f"Chart 3 saved: {chart3}")

ratio = realtime_means / batch_means

fig, ax = plt.subplots(figsize=(10, 6))

bars = ax.bar(
    x,
    ratio,
    width=0.55
)

ax.set_xlabel("Number of Orders", fontsize=12)

ax.set_ylabel(
    "Streaming / Batch Processing Time Ratio",
    fontsize=12
)

ax.set_title(
    "Relative Processing Time of Kafka-based Streaming vs Batch",
    fontsize=14,
    fontweight="bold"
)

ax.set_xticks(x)
ax.set_xticklabels([f"{s:,}" for s in sizes])

ax.grid(axis="y", alpha=0.3)

for bar, value in zip(bars, ratio):
    ax.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height() + max(ratio) * 0.02,
        f"{value:.1f}×",
        ha="center",
        va="bottom",
        fontsize=10
    )

plt.tight_layout()

chart4 = os.path.join(
    CHARTS_DIR,
    "processing_time_ratio.png"
)

plt.savefig(
    chart4,
    dpi=200,
    bbox_inches="tight"
)

plt.close()

print(f"Chart 4 saved: {chart4}")

print("\n" + "=" * 60)
print("ALL CHARTS GENERATED SUCCESSFULLY")
print("=" * 60)

print("\nCharts created:")

for chart in [chart1, chart2, chart3, chart4]:
    if os.path.exists(chart):
        size_kb = os.path.getsize(chart) / 1024
        print(f"✓ {os.path.basename(chart)} ({size_kb:.1f} KB)")
    else:
        print(f"✗ Missing: {chart}")

print(f"\nCharts directory:")
print(CHARTS_DIR)