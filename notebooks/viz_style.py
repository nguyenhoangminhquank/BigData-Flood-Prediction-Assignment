"""Kiểu biểu đồ dùng chung cho các notebook của TV2 (matplotlib)."""
import matplotlib as mpl
import matplotlib.pyplot as plt

# Bảng màu phân loại (thứ tự cố định, đã kiểm tra an toàn cho người mù màu)
BLUE, ORANGE, AQUA, YELLOW, MAGENTA, GREEN, VIOLET, RED = (
    "#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647")
SERIES = [BLUE, ORANGE, AQUA, YELLOW, MAGENTA, GREEN, VIOLET, RED]
TEXT, TEXT2, GRID, GRAY = "#191919", "#666666", "#e6e6e6", "#9c9c9c"
SEQ_BLUES = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]


def apply():
    mpl.rcParams.update({
        "figure.dpi": 110, "savefig.dpi": 150, "savefig.bbox": "tight",
        "figure.facecolor": "white", "axes.facecolor": "white",
        "font.size": 10, "axes.titlesize": 11, "axes.titleweight": "bold",
        "axes.titlelocation": "left", "axes.labelcolor": TEXT2,
        "axes.edgecolor": GRAY, "axes.linewidth": 0.8,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
        "axes.axisbelow": True, "xtick.color": TEXT2, "ytick.color": TEXT2,
        "text.color": TEXT, "legend.frameon": False,
        "lines.linewidth": 2.0, "axes.prop_cycle": mpl.cycler(color=SERIES),
    })


def save(fig, name, folder="figures"):
    import os
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, name)
    fig.savefig(path)
    return path
