"""pycmor overview figure: python ecearth4/figures/pycmor_overview.py writes pycmor_overview.svg and .png next to it.

Coordinates are points (1/72 in) from the top left, so the font sizes and the box positions share one unit.
"""

import pathlib

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402
from matplotlib.textpath import TextPath  # noqa: E402

W, H = 795.6, 469.0
TITLE, HEAD, BODY, STEP = 15.0, 11.0, 8.6, 6.8  # font sizes
GAP = "      "

# (x0, y0, x1, y1, fill, title, body lines)
BOXES = [
    (
        22.8,
        56.0,
        170.1,
        191.3,
        "#dbe9f6",
        "Model output",
        ["FESOM (unstructured)", "NEMO / SI3 (XIOS, eORCA)", "OpenIFS (reduced Gaussian)", "LPJ-GUESS (.out, .gz)"],
    ),
    (
        207.0,
        56.0,
        359.9,
        191.3,
        "#fdebc8",
        "YAML config",
        ["general, pycmor", "pipelines (steps)", "rules (inputs, variable)", "inherit (shared attrs)"],
    ),
    (
        396.7,
        56.0,
        544.0,
        191.3,
        "#d9efd9",
        "CMORizer",
        ["loads + validates config", "builds Rules + Pipelines", "Dask cluster:", "local / slurm / ssh_tunnel"],
    ),
    (
        580.8,
        56.0,
        772.8,
        191.3,
        "#fdebc8",
        "Data request + CVs",
        ["CMIP7 DReq metadata.json", "CMIP7-CVs, tables", "compound names", "(DataRequestVariable)"],
    ),
    (22.8, 222.3, 544.0, 340.9, "#e8dff3", "Rule pipeline (one per CMOR variable)", []),
    (
        580.8,
        222.3,
        772.8,
        340.9,
        "#f6d9d9",
        "CMOR output",
        [
            "<var>_<table>_<source>_...nc",
            "CF dims, bounds, grid_label",
            "global attributes (CMIP7)",
            "pycmor-out/<exp>/...",
        ],
    ),
    (
        22.8,
        366.5,
        772.8,
        451.8,
        "#eeeeee",
        "EC-Earth4 layer (ecearth4/)",
        [
            "env_mn5.sh: pixi env, cmip7-cmor-common, cdo, DReq metadata"
            + GAP
            + "run.sh plan|run <case> <exp>: renders <case>.yaml.in, runs pycmor process",
            "cases: nemo_core, oifs_core, nemo_repro, oifs_repro, lpjg_carbon, lpjg_yearly"
            + GAP
            + "checks: check_remap.py, check_interp.py, check_cdo.py (reduced to regular)",
            "remap_conservative (LPJ-GUESS): pycdo (default), numpy or cdo_weights"
            + GAP
            + "remap checks: check_remapcon.py, compare_remap_methods.py"
            + GAP
            + "nc_summary.py",
        ],
    ),
]
STEPS = [
    ["gather_inputs", "open_mfdataset"],
    ["get_variable"],
    ["custom steps", "orca_grid,", "reduced_to_regular,", "remap_conservative"],
    ["timeavg,", "time bounds"],
    ["unit", "conversion"],
    ["global + variable", "attributes"],
    ["map_dimensions"],
    ["save_dataset"],
]
STEP_Y0, STEP_Y1, STEP_PAD = 267.2, 329.3, 3.0
# (x0, y0, x1, y1, label, label x, label baseline y)
ARROWS = [
    (171.0, 123.6, 204.6, 123.6, "", 0, 0),
    (360.7, 123.6, 394.3, 123.6, "", 0, 0),
    (579.9, 123.6, 546.3, 123.6, "", 0, 0),
    (96.5, 203.0, 96.5, 220.0, "inputs", 96.5, 199.5),
    (468.4, 190.7, 345.3, 222.6, "rules", 405.0, 199.5),
    (671.2, 203.0, 671.2, 220.0, "attributes", 671.2, 199.5),
    (544.9, 281.6, 578.5, 281.6, "", 0, 0),
    (397.8, 365.6, 397.8, 343.3, "", 0, 0),
]


def _box(ax, x0, y0, x1, y1, fill, edge="#555555", lw=1.0):
    ax.add_patch(
        FancyBboxPatch((x0, y0), x1 - x0, y1 - y0, boxstyle="round,pad=0,rounding_size=5", fc=fill, ec=edge, lw=lw)
    )


def _lines(ax, x, y, lines, size, step):
    for i, s in enumerate(lines):
        ax.text(x, y + i * step, s, size=size, ha="center", va="baseline")


def main():
    fig = plt.figure(figsize=(W / 72, H / 72))
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(0, W)
    ax.set_ylim(H, 0)
    ax.axis("off")
    ax.text(W / 2, 30.0, "pycmor: model output to CMIP7-compliant NetCDF", size=TITLE, weight="bold", ha="center")
    for x0, y0, x1, y1, fill, title, body in BOXES:
        _box(ax, x0, y0, x1, y1, fill)
        ax.text((x0 + x1) / 2, y0 + 21.7, title, size=HEAD, weight="bold", ha="center", va="baseline")
        _lines(ax, (x0 + x1) / 2, y0 + 42.3, body, BODY, 10.6)

    # step boxes as wide as their text, spread evenly over the pipeline box
    px0, px1 = BOXES[4][0] + 11.7, BOXES[4][2] - 11.7
    widths = [max(TextPath((0, 0), s, size=STEP).get_extents().width for s in lines) + 2 * STEP_PAD for lines in STEPS]
    gap = (px1 - px0 - sum(widths)) / (len(STEPS) - 1)
    x = px0
    ymid = (STEP_Y0 + STEP_Y1) / 2
    for i, (lines, w) in enumerate(zip(STEPS, widths)):
        _box(ax, x, STEP_Y0, x + w, STEP_Y1, "#ffffff", edge="#777777", lw=0.8)
        _lines(ax, x + w / 2, ymid + 2.5 - 4.15 * (len(lines) - 1), lines, STEP, 8.3)
        if i:
            ax.add_patch(
                FancyArrowPatch((x - gap, ymid), (x, ymid), arrowstyle="-|>", mutation_scale=6, color="#555555", lw=0.9)
            )
        x += w + gap

    for x0, y0, x1, y1, label, lx, ly in ARROWS:
        ax.add_patch(FancyArrowPatch((x0, y0), (x1, y1), arrowstyle="-|>", mutation_scale=12, color="#333333", lw=1.3))
        if label:
            ax.text(lx, ly, label, size=BODY, ha="center", va="baseline", color="#333333")

    out = pathlib.Path(__file__).with_suffix("")
    fig.savefig(out.with_suffix(".svg"))
    fig.savefig(out.with_suffix(".png"), dpi=170)


if __name__ == "__main__":
    main()
