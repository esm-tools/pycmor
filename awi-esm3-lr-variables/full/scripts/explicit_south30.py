"""Write optional 30°S–90°S deliveries beside their checked global equivalents."""
from datetime import datetime, timezone
from pathlib import Path
import sys
from types import SimpleNamespace
import uuid

import netCDF4
import numpy as np
import yaml

REGION = "30S-90S"
SALINITY_MEAN = "ocean.sos.tavg-u-hm-sea.mon.30S-90S"
# Registered 30S-90S grid of a global grid, for products computed on their
# own rather than cut from a global file: the 30S-90S mean is one cell, g015,
# not g010 (one global cell, which COORD011 flags for region 30S-90S).
REGIONAL_GRID = {"g010": "g015"}


def add_tasks(tasks, rows, campaign, digest):
    """Only expand equivalences established by the pinned request and the planner."""
    indexed = {t["key"]: t for t in tasks}
    for row in rows:
        compound = row["compound"]
        parent = row.get("equivalent_compound")
        if not parent or not compound.endswith("." + REGION):
            continue
        source_key = f"{row['year']}__{parent}"
        source = indexed.get(source_key)
        if source is None:
            continue
        key = f"{row['year']}__{compound}"
        target = campaign / "recipes" / (key + ".yaml")
        doc = yaml.safe_load(Path(source["recipe"]).read_text())
        for rule in doc["rules"]:
            rule["compound_name"] = compound
            if compound == SALINITY_MEAN:
                rule["south30_surface_mean"] = True
                label = rule.get("grid_label", doc["inherit"].get("grid_label"))
                rule["grid_label"] = REGIONAL_GRID.get(label, label)
        target.write_text(yaml.safe_dump(doc, sort_keys=False))
        task = dict(source, key=key, compound=compound, regional_source_key=source_key,
                    route="southern_surface_mean" if compound == SALINITY_MEAN else "southern_subset",
                    recipe=str(target), recipe_sha256=digest(target))
        tasks.append(task)
        row.pop("equivalent_compound")
        row.update(status="READY", reason="", key=key, route=task["route"], tier=source["tier"])
        for attr in ("window_start", "window_end"):
            if attr in task:
                row[attr] = task[attr]


def variable_storage(var, dest):
    filters = var.filters() or {}
    if any(filters.get(k) for k in ("szip", "zstd", "bzip2", "blosc")):
        raise ValueError(f"Unsupported source compression for {var.name}: {filters}")
    options = {k: filters[k] for k in ("zlib", "shuffle", "complevel", "fletcher32") if k in filters}
    chunks = var.chunking()
    if isinstance(chunks, (list, tuple)):
        options["chunksizes"] = tuple(n if dest.dimensions[d].isunlimited() else
                                      min(n, len(dest.dimensions[d])) for n, d in zip(chunks, var.dimensions))
    else:
        options["contiguous"] = chunks == "contiguous"
    if "_FillValue" in var.ncattrs():
        options["fill_value"] = var.getncattr("_FillValue")
    return options


def write_subset(source, target, compound, metadata):
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with netCDF4.Dataset(source) as src, netCDF4.Dataset(target, "w", format=src.data_model) as dst:
        if src.getncattr("region") != "glb":
            raise ValueError(f"Expected global CMOR input, got {source}")
        lat = next(src[n] for n in ("latitude", "lat") if n in src.variables)
        if lat.ndim != 1 or np.ma.getmaskarray(lat[:]).any() or not np.isfinite(lat[:]).all():
            raise ValueError(f"Unsupported latitude coordinate in {source}")
        indices = np.flatnonzero(lat[:] <= -30.)
        if not 0 < len(indices) < len(lat):
            raise ValueError(f"Missing southern subset on {source}")
        horizontal = lat.dimensions[0]
        attrs = {k: src.getncattr(k) for k in src.ncattrs() if k != "_NCProperties"}
        attrs.update(region=REGION, creation_date=stamp,
                     tracking_id=src.tracking_id.rsplit("/", 1)[0] + "/" + str(uuid.uuid4()),
                     history=src.history + f"\n{stamp}: Selected cells at or south of 30S from {src.tracking_id}.")
        dst.setncatts(attrs)
        for name, dim in src.dimensions.items():
            size = len(indices) if name == horizontal else None if dim.isunlimited() else len(dim)
            dst.createDimension(name, size)
        for name, var in src.variables.items():
            out = dst.createVariable(name, var.datatype, var.dimensions, **variable_storage(var, dst))
            attrs = {k: var.getncattr(k) for k in var.ncattrs() if k != "_FillValue"}
            if name == compound.split(".")[1] and metadata.get("comment"):
                attrs["comment"] = metadata["comment"]
            out.setncatts(attrs)
            var.set_auto_maskandscale(False)
            out.set_auto_maskandscale(False)
            var.set_auto_chartostring(False)
            out.set_auto_chartostring(False)
            time_axis = var.dimensions.index("time") if "time" in var.dimensions else None
            horizontal_axis = var.dimensions.index(horizontal) if horizontal in var.dimensions else None
            for start in range(var.shape[time_axis] if time_axis is not None else 1):
                slab = [slice(None)] * var.ndim
                if time_axis is not None:
                    slab[time_axis] = slice(start, start+1)
                slab = tuple(slab)
                values = var[slab]
                if horizontal_axis is not None:
                    values = np.take(values, indices, axis=horizontal_axis)
                out[slab] = values


def check_subset(source, target, variable):
    """Second read, after the checker/repacker, using coordinate indices at source."""
    samples = 0
    with netCDF4.Dataset(source) as src, netCDF4.Dataset(target) as dst:
        lat_name = next(n for n in ("latitude", "lat") if n in src.variables)
        lat = src[lat_name]
        dim, = lat.dimensions
        mask = np.asarray(lat[:]) <= -30.
        if dst.region != REGION or dst.tracking_id == src.tracking_id or len(dst.dimensions[dim]) != mask.sum():
            raise ValueError(f"Invalid regional identity or dimensions in {target}")
        for name, var in src.variables.items():
            out = dst[name]
            if out.dimensions != var.dimensions:
                raise ValueError(f"Coordinate or variable layout differs for {name}")
            count = var.shape[var.dimensions.index("time")] if "time" in var.dimensions else 1
            for i in sorted({0, count // 2, count - 1}) if name == variable else range(count):
                take, take_out = [], []
                for d in var.dimensions:
                    take.append(mask if d == dim else i if d == "time" else slice(None))
                    take_out.append(i if d == "time" else slice(None))
                if np.dtype(var.dtype).kind == "S":
                    var.set_auto_chartostring(False)
                    out.set_auto_chartostring(False)
                expected, actual = np.ma.asarray(var[tuple(take)]), np.ma.asarray(out[tuple(take_out)])
                if expected.shape != actual.shape or not np.array_equal(np.ma.getmaskarray(expected), np.ma.getmaskarray(actual)):
                    raise ValueError(f"Regional shape or mask differs for {name}")
                left, right = expected.compressed(), actual.compressed()
                same = (np.allclose(left, right, rtol=1e-5, atol=0., equal_nan=True)
                        if left.dtype.kind in "fc" else np.array_equal(left, right))
                if not same:
                    raise ValueError(f"Regional values differ from global source in {name}, record {i}")
                if name == variable:
                    samples += len(left)
    if not samples:
        raise ValueError(f"No finite product samples for {target}")
    return samples


def main(campaign, key, recipe_path):
    import full_cmorization as f
    from pycmor.std_lib.qc import run_compliance_checker

    recipe = yaml.safe_load(recipe_path.read_text())
    output = Path(recipe["inherit"]["output_directory"])
    reports = Path(recipe["inherit"].get("qc_report_directory", output))
    global_root = (campaign / "MIP-DRS7").resolve()
    year, compound = key.split("__", 1)
    global_key = year + "__" + compound.rsplit(".", 1)[0] + ".glb"
    state = f.read(campaign / "status" / (global_key + ".json"))
    if state["status"] != "PASS":
        raise ValueError(f"Global source did not pass checks: {global_key}")
    record = state["validation"]
    if f.file_state(record["files"]) != record["output_state"]:
        raise ValueError(f"Global output changed: {global_key}")
    metadata = f.read(recipe["general"]["CMIP7_DReq_metadata"])["Compound Name"][compound]
    name = compound.split(".")[1]
    results = {}
    for rule, files in f.files_by_recipe_grid(recipe, record["files"]):
        pairs = []
        for source in map(Path, files):
            parts = ["MIP-DRS7", *source.resolve().relative_to(global_root).parts]
            if parts[0] != "MIP-DRS7" or parts.count("glb") != 1 or parts[-1].count("_glb_") != 1:
                raise ValueError(f"Unexpected global output path {source}")
            parts[parts.index("glb")] = REGION
            parts[-1] = parts[-1].replace("_glb_", "_" + REGION + "_")
            target = output.joinpath(*parts)
            target.parent.mkdir(exist_ok=True, parents=True)
            write_subset(source, target, compound, metadata)
            pairs.append((source, target))
        options = dict(recipe["inherit"])
        options.update(rule, cmor_variable=name)
        run_compliance_checker(None, SimpleNamespace(**options))
        for source, target in pairs:
            results[str(source)] = check_subset(source, target, name)
    if f.file_state(record["files"]) != record["output_state"]:
        raise ValueError(f"Global output changed during extraction: {global_key}")
    f.write(reports / "source_validation.json",
            dict(status="PASS", compared_samples=sum(results.values()), source_files=results,
                 scope="Regional geometry, bounds, time and sampled data against checked global output."))


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]))
