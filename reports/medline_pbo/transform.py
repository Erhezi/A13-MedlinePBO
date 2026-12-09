"""Data transformation & calculation pipeline.

Every public function in this module takes DataFrames in and returns a
DataFrame out, keeping the pipeline testable and composable.
"""

from datetime import date, datetime

import numpy as np
import pandas as pd


# One row per Item (v1.13; was VendorItem + Item). An item can carry a different
# VendorItem at each location, so VendorItem is listed, not grouped on.
INVENTORY_AGGREGATION_KEYS = [
    "Item",
    "DefaultBuyUOM",
    "BuyUOMMultiplier",
    "StockUOM",
]

INVENTORY_CONSISTENCY_COLUMNS = [
    "StockUOM",
    "DefaultBuyUOM",
    "BuyUOMMultiplier",
]


# ── Step 1: build helper tables ─────────────────────────────────────

def prepare_location_inventory_tables(df_inv, df_usage, df_plmusage):
    """Validate multi-location UOM consistency and build aggregated tables."""
    # Item -> AvailableQty at IPYCSTRM alone (the inventory read keeps one row per
    # Location + Item). Taken before the UOM filter, so inconsistent items still show.
    ipyc = df_inv.loc[df_inv["Location"] == "IPYCSTRM"].dropna(subset=["Item"])
    ipyc_qty = dict(zip(ipyc["Item"], ipyc["AvailableQty"]))

    inconsistent_items = _find_inventory_uom_inconsistencies(df_inv)
    df_uom_inconsistency = _build_uom_inconsistency_frame(df_inv, inconsistent_items)

    filtered_inventory = df_inv[
        ~(
            (df_inv["Location"] == "IPYCSTRM")
            & (df_inv["Item"].isin(inconsistent_items))
        )
    ].copy()
    filtered_usage = df_usage[
        ~(
            (df_usage["Location"] == "IPYCSTRM")
            & (df_usage["Item"].isin(inconsistent_items))
        )
    ].copy()

    aggregated_inventory = _aggregate_inventory(filtered_inventory)
    aggregated_usage = _aggregate_usage(filtered_usage)
    aggregated_plmusage = _aggregate_plmusage(df_plmusage)

    return {
        "inventory": aggregated_inventory,
        "usage": aggregated_usage,
        "plmusage": aggregated_plmusage,
        "uom_inconsistency": df_uom_inconsistency,
        "ipyc_qty": ipyc_qty,
    }


def _find_inventory_uom_inconsistencies(df_inv):
    """Items whose StockUOM / DefaultBuyUOM / BuyUOMMultiplier differ across locations.

    Keyed on Item alone (v1.13; was VendorItem + Item), so an item listed under
    a different VendorItem at each location is still compared.
    """
    uom_signatures = (
        df_inv.groupby("Item")[INVENTORY_CONSISTENCY_COLUMNS].nunique(dropna=False)
    )
    return set(uom_signatures.index[(uom_signatures > 1).any(axis=1)])


def _build_uom_inconsistency_frame(df_inv, inconsistent_items):
    cols = [
        "Location",
        "VendorItem",
        "Item",
        "AvailableQty",
        "OnOrderQty",
        "DefaultBuyUOM",
        "BuyUOMMultiplier",
        "StockUOM",
        "report stamp",
    ]
    if not inconsistent_items:
        return pd.DataFrame(columns=cols)

    return (
        df_inv.loc[df_inv["Item"].isin(inconsistent_items), cols]
        .sort_values(by=["Item", "Location"])
        .reset_index(drop=True)
    )


def _join_vendor_items(values):
    """An item's distinct non-blank VendorItems across locations, e.g. 'BXTAT74631'."""
    return ", ".join(sorted({v.strip() for v in values.dropna() if v.strip()}))


def _aggregate_inventory(df_inv):
    """Total inventory per Item across locations (one row per Item once UOMs agree)."""
    aggregated = (
        df_inv.groupby(INVENTORY_AGGREGATION_KEYS, dropna=False)
        .agg({
            "VendorItem": _join_vendor_items,
            "AvailableQty": "sum",
            "OnOrderQty": "sum",
            "report stamp": "max",
        })
        .reset_index()
    )
    return aggregated


def _aggregate_usage(df_usage):
    return (
        df_usage.groupby("Item", dropna=False)["AverageDailyIssueOut"]
        .sum()
        .reset_index()
    )


def _aggregate_plmusage(df_plmusage):
    return (
        df_plmusage.groupby("Item Group", dropna=False)["rolling_daily_avg_7"]
        .sum()
        .reset_index()
    )

def build_ehc(df_inv, df_usage, df_long_desc):
    """Inventory enriched with usage rates and long descriptions."""
    return (
        df_inv[
            ["VendorItem", "Item", "AvailableQty", "OnOrderQty",
             "DefaultBuyUOM", "BuyUOMMultiplier", "StockUOM", "report stamp"]
        ]
        .merge(df_usage[["Item", "AverageDailyIssueOut"]], on="Item", how="left")
        .merge(df_long_desc, on="Item", how="left")
    )


def build_substitutes(df_plmlink, df_inv, df_usage, df_long_desc):
    """Build substitute-item table with inventory, usage, and descriptions."""
    df_sub = (
        df_plmlink
        .merge(
            df_inv[["VendorItem", "Item", "AvailableQty", "OnOrderQty",
                     "DefaultBuyUOM", "BuyUOMMultiplier", "StockUOM"]],
            left_on="Replace Item", right_on="Item",
            suffixes=("", "_a"), how="left",
        )
        .merge(
            df_usage[["Item", "AverageDailyIssueOut"]],
            left_on="Replace Item", right_on="Item",
            suffixes=("", "_b"), how="left",
        )
        .merge(
            df_long_desc,
            left_on="Replace Item", right_on="Item",
            suffixes=("", "_c"), how="left",
        )
    )
    df_sub.drop(columns=["Item_a", "Item_b", "Item_c"], inplace=True)

    # DIOH for substitute items
    df_sub["DIOH"] = df_sub["AvailableQty"] / df_sub["AverageDailyIssueOut"]
    df_sub["DIOH"] = df_sub.apply(
        lambda r: 0.0 if r["AvailableQty"] == 0 else r["DIOH"], axis=1
    )
    df_sub["With Sub"] = "With Sub"
    return df_sub


# ── Step 2: merge PBO with inventory ────────────────────────────────

def merge_inventory(df_pbo, df_collect_item, df_ehc):
    """Resolve each row's Item from its Medline Item, then left-join inventory on Item.

    *df_collect_item* is the shared ``MEDLINE_ITEM_XREF`` read (v1.13, as in
    Medline Allocation): one Item per Medline VendorItem, from
    item_location_stg (IMDCSTRM, IPYCSTRM), MDM_VENDORITEM and CONTRACTLINE,
    in that order of priority. Until v1.12 Medline Item had to equal the VendorItem
    stocked at IMDCSTRM / IPYCSTRM, so a file listing another of the item's
    numbers (H-T5LFHH, where IMDCSTRM stocks H-T5LF, both Item 103038) was
    Not Matched.

    ``Item`` is filled whenever it resolves; ``_merge`` is 'both' only when that
    Item is in the IMDCSTRM / IPYCSTRM inventory. ``VendorItem`` is then the
    item's VendorItem(s) at those locations.
    """
    df_pbo = df_pbo.copy()
    df_pbo["Dummy ID"] = list(range(1, len(df_pbo) + 1))
    xref = df_collect_item[["VendorItem", "Item"]].rename(
        columns={"VendorItem": "Medline Item"}
    )
    df = df_pbo.merge(xref, on="Medline Item", how="left", validate="many_to_one")
    return df.merge(
        df_ehc[df_ehc["Item"].notna()], on="Item",
        how="left", validate="many_to_one", indicator=True,
    )


def calculate_dioh_metrics(df_m, review_threshold):
    """Compute DIOH, Days to Get Well, Flag, Matched, and No-Issue-Out cols."""
    df = df_m.copy()

    df["DIOH"] = df["AvailableQty"] / df["AverageDailyIssueOut"]
    df["DIOH"] = df.apply(
        lambda r: 0.0 if r["AvailableQty"] == 0 else r["DIOH"], axis=1
    )

    df["Days to Get Well"] = (
        pd.to_datetime(df["Est Delivery Date"]) - datetime.today()
    ).dt.days
    df["Get Well - DIOH"] = df["Days to Get Well"] - df["DIOH"]

    df["Flag"] = df["Get Well - DIOH"].apply(
        lambda x: "Review" if x >= review_threshold else "Okay"
    )
    df["Matched IMDC + IPYC"] = df["_merge"].apply(
        lambda x: "Matched" if x == "both" else "Not Matched"
    )
    df["No Issue Out (Last 365 Days)"] = df[["_merge", "AverageDailyIssueOut"]].apply(
        lambda r: "No Issue Out"
        if (r["_merge"] == "both" and pd.isnull(r["AverageDailyIssueOut"]))
        else "",
        axis=1,
    )
    return df


# ── Step 3: substitutes & type coercion ─────────────────────────────

def merge_substitutes(df_m, df_sub):
    """Merge substitute data and coerce date / numeric columns."""
    df = df_m.merge(df_sub, on="Item", how="left", suffixes=("", "_Repl."))

    for col in ["Est Depletion Date", "Est Available Date", "Est Delivery Date"]:
        df[col] = pd.to_datetime(df[col])

    for col in ["MIOH", "Forecast Qty", "Duration"]:
        df[col] = df[col].astype(float)

    return df


# ── Step 4: item-group aggregation ──────────────────────────────────

def aggregate_item_groups(df_msub, df_plmusage, review_threshold):
    """Aggregate inventory across item groups and compute group-level DIOH."""
    has_ig = df_msub[~df_msub["Item Group"].isnull()]

    item = has_ig[["Item", "Item Group", "AvailableQty"]].drop_duplicates()
    replace_item = has_ig[
        ["Replace Item", "Item Group", "AvailableQty_Repl."]
    ].drop_duplicates()
    replace_item.columns = ["Item", "Item Group", "AvailableQty"]

    pre_agg = pd.concat([item, replace_item])
    qty_by_ig = pre_agg.groupby("Item Group").agg({"AvailableQty": "sum"})

    df_ig_qty = qty_by_ig.merge(df_plmusage, on="Item Group", how="left")
    df_ig_qty["DIOH"] = df_ig_qty["AvailableQty"] / df_ig_qty["rolling_daily_avg_7"]
    df_ig_qty.columns = [
        "Item Group", "AvailableQty_ig", "AverageDailyIssueOut_ig", "DIOH_ig"
    ]

    ig_days = has_ig[["Item", "Item Group", "Days to Get Well"]].drop_duplicates()
    df_ig = df_ig_qty.merge(ig_days, on="Item Group", how="left")
    df_ig["Get Well - DIOH_ig"] = df_ig["Days to Get Well"] - df_ig["DIOH_ig"]
    df_ig.drop(columns=["Days to Get Well"], inplace=True)
    df_ig["Flag_ig"] = df_ig["Get Well - DIOH_ig"].apply(
        lambda x: "Review" if x >= review_threshold else "Okay"
    )
    return df_ig


def build_full_dataset(df_msub, df_ig):
    """Merge the item-group metrics back onto the main dataset.

    ``_row`` numbers the result's rows. The review and alternative-UOM steps
    carry it so ``assemble_output`` joins their results back row for row: a
    Medline Item can sit on several rows (listed once per SoldTo, or once per
    substitute), and joining on Medline Item alone multiplied those rows.
    """
    df = df_msub.merge(df_ig, on=["Item", "Item Group"], how="left")
    df["_row"] = range(len(df))
    return df


# ── Step 5: review recommendations ──────────────────────────────────

def calculate_review_recommendations(df_full, review_threshold):
    """Filter to 'Review' items and compute target coverage & order qty."""
    cols = [
        "_row", "Medline Item", "Packaging String", "Item", "Flag",
        "With Sub", "Flag_ig", "Item Group", "Replace Item",
        "AverageDailyIssueOut", "AverageDailyIssueOut_ig",
        "DefaultBuyUOM", "BuyUOMMultiplier",
        "DefaultBuyUOM_Repl.", "BuyUOMMultiplier_Repl.",
        "Get Well - DIOH", "Get Well - DIOH_ig",
    ]
    df = df_full[df_full["Flag"] == "Review"][cols].copy()

    df["Target Coverage"] = df["Get Well - DIOH"] - review_threshold
    df["Target Coverage_ig"] = df["Get Well - DIOH_ig"] - review_threshold
    df["Target Coverage_ig"] = df["Target Coverage_ig"].apply(
        lambda x: x if (x > 0 or pd.isnull(x)) else 0
    )

    df["Target Item Qty (EA)"] = df["Target Coverage"] * df["AverageDailyIssueOut"]
    df["Target Item Qty (EA)_ig"] = (
        df["Target Coverage_ig"] * df["AverageDailyIssueOut_ig"]
    )
    df["Recommended Order Qty (EA)"] = df["Target Item Qty (EA)_ig"].fillna(
        df["Target Item Qty (EA)"]
    )

    df["Recomended Order Qty (in BuyUOM)"] = np.ceil(
        df["Recommended Order Qty (EA)"] / df["BuyUOMMultiplier"]
    )
    df["Recomended Order Qty (in BuyUOM)_Repl."] = np.ceil(
        df["Recommended Order Qty (EA)"] / df["BuyUOMMultiplier_Repl."]
    )
    return df


# ── Step 6: UOM conversions ─────────────────────────────────────────

def build_uom_conversions(uom_df):
    """Normalise the raw UOM table into a full conversion-factor map.

    Returns *medline_cf_df* used downstream for UOM validation and
    alternative-UOM calculations.
    """
    uom = uom_df.copy()
    uom["Distributor Base UOM"] = uom["Convert to UOM"].apply(
        lambda x: "CA" if x == "CS" else x
    )
    uom["Conversion Factor"] = uom["Conversion Factor"].apply(
        lambda x: float(x) if x != "" else 0.0
    )
    uom = uom[uom["Distributor Base UOM"] != ""].copy()

    # group by conversion factor + base UOM
    uom_t = (
        uom.groupby(["Medline Item", "Conversion Factor", "Distributor Base UOM"])
        .apply(lambda g: ",".join(g["UOM"]))
        .reset_index()
    )
    uom_t.columns = ["Medline Item", "Conversion Factor", "Distributor Base UOM", "to UOM"]
    uom_t.sort_values(
        by=["Medline Item", "Conversion Factor"], ascending=[True, False], inplace=True
    )

    # multi-level conversion
    merged = pd.merge(
        uom_t, uom_t, on=["Medline Item", "Distributor Base UOM"],
        suffixes=("_bulk", "_small"),
    )
    result = merged[merged["Conversion Factor_small"] > merged["Conversion Factor_bulk"]].copy()
    result["New Factor"] = result["Conversion Factor_small"] / result["Conversion Factor_bulk"]

    conversion_df = result[
        ["Medline Item", "New Factor", "to UOM_bulk", "to UOM_small"]
    ].rename(columns={
        "to UOM_bulk": "Distributor Base UOM",
        "to UOM_small": "to UOM",
        "New Factor": "Conversion Factor",
    })
    conversion_df["Distributor Base UOM"] = conversion_df["Distributor Base UOM"].str.split(",")
    expanded = conversion_df.explode("Distributor Base UOM").reset_index(drop=True)

    extended = pd.concat([uom_t, expanded], ignore_index=True)
    extended.sort_values(
        by=["Medline Item", "Conversion Factor", "Distributor Base UOM"], inplace=True
    )

    # compact aggregation
    compact = (
        extended.groupby(["Medline Item", "Conversion Factor", "to UOM"])
        .apply(lambda g: ",".join(g["Distributor Base UOM"]))
        .reset_index()
    )
    compact.columns = ["Medline Item", "Conversion Factor", "to UOM", "from UOM"]

    medline_cf_df = extended.merge(
        compact, on=["Medline Item", "Conversion Factor", "to UOM"]
    )
    return medline_cf_df


# ── Step 7: alternative UOM recommendations ─────────────────────────

def _remove_default_uom(row):
    from_uom_str = row["from UOM"]
    default_uom = row["DefaultBuyUOM"]
    if pd.isna(from_uom_str) or pd.isna(default_uom):
        return from_uom_str
    uom_list = [u.strip() for u in str(from_uom_str).split(",") if u.strip()]
    target = str(default_uom).strip()
    return ",".join(u for u in uom_list if u != target)


def apply_uom_alternatives(df_review, medline_cf_df):
    """Compute alternative-UOM order quantities for review items.

    Returns *df_review_to_merge* — the set of columns to join back
    onto the full dataset.
    """
    # UOM validation
    uom_validation = df_review.merge(
        medline_cf_df,
        left_on=["Medline Item", "BuyUOMMultiplier", "DefaultBuyUOM"],
        right_on=["Medline Item", "Conversion Factor", "Distributor Base UOM"],
        how="left",
    )[
        ["Medline Item", "DefaultBuyUOM", "BuyUOMMultiplier",
         "Recommended Order Qty (EA)", "Recomended Order Qty (in BuyUOM)",
         "Distributor Base UOM", "Conversion Factor", "from UOM", "to UOM"]
    ].copy()

    unresolved = set(
        uom_validation[uom_validation["Distributor Base UOM"].isnull()]["Medline Item"]
    )
    if unresolved:
        print(f"UOM items needing further resolution: {unresolved}")
    else:
        print("UOM validation: all good.")

    # UOM prep & split into same / alt (per review row: see build_full_dataset)
    uom_prep = df_review.merge(medline_cf_df, on="Medline Item", how="left")[
        ["_row", "Medline Item", "DefaultBuyUOM", "BuyUOMMultiplier",
         "Recommended Order Qty (EA)", "Recomended Order Qty (in BuyUOM)",
         "Distributor Base UOM", "Conversion Factor", "from UOM", "to UOM"]
    ].copy()
    uom_prep = uom_prep[~uom_prep["Distributor Base UOM"].isnull()].copy()

    same_mask = (
        (uom_prep["DefaultBuyUOM"] == uom_prep["Distributor Base UOM"])
        & (uom_prep["BuyUOMMultiplier"] == uom_prep["Conversion Factor"])
    )
    same_uom = uom_prep[same_mask].copy()

    alt_uom = uom_prep[~same_mask].copy()
    alt_uom.drop(columns=["Distributor Base UOM"], inplace=True)
    alt_uom.drop_duplicates(inplace=True)

    medline_alt = same_uom[
        ["_row", "Medline Item", "DefaultBuyUOM", "BuyUOMMultiplier", "to UOM",
         "Recommended Order Qty (EA)", "Recomended Order Qty (in BuyUOM)"]
    ].merge(
        alt_uom[["_row", "Medline Item", "from UOM", "to UOM", "Conversion Factor"]],
        on=["_row", "Medline Item", "to UOM"], how="left",
    )
    medline_alt["from UOM"] = medline_alt.apply(_remove_default_uom, axis=1)

    # alternative order quantities
    medline_alt["Recomnded Order Qty (In Alternative from UOM)"] = np.ceil(
        medline_alt["Recommended Order Qty (EA)"] / medline_alt["Conversion Factor"]
    )
    medline_alt["Alternative UOM Group"] = (
        medline_alt.groupby("_row").cumcount() + 1
    )
    medline_alt["Alternative UOM Group"] = (
        "Group " + medline_alt["Alternative UOM Group"].astype(str)
    )

    # merge back to review
    df_review_calc = df_review.merge(
        medline_alt[
            ["_row", "Medline Item", "Alternative UOM Group", "to UOM", "from UOM",
             "Conversion Factor", "Recomnded Order Qty (In Alternative from UOM)"]
        ],
        on=["_row", "Medline Item"], how="left",
    )

    keep_cols = [
        "_row", "Medline Item",
        "Alternative UOM Group", "Conversion Factor",
        "Recomended Order Qty (in BuyUOM)",
        "Recomended Order Qty (in BuyUOM)_Repl.",
        "Recommended Order Qty (EA)",
        "Recomnded Order Qty (In Alternative from UOM)",
        "Target Coverage", "Target Coverage_ig",
        "Target Item Qty (EA)", "Target Item Qty (EA)_ig",
        "from UOM", "to UOM",
    ]
    return df_review_calc[keep_cols].copy()


# ── Step 8: final assembly ───────────────────────────────────────────

def assemble_output(df_full, df_review_to_merge, timestamp_value, ipyc_qty):
    """Join review recommendations back and attach the inventory timestamp.

    Review results join on ``_row`` (see build_full_dataset), so each row gets
    only its own recommendations: one row per alternative UOM group.

    ``IPYCSTRM AvailableQty`` (v1.11, was the 'In IPYCSTRM' Yes/No flag) holds
    the item's AvailableQty at IPYCSTRM, blank (NaN) when the item is not stocked
    there (was -1 until 2026-11-11, which users misread as a real quantity).
    """
    df_output = df_full.merge(
        df_review_to_merge, on=["_row", "Medline Item"], how="left",
        validate="one_to_many",
    ).drop(columns="_row")
    df_output["Inventory Data As Of"] = str(timestamp_value)[:19]
    df_output["IPYCSTRM AvailableQty"] = df_output["Item"].map(ipyc_qty)
    return df_output


def merge_autosub(df_output, df_relation, df_autosub_today):
    """Left-join each Medline Item's first-choice AutoSub and today's MIOH for it.

    ``AutoSub`` comes from *df_relation* (the ``autosub_relation`` read: one
    ``AutoSub Seq`` = 1 pair per primary, so the item keeps its sub on days
    Medline's report leaves it out). ``MIOH (AutoSub)`` is that pair's MIOH on
    today's report (*df_autosub_today*), blank when today's report does not
    list the pair.
    """
    if df_autosub_today.empty:
        print("WARNING: no AutoSub rows for today — MIOH (AutoSub) left blank.")

    subs = df_relation.merge(
        df_autosub_today.rename(columns={"MIOH": "MIOH (AutoSub)"}),
        on=["PRIMARY ML #", "AutoSub"], how="left", validate="one_to_one",
    )

    df = df_output.merge(
        subs,
        left_on="Medline Item", right_on="PRIMARY ML #",
        how="left", validate="many_to_one",
    )
    return df.drop(columns=["PRIMARY ML #"])


# ── 3PL Item Inventory (v1.12) ───────────────────────────────────────

THREE_PL_KEYS = ["3PL Manufacturer Item", "3PL UOM"]


def _norm_key(series):
    return series.fillna("").astype(str).str.strip().str.upper()


def summarize_three_pl(df_3pl, uom_map):
    """Total the 3PL file's OH Qty per Manufacturer Item Number + UOM.

    ``Order UM`` is first put in the PBO's SUOM terms: two-letter codes stay as
    they are, *uom_map* codes are translated (``three_pl.uom_map`` in the
    config, e.g. PAK->PK, KAR->CT), and any other code stays as it is but is
    returned in *unknown_uoms* so the run can log a warning.

    Returns ``(summary, unknown_uoms)``. *summary* has one row per
    (``3PL Manufacturer Item``, ``3PL UOM``) key with the summed ``3PL OH Qty``
    and a ``3PL Item Description``. Rows sharing a key can describe the item
    differently, so the description is the one on the key's row with the
    largest OH Qty (first in file order on ties).
    """
    uom = _norm_key(df_3pl["Order UM"])
    known = (uom.str.len() == 2) | uom.isin(list(uom_map))
    unknown_uoms = sorted(uom[~known].unique())

    df = pd.DataFrame({
        "3PL Manufacturer Item": _norm_key(df_3pl["Manufacturer Item Number"]),
        "3PL UOM": uom.replace(uom_map),
        "3PL OH Qty": pd.to_numeric(df_3pl["OH Qty"], errors="coerce"),
        "3PL Item Description": df_3pl["Item Desc"].str.strip(),
    })
    df = df[df["3PL Manufacturer Item"] != ""]
    summary = (
        df.sort_values("3PL OH Qty", ascending=False, kind="stable")
        .groupby(THREE_PL_KEYS, sort=False)
        .agg({"3PL OH Qty": "sum", "3PL Item Description": "first"})
        .reset_index()
    )
    return summary, unknown_uoms


def merge_three_pl(df_output, summary, report_date):
    """Left-join the 3PL summary on Manufacturer Item + SUOM.

    Matched rows get ``3PL OH Qty`` (0 is a real value: on the 3PL list with
    none on hand), ``3PL Item Description`` and ``3PL Report Date``. Unmatched
    rows, and every row when no 3PL file was found (*summary* is None), leave
    all three blank.
    """
    df = df_output.copy()
    if summary is None:
        df["3PL OH Qty"] = np.nan
        df["3PL Item Description"] = np.nan
        df["3PL Report Date"] = pd.NaT
        return df

    df["3PL Manufacturer Item"] = _norm_key(df["Manufacturer Item"])
    df["3PL UOM"] = _norm_key(df["SUOM"])
    df = df.merge(
        summary, on=THREE_PL_KEYS, how="left", validate="many_to_one",
        indicator="_3pl_match",
    )
    matched = df["_3pl_match"] == "both"
    df["3PL Report Date"] = pd.Series(pd.Timestamp(report_date), index=df.index).where(matched)
    print(f"3PL joined — {matched.sum()} of {len(df)} rows matched.")
    return df.drop(columns=THREE_PL_KEYS + ["_3pl_match"])


def add_desired_dioh_columns(
    df_output,
    target_date="2026-11-16",
    overstock_date="2026-11-09",
    review_flag_value="Review",
):
    """Add the desired-DIOH order columns (populated for review rows only).

    ``Desired DIOH`` (v1.7) is no longer a fixed default: it is the number of
    days from the run date to ``target_date``, floored at 0 once that date has
    passed, so every run re-anchors to the same calendar target.
    ``OverStocked`` (v1.7) sits in front of ``Desired DIOH`` and labels each
    review row: on-hand exhausted on or before ``overstock_date``
    (today + DIOH <= overstock_date) -> 'Not overstocked', otherwise
    'Overstocked'; rows without a usable DIOH stay blank.

    ``Qty to order for Desired DIOH`` is intentionally left blank here — its
    values are written as live Excel formulas at export time (see
    ``src/excel.py`` ``formula_cols``) so users can tweak ``Desired DIOH`` and
    have the order quantity recalculate in-sheet. ``UOM`` mirrors the item's
    ``DefaultBuyUOM``, and ``YYYY-MM-DD Notes`` is a free-text column whose header
    is stamped with the run date on export.
    """
    df = df_output.copy()
    review_mask = df["Flag"] == review_flag_value

    today = date.today()
    desired_dioh = max((pd.to_datetime(target_date).date() - today).days, 0)
    overstock_days = (pd.to_datetime(overstock_date).date() - today).days

    dioh = pd.to_numeric(df["DIOH"], errors="coerce")
    df["OverStocked"] = np.select(
        [review_mask & dioh.le(overstock_days), review_mask & dioh.notna()],
        ["Not overstocked", "Overstocked"],
        default="",
    )
    df["Desired DIOH"] = np.where(review_mask, desired_dioh, np.nan)
    df["Qty to order for Desired DIOH"] = np.nan
    df["UOM"] = np.where(review_mask, df["DefaultBuyUOM"], "")
    df["YYYY-MM-DD Notes"] = ""
    return df
