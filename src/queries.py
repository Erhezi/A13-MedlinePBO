"""Shared SQL templates used by every report.

These six templates pull from the common inventory / usage / PLM tables and are
identical across reports. Each report's own ``queries.py`` imports
``BASE_TEMPLATES`` and may add report-specific templates on top.

Every table is named in full (database.schema.table): the PLM app server
hosts them across two databases, ``PLM`` and ``PLMPreprocessorShared``, so a
single connection reaches both by cross-database reference.

``{location_filter}`` is substituted at runtime by ``db.fetch_tables``.

``inventory`` and ``timestamp`` read ``infor.item_location_stg``, which holds
only the latest ITEM_LOCATION snapshot (one row per Location + Item; PBO v1.13
/ Allocation v1.10). They used to read ITEM_LOCATION, which keeps every
snapshot, with the Active / Discontinued filter applied before picking the
latest row. So an item that had since gone inactive or discontinued came back
with its last active snapshot. Example: item 102930 at IMDCSTRM, inactive since
2024-11, still showed its 2024-10-01 row with 400 on hand.
"""

BASE_TEMPLATES = {
    "inventory": r"""
        SELECT Location, Item, ItemDescription, Active, Discontinued,
               VendorItem, Vendor, VendorName,
               ManufacturerNumber, StrippedManufacturerNumber, ManufacturerName,
               StockUOM, DefaultBuyUOM, BuyUOMMultiplier, UnitCostInStockUOM,
               AvailableQty, OnOrderQty, [update stamp], [report stamp]
        FROM PLMPreprocessorShared.infor.item_location_stg
        WHERE Location IN ({location_filter})
          AND Active = 'Yes'
          AND Discontinued = 'No'
    """,
    "usage": """
        SELECT Location, Item,
               SUM(QtyInLum) * 1.0 / 365 AS AverageDailyIssueOut
        FROM (
            SELECT *
            FROM PLM.PLM.DailyIssueOutQty
            WHERE Location IN ({location_filter})
              AND trx_date BETWEEN DATEADD(DAY, -366, GETDATE()) AND GETDATE()
        ) c
        GROUP BY Location, Item
    """,
    "long_desc": r"""
        SELECT Item, Description3
        FROM PLMPreprocessorShared.infor.MDM_ITEM
    """,
    "plmlink": """
        SELECT [Item Group], Item, [Replace Item], [Stage]
        FROM PLM.PLM.ItemLink
        WHERE Stage NOT IN ('Deleted', 'Completed', 'Pending Item Number')
    """,
    "plmusage": """
        SELECT [Item Group], rolling_daily_avg_7
        FROM PLM.PLM.PLMItemGroupBRRolling
        WHERE Location IN ({location_filter})
    """,
    "timestamp": r"""
        SELECT MAX([report stamp]) AS stamp
        FROM PLMPreprocessorShared.infor.item_location_stg
        WHERE Location IN ({location_filter})
          AND Active = 'Yes'
          AND Discontinued = 'No'
          AND [report stamp] >= DATEADD(DAY, -10, GETDATE())
    """,
}

# Medline item number -> Montefiore Item, shared by Medline PBO and Medline
# Allocation (each adds it to its templates as ``collect_item``). Not part of
# BASE_TEMPLATES, so the other reports don't fetch it.
#
# Candidates are every (VendorItem, Item) pair from Medline vendors in:
#   1. item_location_stg at IMDCSTRM (non-blank VendorItem)
#   2. item_location_stg at IPYCSTRM (non-blank VendorItem)
#   3. active MDM_VENDORITEM rows
#   4. Itemmast CONTRACTLINE rows
# MDM_VENDORITEM and CONTRACTLINE cover each vendor number an item has (e.g.
# H-T5LF and its JIT tote number H-T5LFHH, both Item 103038), not only the one
# stocked at IMDCSTRM / IPYCSTRM. When one VendorItem points to several Items,
# the lowest-numbered source above wins, so the Item the stocking locations
# carry under that number comes first. SGE9717H is 111302 at IMDCSTRM, while
# MDM_VENDORITEM's newer JIT tote row says 114358. Within a source the latest
# ``update stamp`` wins, then the lowest Item (so a tie on the stamp always
# resolves the same way). One row per VendorItem; VendorItem is trimmed,
# since a few source rows carry stray spaces.
MEDLINE_ITEM_XREF = r"""
    SELECT VendorItem, Item
    FROM (
        SELECT VendorItem, Item,
               ROW_NUMBER() OVER (
                   PARTITION BY VendorItem
                   ORDER BY SourceRank, [update stamp] DESC, Item
               ) AS RK
        FROM (
            SELECT LTRIM(RTRIM(VendorItem)) AS VendorItem, Item,
                   CASE Location WHEN 'IMDCSTRM' THEN 1 ELSE 2 END AS SourceRank,
                   [update stamp]
            FROM PLMPreprocessorShared.infor.item_location_stg
            WHERE VendorName LIKE '%Medline%'
              AND LTRIM(RTRIM(VendorItem)) <> ''
              AND Location IN ('IMDCSTRM', 'IPYCSTRM')
            UNION ALL
            SELECT LTRIM(RTRIM(VendorItem)), Item,
                   3, [update stamp]
            FROM PLMPreprocessorShared.infor.MDM_VENDORITEM
            WHERE VendorName LIKE '%Medline%'
              AND Active = 'Yes'
            UNION ALL
            SELECT LTRIM(RTRIM(VendorItem)), ItemNumber,
                   4, CAST([update stamp] AS DATETIME)
            FROM PLMPreprocessorShared.infor.CONTRACTLINE
            WHERE VendorName LIKE '%Medline%'
              AND ItemType = 'Itemmast'
        ) candidates
    ) ranked
    WHERE RK = 1
"""
