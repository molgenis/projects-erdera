# /// script
# requires-python = ">=3.10"
# dependencies = [
#     "openpyxl>=3.1.5",
#     "pandas>=2.3.3",
# ]
# ///

import pandas as pd
from itertools import zip_longest

OLD_FILE = "molgenis195.csv"
NEW_FILE = "molgenis243.csv"

OLD_VERSION = "v9.0.0"
NEW_VERSION = "v9.1.0"

PROFILE = "PATIENT_REGISTRY"

# ---- helpers -------------------------------------------------------------
def normalize(df: pd.DataFrame) -> pd.DataFrame:
    """Trim whitespace and convert NaN to '' so empty cells compare cleanly."""
    return df.fillna("").astype(str).apply(lambda s: s.str.strip())

def load(path: str) -> pd.DataFrame:
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df.columns = df.columns.str.strip()
    return normalize(df)

old = load(OLD_FILE)
new = load(NEW_FILE)

# Columns that exist only in one of the two files
cols_only_old = [c for c in old.columns if c not in new.columns]
cols_only_new = [c for c in new.columns if c not in old.columns]
compare_cols = [c for c in old.columns if c in new.columns and c not in ("tableName", "columnName")]

# Unique key: table-level rows have columnName = '', which stays unique per table
old["row_key"] = old["tableName"] + "|" + old["columnName"]
new["row_key"] = new["tableName"] + "|" + new["columnName"]

old_i = old.set_index("row_key")
new_i = new.set_index("row_key")

# ---- added / removed rows ------------------------------------------------
added_keys   = new_i.index.difference(old_i.index)
removed_keys = old_i.index.difference(new_i.index)
added   = new_i.loc[added_keys,   ["tableName", "columnName"] + cols_only_new + compare_cols]
removed = old_i.loc[removed_keys, ["tableName", "columnName"] + cols_only_old + compare_cols]

# ---- changed attributes on rows present in both --------------------------
common = old_i.index.intersection(new_i.index)
change_records = []
for col in compare_cols:
    diff = common[old_i.loc[common, col] != new_i.loc[common, col]]
    for k in diff:
        t, c = k.split("|", 1)
        change_records.append({
            "tableName": t,
            "columnName": c,
            "attribute": col,
            "old": old_i.at[k, col],
            "new": new_i.at[k, col],
        })
changes = pd.DataFrame(change_records)

# ---- summary --------------------------------------------------------------
print(f"Columns only in {OLD_VERSION}: {cols_only_old}")
print(f"Columns only in {NEW_VERSION}: {cols_only_new}")
print(f"Added rows:   {len(added)}")
print(f"Removed rows: {len(removed)}")
print(f"Changed attributes: {len(changes)}")

# ---- write an Excel report ------------------------------------------------
sheet_cols = list(zip_longest(cols_only_old, cols_only_new, fillvalue=""))
sheet_cols = pd.DataFrame(sheet_cols, columns=[f"columns_only_in_{OLD_VERSION}", f"columns_only_in_{NEW_VERSION}"])

with pd.ExcelWriter(f"{PROFILE}_diff_{OLD_VERSION}_to_{NEW_VERSION}.xlsx") as xl:
    sheet_cols.to_excel(xl, sheet_name="schema_columns", index=False)
    added.to_excel(xl, sheet_name="added")
    removed.to_excel(xl, sheet_name="removed")
    changes.to_excel(xl, sheet_name="changed_attributes", index=False)
