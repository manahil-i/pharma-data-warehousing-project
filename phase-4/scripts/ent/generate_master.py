"""Phase 4 – refresh of 01_master_data (the 7th source file).

The medicine master has no transactions to oversample: 63 products do not grow every week. What changes in
real life is the master record itself, so every refresh re-issues the full master file with a regulatory change:
an over-the-counter (OTC) medicine is reclassified as prescription-only from the first day of the refresh.
PrescriptionClass is SCD Type 2 in all three marts, so each refresh creates a new medicine version
(old version closed the day before) and the enterprise conformance check proves the marts agree.

  refresh 1 (from 2026-01-01): MED043 Lactulose   OTC -> Prescription
  refresh 2 (from 2026-04-01): MED027 Acetylcysteine OTC -> Prescription
  refresh 3+ : the next OTC medicine in MedicineID order (cumulative)
"""
import os

import pandas as pd

from sdi import config as sdi_cfg
from sdi.generate_data import refresh_months

ORDER = ["MED043", "MED027", "MED045", "MED055", "MED056"]       # which OTC medicine changes in refresh 1, 2, ...


def changes_up_to(refresh):
    """[(medicine_id, effective_from)] for refreshes 1..refresh (each refresh keeps the earlier changes)."""
    return [(ORDER[(n - 1) % len(ORDER)], str(refresh_months(n)[0])) for n in range(1, refresh + 1)
            if n <= len(ORDER)]


def generate(refresh, folder):
    """Write 01_master_data_refresh{N}.csv into folder. Returns the statistics dictionary."""
    m = pd.read_csv(sdi_cfg.SOURCE / "01_master_data.csv", dtype=str, keep_default_na=False)
    changed = []
    for med_id, eff in changes_up_to(int(refresh)):
        row = m.MedicineID == med_id
        old = m.loc[row, "PrescriptionClass"].iloc[0]
        m.loc[row, "PrescriptionClass"] = "Prescription"
        m.loc[row, "EffectiveFromDate"] = eff
        changed.append(dict(medicine_id=med_id, medicine=m.loc[row, "GenericName"].iloc[0],
                            prescription_class=f"{old} -> Prescription", effective_from=eff))
    m["SourceSystem"] = "ENT_GENERATOR"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"01_master_data_refresh{refresh}.csv"
    tmp = path.with_suffix(".part")
    m.to_csv(tmp, index=False)
    os.replace(tmp, path)
    print(f"[generator] master data refresh {refresh}: {len(m)} medicines, SCD 2 changes: {changed}")
    return dict(file=path.name, rows=len(m), scd2_changes=changed)
