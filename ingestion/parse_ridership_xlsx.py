from pathlib import Path

import pandas as pd

INPUT_XLSX = Path("data/reference/2025-26-annual-bus-stats.xlsx")
OUTPUT_CSV = Path("data/reference/dim_route_ridership_history.csv")


def parse_sheet(xls: pd.ExcelFile, sheet_name: str) -> pd.DataFrame:
    """Parse a single annual TfL bus stats tab into a tidy DataFrame."""
    # Row index 2 (3rd row in Excel) contains the actual column headers
    df = pd.read_excel(xls, sheet_name=sheet_name, header=2)
    df = df.dropna(how="all")

    # Standardize first column name to route_name and drop non-route footer rows
    route_col = df.columns[0]
    df = df.rename(columns={route_col: "route_name"})
    df = df[df["route_name"].notna()].copy()
    df["route_name"] = df["route_name"].astype(str).str.strip()

    # Fiscal year is the first 9 chars (e.g. "2016-2017", "2025-2026")
    fiscal_year = sheet_name[:9]

    # Identify the primary usage and km columns per year quirk
    cols = [str(c) for c in df.columns]
    if sheet_name.startswith("2016-2017"):
        usage_col = next(c for c in cols if "REBASED" in c.upper())
        km_col = next(c for c in cols if "KM" in c.upper())
        weeks_period = "52 weeks (rebased)"
    elif sheet_name.startswith("2019-2020"):
        usage_col = next(c for c in cols if "USAGE" in c.upper() and "52" in c)
        km_col = next(c for c in cols if "KM" in c.upper() and "52" in c)
        weeks_period = "52 weeks"
    elif sheet_name.startswith("2020-2021"):
        usage_col = next(c for c in cols if "USAGE" in c.upper() and "52" in c)
        km_col = next(c for c in cols if "KM" in c.upper() and "52" in c)
        weeks_period = "52 weeks"
    else:
        usage_col = next(c for c in cols if "USAGE" in c.upper())
        km_col = next(c for c in cols if "KM" in c.upper())
        weeks_period = "53 weeks" if "53" in usage_col else "52 weeks"

    # Build clean output frame
    out = pd.DataFrame(
        {
            "fiscal_year": fiscal_year,
            "route_name": df["route_name"],
            "annual_boardings": pd.to_numeric(df[usage_col], errors="coerce"),
            "bus_km_operated": pd.to_numeric(df[km_col], errors="coerce"),
            "weeks_period": weeks_period,
        }
    )

    # Drop any summary/total rows where numeric parsing failed
    return out.dropna(subset=["annual_boardings", "bus_km_operated"])


def main() -> None:
    if not INPUT_XLSX.exists():
        raise FileNotFoundError(
            f"Expected workbook at {INPUT_XLSX}. Place the Excel file there first."
        )

    xls = pd.ExcelFile(INPUT_XLSX)
    year_sheets = [s for s in xls.sheet_names if s != "NOTES"]

    frames = [parse_sheet(xls, sheet) for sheet in year_sheets]
    combined = pd.concat(frames, ignore_index=True)

    # Convert floats to clean nullable integers where possible
    combined["annual_boardings"] = combined["annual_boardings"].round().astype("Int64")
    combined["bus_km_operated"] = combined["bus_km_operated"].round().astype("Int64")

    OUTPUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    combined.to_csv(OUTPUT_CSV, index=False)
    print(f"Combined {len(year_sheets)} sheets ({len(combined):,} rows) -> {OUTPUT_CSV}")


if __name__ == "__main__":
    main()