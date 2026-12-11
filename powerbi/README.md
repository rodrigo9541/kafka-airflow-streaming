# Power BI - Live Revenue dashboard

The streaming job writes a Delta table `revenue_per_minute` (one row per 1-minute
window). Power BI imports it and the DAX in [`measures.dax`](measures.dax) drives
a live sales dashboard.

## Semantic model

| Table | Grain | Columns |
|---|---|---|
| `revenue_per_minute` | one minute | `window_start`, `window_end`, `revenue`, `purchases`, `buyers` |

Mark `window_start` as the date/time table column so time-intelligence measures
(`Revenue Prev Minute`, `Revenue MoM %`) work.

## Connecting

1. **Get data -> Azure Databricks / Delta Lake** (or Parquet on the lake path).
2. Point at the `revenue_per_minute` table the streaming job writes.
3. Set storage mode to **DirectQuery** for a near-real-time tile, or scheduled
   **Import** refresh every few minutes if DirectQuery isn't available.
4. Paste the measures from `measures.dax`.

## Suggested visuals

- KPI card: **Total Revenue** with **Revenue MoM %** as the trend indicator.
- Line chart: **Total Revenue** by `window_start` (last 60 minutes).
- Cards: **Purchases**, **Buyers**, **Avg Order Value**.
