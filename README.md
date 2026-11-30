# Airline Operations Reliability Lakehouse

An end-to-end data engineering and analytics project built with public U.S. airline on-time performance records, Databricks, Delta Lake, and Power BI.

```text
BTS monthly CSVs → Unity Catalog Volume → Bronze → Silver → Gold
                                                              ├─ Power BI
                                                              └─ Unity Catalog metric view → Genie
```

## Data coverage

Source: [Bureau of Transportation Statistics TranStats](https://www.transtats.bts.gov/). The dataset covers four reporting months in 2026. June was outside the uploaded dataset.

| Reporting month | Flight records |
| --- | ---: |
| April | 597,919 |
| May | 611,735 |
| July | 631,970 |
| August | 608,389 |
| **Total** | **2,450,013** |

## Power BI

**Airline & Airport Reliability** compares carrier on-time arrivals and cancellations and ranks origin airports by average departure delay. **Route Reliability** adds monthly trends, selected-month KPIs, route cancellation counts, and the ten routes with the highest average arrival delay. The delay chart tooltip shows completed arrival counts for context.

![Airline and Airport Reliability](docs/airline-airport-reliability.png)

![Route Reliability](docs/route-reliability.png)

Open the [Power BI project](Power%20BI/Airline-Operations-Reliability.pbip) in Power BI Desktop. The public project contains the report and semantic model definitions. To populate it, replace `YOUR-WORKSPACE.cloud.databricks.com` and `/sql/1.0/warehouses/YOUR-WAREHOUSE-ID` in the four Databricks source queries with your own warehouse connection details. Recreate the Gold tables and month dimension as described below, then sign in and refresh. The screenshots provide an overview without a workspace connection.

## Run the pipeline

1. In your Databricks workspace, create or select a Unity Catalog catalog, schema, and volume. Download the BTS monthly files, extract each flight CSV, and place it under `source_month=YYYY-MM/flights.csv` in the raw volume.
2. Authenticate the Databricks CLI in your environment. Review the `catalog`, `schema`, and `raw_root` variables in [databricks.yml](databricks.yml) before deploying.
3. Run `databricks bundle validate --target dev`, then `databricks bundle deploy --target dev`. Run the deployed job after the source files are in place. The bundled schedule starts paused.
4. Bronze preserves source fields and ingestion metadata. Silver casts fields and assigns a basic quality label. The pipeline replaces the affected Bronze and Silver month on rerun, then rebuilds Gold summaries at airline, origin airport, and directional route grain.
5. Run [reporting_semantics.sql](sql/reporting_semantics.sql) after the Gold tables exist. Adjust catalog and schema references if you changed the defaults. Rerun the month dimension statement after adding a month.

## Metric definitions and Genie

- **Cancellation rate** = cancelled flights divided by scheduled flights.
- **Diversion rate** = diverted flights divided by scheduled flights.
- **On-time arrival rate** = on-time arrivals divided by completed, non-diverted arrivals. A flight is on time if it arrives less than 15 minutes late.
- Rates across groups use total counts as the numerator and denominator.

The Unity Catalog metric view defines a reusable cancellation rate. A SQL check returned **2.62% for July 2026**, rounded from **16,530 / 631,970**. Genie Code also retrieved and explained that saved SQL result. Exploratory questions about a specific airline and route can use Silver because the Gold route summary combines airlines.

## CI/CD

[GitHub Actions](.github/workflows/ci-cd.yml) runs Ruff and pytest. Successful runs on `main` can validate and deploy the Databricks development bundle when `DATABRICKS_DEPLOY_ENABLED` is set to `true`, the `DATABRICKS_HOST` repository variable is configured, and the `DATABRICKS_TOKEN` secret is present. Bundle deployment, pipeline execution, and Power BI Service publishing are separate operations.

The [MIT license](LICENSE) covers the repository code and documentation. BTS source data retains its applicable terms.
