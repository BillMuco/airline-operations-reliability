# Airline Operations Reliability Lakehouse

Created by Bill Godris Muco ([BillMuco on GitHub](https://github.com/BillMuco)).

A Databricks lakehouse project for processing, governing, and analyzing public U.S. airline flight records. Databricks runs the pipeline, stores the Delta tables, and supports SQL and Genie analysis. Power BI is the reporting layer, and GitHub provides version control and CI/CD.

```text
BTS monthly CSVs → Unity Catalog Volume → Bronze → Silver → Gold
                                                              ├─ Power BI
                                                              └─ Unity Catalog metric view → Genie
```

## The enterprise question

An operations leader should be able to ask, “Which month had the highest cancellation rate, and where should we investigate?” and see which data and calculation support the answer. That takes clean data, a shared definition of the metric, access controls, and a way to check the result.

I treated this as a **forward deployed engineering** portfolio exercise. I started with the questions an airline operations team would ask, designed the data and report around those decisions, implemented the pipeline in Python and PySpark, defined and checked metrics in SQL, built the Power BI report, and reviewed Genie's answers before trusting the conclusions.

## How this translates to enterprise AI

Databricks brings batch and streaming ingestion, managed Spark compute, Delta Lake, SQL, Python, analytics, visualization, and AI and machine learning into one platform. Teams can manage those workloads together instead of assembling separate infrastructure for each stage. This project uses monthly batch files, a Databricks SQL warehouse, and Power BI for the report.

Databricks announces [100+ connectors across ingestion, indexing, and live access](https://www.databricks.com/company/newsroom/press-releases/databricks-launches-new-always-genie-autonomous-ai-complex). Examples include [Lakeflow Connect for Gmail](https://docs.databricks.com/gcp/en/ingestion/lakeflow-connect/gmail) and [Google Drive ingestion](https://docs.databricks.com/gcp/en/ingestion/google-drive). [Genie Search and MCP](https://docs.databricks.com/aws/en/genie/genie-ontology/search-index) provide additional ways to find indexed content or access applications live under configured permissions. This project uses public BTS files as its source.

Genie is an AI experience backed by language models. The platform provides the surrounding data, security, and business context. Unity Catalog governs access to data assets, while [Genie Ontology](https://docs.databricks.com/aws/en/genie/genie-ontology) helps Genie find relevant business definitions and data. The airline metric view puts a business rule into executable SQL so it can be reused and inspected.

## Evidence and checks

| Area | Evidence |
| --- | --- |
| Pipeline | Reconciled Bronze and Silver row counts for all four reporting months, then checked monthly coverage in the airline, airport, and route Gold summaries. |
| Metric | Reviewed the SQL and confirmed July's 2.62% cancellation rate against the underlying counts. Genie retrieved and explained the saved result. |
| AI answer review | Inspected Genie's May-to-August airline comparison SQL and its arrival counts. Flagged a JetBlue route ranking whose displayed order did not follow its stated scoring method. |
| Report | Checked month slicer behavior, selected-month totals, and all-month trends in Power BI. |
| Delivery | [GitHub Actions run for the portfolio release](https://github.com/BillMuco/airline-operations-reliability/actions/runs/46501770575) passed code checks and unit tests and deployed the Databricks development bundle. |

## Data coverage

Source: [U.S. Bureau of Transportation Statistics TranStats — Reporting Carrier On-Time Performance (1987–present)](https://www.transtats.bts.gov/DL_SelectFields.aspx?QO_fu146_anzr=b0-gvzr&gnoyr_VQ=FGJ). The dataset covers four reporting months in 2026. June was outside the uploaded dataset.

| Reporting month | Flight records |
| --- | ---: |
| April | 597,919 |
| May | 611,735 |
| July | 631,970 |
| August | 608,389 |
| **Total** | **2,450,013** |

[Download a 100-row sample of July 2026 flight records](docs/bts-flight-sample-2026-07.csv). This is an eight-column preview of the first 100 source rows, useful for inspecting the data format. Use the complete monthly files from BTS for analysis or pipeline runs. The full project dataset is stored in Databricks.

## Databricks demo

The screenshots show a business question in Genie, the comparison across the four reporting months, and the SQL used to check the answer from Gold table counts.

**1. Ask a business question in Genie.** The prompt asks which month had the highest cancellation rate and requests the SQL for verification.

![Genie prompt asking which month had the highest cancellation rate](docs/databricks-genie-question.png)

**2. Review the answer.** July 2026 ranked highest at **2.62%**, based on **16,530 cancellations out of 631,970 scheduled flights**.

![Genie result comparing the four monthly cancellation rates](docs/databricks-genie-results.png)

**3. Inspect the SQL.** The SQL Editor computes each rate by dividing total cancellations by total scheduled flights for the month. These screenshots show the direct Gold-table check. The reusable Unity Catalog metric view is defined separately in [reporting_semantics.sql](sql/reporting_semantics.sql).

![Databricks SQL Editor showing the query and source counts](docs/databricks-sql-verification.png)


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

## Sample questions for Genie

[Copy nine business questions to ask Genie](docs/genie-sample-questions.md).

## Genie evaluation

I used business questions to check the answer, the data source, and the reasoning. An answer that retrieved an existing SQL result and an answer that executed a fresh query provide different evidence.

| Business question | Expected result or check | What Genie returned | Assessment |
| --- | --- | --- | --- |
| What was the July cancellation rate across all airlines? | 16,530 divided by 631,970, or 2.62% rounded | 2.62% and the SQL using the metric view | **Pass for retrieval.** Independently checked the rate in SQL. Genie read the existing result. |
| Which available month had the highest cancellation rate? | July, ahead of April, May, and August | July at 2.62%, with all four rates listed | **Result matches.** The pasted response omitted the SQL, so fresh execution against the metric view remains unverified. |
| Which airline improved most from May to August? | Compare airlines present in both months using on-time arrivals divided by completed arrivals | G4 led the 12 comparable airlines, up 0.84 percentage points | **Pass for the reported comparison.** Genie showed its SQL and counts. The G4 change reconciles when calculated before rounding. |
| How did G4's on-time arrival rate change over the available months? | Show April, May, July, and August and identify the direction of change | 75.81%, 72.94%, 69.23%, and 73.79%, respectively | **Partially verified.** May and August match the comparison query. April and July still need an independent SQL check. |
| Which JetBlue routes contributed most to the May-to-August decline? | Reconcile Silver totals to Gold and rank routes using an explicit, reproducible score | Reported matching totals and a top-ten route list | **Needs correction.** The displayed order is inconsistent if flight volume means August arrivals. The response omitted the volume basis and scores needed to reproduce the ranking. |

For an operations review, I would use July's cancellation rate to decide where to look next. The number of cancellations shows the scale of disruption, and the rate shows how frequent it was relative to flight volume. For airline-specific route questions, the Gold route table combines airlines, so I use the flight-level Silver data and reconcile the airline totals first. A reproducible JetBlue follow-up would rank routes by their August on-time shortfall relative to their own May rate. That comparison estimates a shortfall and leaves the causes open for investigation.

## CI/CD

[GitHub Actions](.github/workflows/ci-cd.yml) runs Ruff and pytest. Successful runs on `main` can validate and deploy the Databricks development bundle when `DATABRICKS_DEPLOY_ENABLED` is set to `true`, the `DATABRICKS_HOST` repository variable is configured, and the `DATABRICKS_TOKEN` secret is present. Bundle deployment, pipeline execution, and Power BI Service publishing are separate operations.

The [MIT license](LICENSE) covers the repository code and documentation. BTS source data retains its applicable terms.
