# dbt_project
This directory is dedicated to dbt learning and projects. 
Q1. Explain dbt's architecture and where it fits in the modern data stack.
What they're testing: Do you understand dbt's role vs other tools?
Strong answer:

dbt is the T in ELT — it handles transformations after data is loaded into a warehouse. It doesn't move data; it transforms data already in your warehouse (Snowflake, BigQuery, Redshift, SQL Server).
The flow is: Source → Loader (Fivetran/Airbyte/custom Python) → Warehouse → dbt → BI tools.
dbt compiles Jinja-templated SQL into pure SQL, manages dependencies via a DAG, applies tests, and generates documentation — all version-controlled in Git. It treats analytics like software engineering.
What dbt is NOT: an orchestrator (that's Airflow/Dagster), a loader (that's Fivetran), or a BI tool (that's Tableau/Looker).


Q2. What's the difference between view, table, incremental, and ephemeral materializations? When would you use each?
What they're testing: Practical decision-making.
Strong answer:


view → no storage, recomputes on every query. Use for lightweight staging models.
table → physical table, full rebuild on every run. Use for moderate-size dimension or report tables.
incremental → only processes new/changed rows. Use for large fact tables (millions of rows) where full rebuild is expensive.
ephemeral → not built at all; inlined as a CTE. Use for one-off helper logic that 1-2 downstream models reuse.

Real-world: I'd use table for a dim_customers (~50K rows, full refresh is fine) but incremental for fct_scan_events (millions of rows growing daily).


Q3. What is the difference between ref() and source()? Why does dbt use them instead of hardcoding table names?
What they're testing: Understanding of dbt's dependency model.
Strong answer:


source() → references raw tables in the warehouse that dbt didn't create (loaded by Fivetran, Airflow, etc.). Declared in schema.yml.
ref() → references other dbt models. dbt uses this to build the DAG.

Why not hardcode?

Dependency tracking — dbt automatically figures out execution order
Environment portability — same code runs in dev/staging/prod with different schemas
Lineage — auto-generated documentation shows full data flow
Refactor safety — rename a model, all dependencies update automatically



Q4. Explain profiles.yml vs dbt_project.yml vs schema.yml. What goes where?
What they're testing: Project setup knowledge.
Strong answer:


profiles.yml → connection credentials (host, password, DB). Lives in ~/.dbt/, never committed to Git.
dbt_project.yml → project-level settings: model paths, default materializations per folder, variables, hooks. Committed to Git.
schema.yml → sources, tests, column descriptions, model documentation. Lives next to models. Committed to Git.

Mnemonic: profiles = how to connect, dbt_project = how the project is structured, schema = what the data looks like.


Q5. What does the dbt DAG mean and how does dbt build it?
What they're testing: Conceptual depth.
Strong answer:

dbt builds a Directed Acyclic Graph (DAG) from ref() and source() calls.
Every time model A says {{ ref('B') }}, dbt records: "A depends on B." When you run dbt run, dbt:

Parses all models
Builds the dependency graph
Topologically sorts it
Executes models in correct order — parallelizing where possible

It's "acyclic" because circular dependencies (A → B → A) are forbidden — dbt will fail compilation.


🟡 SECTION 2: Real-World Scenario Questions (Q6-Q12)
These are where senior candidates separate themselves.

Q6. You have a 500M-row fact table that needs to be updated daily. How do you design the dbt model?
What they're testing: Production-scale thinking.
Strong answer:

I'd use an incremental model with merge strategy:
sql{{ config(
    materialized='incremental',
    unique_key=['itemid', 'transactionid'],
    incremental_strategy='merge',
    cluster_by=['scan_date'],  -- Snowflake clustering
    on_schema_change='append_new_columns'
) }}

SELECT * FROM {{ source('raw', 'events') }}

{% if is_incremental() %}
    WHERE scan_date >= (SELECT DATEADD(day, -3, MAX(scan_date)) FROM {{ this }})
{% endif %}
Key design choices:

3-day lookback to catch late-arriving data
Composite unique_key to avoid duplicates
Merge strategy for true UPSERT behavior
Clustering for query performance
append_new_columns for schema evolution without breaking

I'd also add tests for unique_combination_of_columns and partition the source query smartly to avoid scanning the entire source.


Q7. A stakeholder reports that yesterday's report shows wrong numbers. How do you debug a dbt model?
What they're testing: Debugging methodology.
Strong answer:

Step-by-step:

Check dbt docs and lineage — understand the full upstream dependency chain
Run dbt compile on the model — inspect the generated SQL in target/compiled/
Run the compiled SQL directly in the warehouse — verify if SQL logic is correct
Check dbt run results from yesterday — were there failures or warnings?
Look at source freshness — did upstream data arrive on time? (dbt source freshness)
Verify with dbt test — did data quality tests fail silently?
Check incremental state — for incremental models, was the lookback window correct?
Compare to expected output — write a quick SQL diff query

Real example: I once found a bug where an incremental model was missing late-arriving data because the lookback window was only 1 day. The fix was extending it to 7 days.


Q8. How would you implement Slowly Changing Dimensions (SCD Type 2) in dbt?
What they're testing: Snapshot knowledge.
Strong answer:

dbt has built-in snapshots for SCD Type 2. Define one like this:
sql{% snapshot customers_snapshot %}
{{ config(
    target_schema='snapshots',
    unique_key='customer_id',
    strategy='timestamp',
    updated_at='updated_at'
) }}

SELECT * FROM {{ source('crm', 'customers') }}
{% endsnapshot %}
When dbt snapshot runs, dbt:

Compares current source data to last snapshot
For changed rows → marks old version as dbt_valid_to = now() and inserts new version with dbt_valid_from = now()
Adds dbt_scd_id for uniqueness

Two strategies:

timestamp → uses an updated_at column to detect changes (fast)
check → compares listed columns row-by-row (slow but works when no reliable timestamp)

Caveat: snapshots run separately (dbt snapshot), not as part of dbt run. I'd schedule them carefully in Airflow.


Q9. A teammate added a new column to a source table. Production starts failing. How do you handle schema changes safely?
What they're testing: Production resilience.
Strong answer:

Two parts: prevention and remediation.
Prevention:

Set on_schema_change explicitly on incremental models:

'fail' → in high-governance settings (alerts you immediately)
'append_new_columns' → safest, additive default
'sync_all_columns' → mirrors source completely (risky — can drop columns)


Use source freshness tests and schema tests in CI
Pin dbt versions and package versions

Remediation when it happens:

Use dbt run --full-refresh --select affected_model to rebuild
If using Snowflake/BigQuery, run ALTER TABLE to add column manually if needed
Investigate root cause — was the source change communicated?

Long-term: implement a contract testing layer between sources and dbt using dbt_expectations or dbt 1.5+ model contracts.


Q10. How do you handle late-arriving data in an incremental model?
What they're testing: Real-world data understanding.
Strong answer:

Late-arriving data is the silent killer of incremental models. Three strategies:

Lookback window (most common):

sql{% if is_incremental() %}
    WHERE event_date >= DATEADD(day, -7, (SELECT MAX(event_date) FROM {{ this }}))
{% endif %}
Reprocess last 7 days every run to catch updates.

Merge strategy ensures late records UPDATE existing rows instead of duplicating.
Periodic full-refresh — schedule weekly --full-refresh runs as a safety net.

Real-world example: in a logistics project, scan events sometimes arrive 3-4 days late due to truck connectivity. We set a 15-day lookback with a merge strategy. Caught a bug where the original code had only 1-day lookback — was silently dropping ~2% of records.


Q11. Walk me through how you'd test a dbt project.
What they're testing: Quality mindset.
Strong answer:

Multi-layered approach:
1. Generic tests in schema.yml:

not_null, unique, accepted_values, relationships

2. Singular tests (custom SQL in tests/ folder):

Cross-model validation (e.g., total sales = sum of line items)

3. Source freshness tests:
yamlfreshness:
  warn_after: {count: 6, period: hour}
  error_after: {count: 24, period: hour}
4. Custom generic tests using macros for reusable logic.
5. Packages like dbt_utils and dbt_expectations for advanced tests:

expect_column_values_to_be_between
unique_combination_of_columns

6. CI/CD integration:

Run dbt build (combines run + test) on every PR
Use dbt run --select state:modified+ to test only changed models

Test in dev/staging before production. Severity levels: error blocks the pipeline, warn notifies but continues.


Q12. How do you organize a dbt project for a team of 10 engineers?
What they're testing: Project architecture.
Strong answer:

I follow the medallion architecture (Bronze/Silver/Gold) or dbt's layered approach:
models/
  staging/        # Bronze - 1:1 with sources, light cleaning
  intermediate/   # Silver - business logic, joins
  marts/          # Gold - business-facing tables
    finance/
    marketing/
    operations/
Conventions I enforce:

Naming: stg_, int_, dim_, fct_, rpt_ prefixes
Schemas: materialize each layer in its own warehouse schema
One model = one purpose — no kitchen-sink queries
Source per system (one schema.yml per source)
Code reviews required on PRs, with dbt run + dbt test in CI
Style guide — formatted with sqlfmt or sqlfluff
Reusable macros in macros/ folder

For 10 engineers, also: ownership tags (meta: { owner: 'finance_team' }), documentation requirements per model, and dependency review before merging.


🟠 SECTION 3: Tricky / Tough Questions (Q13-Q20)
These separate seniors from architects.

Q13. Your incremental model is producing duplicates. What could be wrong?
What they're testing: Deep incremental knowledge.
Strong answer:

Common causes:

unique_key isn't actually unique in source data → use composite keys or surrogate keys
Late-arriving data + append strategy → switch to merge
Lookback window overlaps but strategy is append → also need merge
Source has duplicate rows → deduplicate in the model itself first
Two pipelines writing concurrently to the same model (race condition) → enforce single-writer pattern
is_incremental() filter is wrong (e.g., > instead of >=) → review carefully

Debug: write a quick test:
sqlSELECT unique_key, COUNT(*) 
FROM {{ ref('your_model') }} 
GROUP BY 1 HAVING COUNT(*) > 1
Or add this as a dbt test in schema.yml.


Q14. dbt build vs dbt run vs dbt test vs dbt compile — when to use what?
What they're testing: Tooling fluency.
Strong answer:


dbt compile → only generates SQL files in target/. Doesn't touch the warehouse. Useful for inspecting generated SQL.
dbt run → executes models (creates/updates tables and views).
dbt test → runs tests defined in schema.yml and tests/.
dbt build → runs everything in DAG order: seeds → snapshots → models → tests. Stops at the first failure, preventing bad data from cascading downstream.
dbt seed → loads CSVs from seeds/ folder.
dbt snapshot → runs SCD Type 2 snapshots.
dbt source freshness → checks if source data is up-to-date.

For production: I prefer dbt build — it enforces "no model runs if its tests fail," which is a stronger guarantee.


Q15. How do you optimize a slow dbt model?
What they're testing: Performance instincts.
Strong answer:

Layered approach:
1. Profile first:

Check run_results.json for execution time
Use warehouse query history (Snowflake's QUERY_HISTORY)
Identify the bottleneck — is it scanning too much? Joining badly?

2. Common optimizations:

Convert to incremental if it's full refresh on a huge table
Add clustering / partitioning (warehouse-specific)
Push filters earlier (don't join then filter — filter then join)
Pre-aggregate in intermediate models if the same calculation is repeated
Reduce columns — SELECT only what you need, not SELECT *
Use merge_update_columns to limit columns being written

3. Architectural:

Materialize expensive intermediate models as table instead of view
Split monolithic models into smaller, cacheable pieces
Use ephemeral for one-off helpers to reduce warehouse object count

4. Threading: increase --threads in dbt to run more models in parallel.
Real example: A 2-hour model dropped to 8 minutes by switching from table to incremental with proper lookback + clustering.


Q16. How does dbt handle CI/CD? Walk me through a typical setup.
What they're testing: DevOps maturity.
Strong answer:

Typical setup using GitHub Actions / GitLab CI:
On every PR:

Spin up a temporary schema (e.g., pr_123_ci)
Run dbt deps (install packages)
Run dbt seed --target ci
Run dbt run --select state:modified+ --target ci (only changed models + downstream)
Run dbt test --select state:modified+ --target ci
Generate docs and post artifact link on PR
Tear down temporary schema

On merge to main:

Trigger Airflow to deploy
Run dbt build --target prod

Key tool: state:modified uses dbt's manifest comparison (the --state flag) to only test what changed. Saves massive amounts of compute.
Defer pattern: dbt run --defer --state prod_manifest/ --select changed+ — your dev models reference production upstream tables for refs you didn't change. Massive time-saver in big projects.


Q17. Have you used dbt macros? Give an example of a complex one you wrote.
What they're testing: Jinja/macro depth.
Strong answer:

Yes, macros are how you DRY up SQL. Example:
Macro to clean phone numbers across many models:
sql{% macro clean_phone(column_name) %}
    REGEXP_REPLACE(
        REGEXP_REPLACE({{ column_name }}, '[^0-9]', ''),
        '^1', ''
    )
{% endmacro %}
Usage:
sqlSELECT 
    customer_id,
    {{ clean_phone('phone_number') }} AS clean_phone
FROM {{ ref('customers') }}
More complex example I've built:
A macro that dynamically generates a pivot query based on values from a metadata table:
sql{% macro pivot_by_metadata(table, metadata_table) %}
    {% set categories_query %}
        SELECT DISTINCT category FROM {{ ref(metadata_table) }}
    {% endset %}
    {% set results = run_query(categories_query) %}
    {% set categories = results.columns[0].values() %}
    
    SELECT 
        id,
        {% for cat in categories %}
            SUM(CASE WHEN category = '{{ cat }}' THEN amount END) AS {{ cat }}_amount
            {%- if not loop.last %},{% endif %}
        {% endfor %}
    FROM {{ ref(table) }}
    GROUP BY id
{% endmacro %}
This pivots dynamically — no need to update the model when categories change. Uses run_query() to fetch metadata at compile-time.


Q18. Tell me about a time you had to refactor a poorly-designed dbt project.
What they're testing: Real experience.
Strong answer template (use your own story):

I joined a project where the dbt setup had grown organically over 2 years. Problems:

Every model was materialized='table' → 4-hour daily runs
No ref() — everything used hardcoded database.schema.table
One giant schema.yml with 200+ models
No tests on critical join keys
Mixed naming conventions (stg_, staging_, raw_, src_)

Refactor approach:

Audit: ran dbt ls and dbt docs generate to map current state
Quick wins: converted append-only fact tables to incremental → 4hr to 40min
Standardize: introduced naming convention with dbt_project.yml schema overrides
Replaced hardcoded refs with ref() and source() over 3 sprints
Added critical tests before touching anything
Split schema.yml by domain folder
Introduced CI/CD with state:modified+

Result: 6x faster runs, zero silent failures in 3 months, onboarding new engineers dropped from 2 weeks to 3 days.


💡 Tip: Customize this with YOUR actual refactor story. Real specifics impress interviewers far more than templates.


Q19. How would you migrate from stored procedures to dbt?
What they're testing: Real migration experience.
Strong answer:

Approach:
Phase 1: Inventory & assessment

Map all stored procs → their inputs, outputs, dependencies
Identify: pure transformations (good fit), procedural logic (loops, cursors — hard), DML (deletes, updates — needs rethinking)

Phase 2: Pilot

Pick one isolated pipeline → migrate end-to-end
Compare row counts and sums between old proc output and new dbt model
Use dbt tests to enforce parity

Phase 3: Incremental migration

Migrate proc by proc
Run both old and new in parallel for 1-2 weeks (parallel validation)
Decommission old procs only after validation

Challenges I expect:

Loops and cursors → rewrite as set-based SQL or use dbt macros
Stored proc parameters → convert to dbt vars
Multi-statement transactions → restructure into model dependencies
Side effects (sending emails, logging) → move to Airflow/Python, not dbt

Key principle: dbt is declarative; stored procs are imperative. Don't translate line-by-line — rethink in dbt-native patterns.


Q20. Where does dbt FALL SHORT? When wouldn't you use it?
What they're testing: Critical thinking, not just dbt cheerleading.
Strong answer: (This is the question most candidates fumble — be ready)

dbt is excellent for SQL-based transformations, but has real limitations:
1. Not for streaming / real-time:
dbt is batch-oriented. For sub-second latency, use Materialize, RisingWave, or Snowflake Dynamic Tables.
2. Not for complex procedural logic:
Loops, recursive logic, complex Python ML pipelines — dbt-Python models help, but for heavy ML, use a dedicated framework (Airflow + Python, or Databricks).
3. Not for data ingestion:
dbt doesn't load data. You still need Fivetran/Airbyte/custom loaders.
4. Not for non-SQL data:
Unstructured data, JSON parsing — works, but it's painful. Spark/Databricks is better.
5. Limited orchestration:
dbt Cloud has scheduling, but for complex DAGs (cross-system dependencies, sensors, retries with custom logic), use Airflow/Dagster.
6. Testing limitations:
dbt tests are good for column-level rules but weak for data lineage validation (e.g., "did 95% of yesterday's revenue land?"). Need custom singular tests.
7. Performance debugging is hard:
Compiled SQL can be very long. Tracing performance issues through Jinja layers takes practice.
8. Cost surprises:
Heavy use of view materializations can lead to runaway warehouse costs from repeated computation.
When I wouldn't use dbt:

Real-time use cases
Heavy ML feature engineering pipelines
Tiny one-off projects where overhead exceeds value
Teams without warehouse access (dbt assumes a modern warehouse)



🎯 BONUS: Behavioral Questions to Prepare
These come up in senior interviews too:

"Tell me about a time your dbt model broke production."
"How do you mentor junior engineers on dbt best practices?"
"Describe a disagreement you had with a teammate on dbt architecture."
"How do you balance speed vs. quality in dbt development?"

For each, have a specific story ready (STAR format: Situation, Task, Action, Result).

🏆 Top 5 Things to Mention in ANY dbt Interview
These signal seniority instantly:

"I prefer dbt build over dbt run in production" — shows test-driven mindset
"I'd start by checking the DAG and source freshness" — shows debugging discipline
"state:modified+ for CI" — shows scale-awareness
"Late-arriving data is the silent killer of incrementals" — shows real-world battle scars
"I'd add tests before refactoring" — shows engineering maturity


📌 What I'd Practice Before the Interview

Build a small dbt project from scratch — 5 models with incremental, snapshots, tests, macros
Read your own SQL out loud — explain it like you're teaching someone
Memorize the 4 materializations and their tradeoffs cold
Have 2-3 real stories ready (refactor, bug found, optimization win)
Know your numbers — "I reduced X from N hours to M minutes"
Practice "I don't know but here's how I'd find out" for unknowns


🎯 One-Line Summary

Senior dbt interviews aren't about memorizing syntax — they're about showing you've used dbt in production, hit real problems, debugged them, and made architectural decisions with tradeoffs in mind.

Use everything we've explored in this conversation:

The 15-day lookback bug you found → great story for Q10
The merge strategy deep-dive → perfect for Q6, Q13
The flag file orchestration → relevant for Q9, Q12
The duplicate detection pattern → good for Q11

You already have the experience. Now it's about packaging it confidently.
