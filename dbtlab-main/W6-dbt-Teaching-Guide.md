# ITC 6050 — dbt Teaching Guide

## Read this before the W6 Lab

> **Purpose:** This guide teaches you what dbt is, how it works, and what every command and concept does — so that when you open the lab exercise you already understand *why* you are running each step, not just *what* to type.
>
> **Prerequisite:** You have completed the dlt lab and loaded data into `raw_bookstore_<yourname>`. The tables `authors`, `books`, and `orders` must exist in that schema before you start this guide.

---

## 1. What is dbt?

**dbt** (data build tool) is an open-source tool that lets you write data transformations in SQL and run them in a repeatable, tested, and version-controlled way. It was created by Fishtown Analytics (now dbt Labs) and has become the industry standard for the **Transform** step in an ELT pipeline.

Before dbt, analysts would write ad-hoc SQL scripts, paste them into a scheduler, and hope no one renamed a column. dbt solves this by treating SQL transformations the same way software engineers treat code: with version control, tests, and documentation built in.

### What dbt is NOT

- It is **not** a data loader — it does not move data. That was done by dlt in the previous lab.
- It is **not** a database — it runs inside your existing database (PostgreSQL in this course).
- It is **not** an orchestrator — it does not schedule jobs. That is done by Airflow, Prefect, or similar tools.

---

## 2. Where dbt fits: the ELT stack

```
CSV files / Python lists
        │
        │  Extract + Load  (dlt — Week 5 lab)
        ▼
raw_bookstore_<yourname>
  authors, books, orders
        │
        │  Transform  ← THIS IS WHERE dbt LIVES
        ▼
dbt_dev_<yourname>
  stg_authors, stg_books, stg_orders
  fct_orders
        │
        │  Serve
        ▼
BI tools / reports
```

dbt reads the raw tables that dlt already loaded and transforms them into clean, tested, analytics-ready models — all using SQL that you write. Every transformation is a `.sql` file; dbt compiles it and runs it against Postgres.

---

## 3. Setting Up Your dbt Project

### Step 1 — Install dbt-core

Open a terminal and install dbt with the PostgreSQL adapter:

Mac / Linux:
```bash
pip3 install dbt-core dbt-postgres --break-system-packages
```

Windows:
```
pip install dbt-core dbt-postgres
```

### Step 2 — Verify the installation

```bash
dbt --version
```

Expected output:
```
Core: 1.x.x
```

> **If you see `dbt-fusion 2.0.0-preview...`:** You have two versions installed. Check with `which -a dbt` (Mac) or `where dbt` (Windows). Remove dbt-fusion with `rm ~/.local/bin/dbt` (Mac) and reopen your terminal. Run `dbt --version` again — you should now see `Core: 1.x.x`.

### Step 3 — Create a project folder and initialise

Create a dedicated folder for your dbt solution, navigate into it, and run `dbt init`:

Mac / Linux:
```bash
mkdir ~/W6-dbt-Teaching-Guide-Solution
cd ~/W6-dbt-Teaching-Guide-Solution
dbt init bookstore_dbt
```

Windows:
```
mkdir %USERPROFILE%\W6-dbt-Teaching-Guide-Solution
cd %USERPROFILE%\W6-dbt-Teaching-Guide-Solution
dbt init bookstore_dbt
```

`dbt init` will prompt you interactively:

```
Which database adapter would you like to use?
[1] postgres
Enter a number: 1

host (hostname for the instance): 172.20.14.29
port [5432]: 5432
user (dev username): admin
pass (dev password): <your password>
dbname (default database that dbt will build models in): shop_lab
schema (default schema that dbt will build models in): dbt_dev_<yourname>
threads (1 or more) [1]: 4
```

dbt creates the `bookstore_dbt/` project folder and saves the connection profile to `~/.dbt/profiles.yml` (outside the project so credentials are never committed to git).

### Step 4 — Verify the connection

```bash
cd bookstore_dbt
dbt debug
```

Expected output:
```
Connection test: OK connection ok
All checks passed!
```

---

## dbt Project Structure

After `dbt init`, the project folder contains:

```
~/.dbt/
└── profiles.yml             ← connection credentials (OUTSIDE the project — never commit this)

bookstore_dbt/
├── dbt_project.yml          ← project configuration (name, version, paths)
├── models/
│   ├── sources.yml          ← declare where raw data lives (raw_bookstore_<yourname>)
│   ├── staging/             ← clean and rename raw tables (1:1 with sources)
│   │   ├── stg_authors.sql
│   │   ├── stg_books.sql
│   │   ├── stg_orders.sql
│   │   └── staging.yml      ← column docs and tests for staging models
│   └── marts/               ← business-ready tables
│       ├── fct_orders.sql
│       └── marts.yml
├── seeds/                   ← small static CSV files loaded into the DB
├── snapshots/               ← SCD Type 2 history tracking
├── macros/                  ← reusable Jinja functions
├── tests/                   ← custom singular tests
└── target/                  ← compiled SQL output (auto-generated, git-ignored)
```

> **Clean start:** `dbt init` may create sample files (`customers.sql`, `orders.sql`, etc.) in `models/staging/` and `models/marts/` based on the jaffle shop demo. Delete them before creating your own:
> ```bash
> rm models/staging/* models/marts/*
> ```

### `dbt_project.yml`

The main configuration file. Key settings:

```yaml
name: bookstore_dbt
version: '1.0.0'
profile: bookstore_dbt      # must match a profile in ~/.dbt/profiles.yml

model-paths: ["models"]
seed-paths:  ["seeds"]
snapshot-paths: ["snapshots"]
macro-paths: ["macros"]

models:
  bookstore_dbt:
    staging:
      +materialized: view   # all models in staging/ are views by default
    marts:
      +materialized: table  # all models in marts/ are tables by default
```

### `profiles.yml`

Tells dbt how to connect to your database. Lives in `~/.dbt/profiles.yml` (outside the project so credentials are never committed to git).

The `dbt init` wizard creates `profiles.yml` automatically when you run it. You do not need to create it manually. It is saved outside the project folder so credentials are never accidentally committed to git:

- **Mac / Linux:** `~/.dbt/profiles.yml`
- **Windows:** `C:\Users\<YourUsername>\.dbt\profiles.yml`

To view it after running `dbt init`:

Mac / Linux:
```bash
cat ~/.dbt/profiles.yml
```

Windows:
```
type %USERPROFILE%\.dbt\profiles.yml
```

The file will look like this:

```yaml
bookstore_dbt:
  outputs:
    dev:
      dbname: shop_lab
      host: 172.20.14.29
      pass: yourpassword
      port: 5432
      schema: dbt_dev_<yourname>
      threads: 4
      type: postgres
      user: admin
  target: dev
```

> **Note:** dbt uses `pass:` (not `password:`) and `dbname:` (not `database:`). This is the exact format that `dbt init` generates. Replace `yourpassword` with your actual password and `<yourname>` with your name (e.g. `dbt_dev_maria`).

Save and close the file.

> **Shared classroom database:** Use your own name in `schema` — e.g. `dbt_dev_maria`. This keeps your dbt output isolated from other students, exactly as you did with `raw_bookstore_<yourname>` in the dlt lab.

---

## 4. Why Staging Models?

Before writing any SQL, it helps to understand the two-layer approach dbt uses and why.

When dlt loaded your bookstore data into `raw_bookstore_<yourname>`, it created three tables exactly as they came from the source — column names, types, and all. Raw tables are great for storage but messy to query: column names may be abbreviated, types may need casting, and data from different tables needs to be joined before it is useful to an analyst.

dbt solves this with two layers:

**Staging layer** — one model per raw table. Each staging model does one job: clean and standardise a single raw table. No joins, no business logic. Just rename columns, cast types, and filter out bad rows. Staging models are the single source of truth for each entity.

**Mart layer** — joins and aggregates staging models into business-ready tables. A mart model answers a specific question, like "show me every order with the book title and author name."

```
raw_bookstore_<yourname>       Staging layer            Mart layer
────────────────────────       ─────────────            ──────────

authors  ──────────────▶  stg_authors  ────────────┐
                                                     ├──▶  fct_orders
books    ──────────────▶  stg_books   ────────────┤
                                                     │
orders   ──────────────▶  stg_orders  ────────────┘
```

The key benefit: if the raw `authors` table ever renames a column, you fix it in one place (`stg_authors.sql`) and every downstream mart automatically inherits the fix.

### What each model does

`stg_authors` reads `raw_bookstore_<yourname>.authors` and renames `name` → `author_name` and `born` → `birth_year` for clarity.

`stg_books` reads `raw_bookstore_<yourname>.books`, renames `year` → `published_year`, casts `rating` to `NUMERIC(3,1)`, and filters out rows with no title.

`stg_orders` reads `raw_bookstore_<yourname>.orders`, renames `total` → `total_usd`, casts `order_date` to `DATE`, and filters out zero-value orders.

`fct_orders` joins all three staging models on `book_id` and `author_id` to produce a single flat table with everything an analyst needs in one row: order details, book title, genre, rating, author name, and nationality.

---

## 5. Step-by-Step: Building Your Models

### Step 1 — Declare your sources

Before staging models can query the raw tables, you must tell dbt where those tables live. Create the file `models/sources.yml`:

```yaml
version: 2
sources:
  - name: raw
    schema: raw_bookstore_<yourname>
    tables:
      - name: authors
      - name: books
      - name: orders
```

This maps the alias `raw` to your actual schema. Every time you write `{{ source('raw', 'books') }}` in a model, dbt resolves it to `raw_bookstore_<yourname>.books`.

### Step 2 — Create the staging models

Create the folders and files:

```bash
mkdir -p models/staging models/marts
```

**`models/staging/stg_authors.sql`**

```sql
SELECT
    author_id,
    name                    AS author_name,
    nationality,
    born                    AS birth_year
FROM {{ source('raw', 'authors') }}
```

**`models/staging/stg_books.sql`**

```sql
SELECT
    book_id,
    title,
    author_id,
    genre,
    year                    AS published_year,
    rating::NUMERIC(3,1)    AS rating,
    available
FROM {{ source('raw', 'books') }}
WHERE title IS NOT NULL
```

**`models/staging/stg_orders.sql`**

```sql
SELECT
    order_id,
    customer_id,
    book_id,
    quantity,
    total::NUMERIC(10,2)    AS total_usd,
    order_date::DATE        AS ordered_on
FROM {{ source('raw', 'orders') }}
WHERE total > 0
```

### Step 3 — Run the staging models and verify

Run this from inside the `bookstore_dbt/` folder (where `dbt_project.yml` lives), not from inside `models/`:

```bash
dbt run --select "staging.*"
```

> **zsh users:** The quotes are required. Without them zsh tries to expand `staging.*` as a file glob and throws `no matches found`.

Expected output:
```
1 of 3 OK created sql view model dbt_dev_<yourname>.stg_authors
2 of 3 OK created sql view model dbt_dev_<yourname>.stg_books
3 of 3 OK created sql view model dbt_dev_<yourname>.stg_orders
Completed successfully  PASS=3 WARN=0 ERROR=0
```

Open DBeaver and check your `dbt_dev_<yourname>` schema — you should see three new views. Query one to confirm the column names are clean:

```sql
SELECT * FROM dbt_dev_<yourname>.stg_books LIMIT 5;
```

### Step 4 — Create the mart model

Create `models/marts/fct_orders.sql`:

```sql
SELECT
    o.order_id,
    o.customer_id,
    o.ordered_on,
    o.quantity,
    o.total_usd,
    b.title                 AS book_title,
    b.genre,
    b.rating,
    a.author_name,
    a.nationality
FROM {{ ref('stg_orders') }}  o
JOIN {{ ref('stg_books') }}   b USING (book_id)
JOIN {{ ref('stg_authors') }} a USING (author_id)
```

Notice `fct_orders` uses `{{ ref() }}` — not `{{ source() }}` — because it is joining other dbt models, not raw tables. dbt reads these `ref()` calls and automatically knows to run the three staging models first.

### Step 5 — Run all models

Always run `dbt` commands from inside the `bookstore_dbt/` folder (where `dbt_project.yml` lives):

```bash
cd ~/W6-dbt-Teaching-Guide-Solution/bookstore_dbt
dbt run
```

Expected output:
```
1 of 4 OK created sql view model dbt_dev_<yourname>.stg_authors
2 of 4 OK created sql view model dbt_dev_<yourname>.stg_books
3 of 4 OK created sql view model dbt_dev_<yourname>.stg_orders
4 of 4 OK created sql table model dbt_dev_<yourname>.fct_orders
```

`fct_orders` is a `table` (not a view) because the `marts` folder is configured with `+materialized: table` in `dbt_project.yml`. Query it in DBeaver:

```sql
SELECT * FROM dbt_dev_<yourname>.fct_orders LIMIT 10;
```

You should see orders with `book_title`, `author_name`, `genre`, and `rating` all in one row — the result of joining three raw tables through three staging models.

---

## 6. `source()` and `ref()`

These two Jinja functions are the heart of dbt's dependency tracking.

### `{{ source('source_name', 'table_name') }}`

Used in **staging models** to reference raw tables loaded by dlt. You must declare sources in a `sources.yml` file first.

```yaml
# models/sources.yml
version: 2
sources:
  - name: raw
    schema: raw_bookstore_<yourname>   # ← the dlt dataset_name
    tables:
      - name: authors
      - name: books
      - name: orders
```

Then in a staging model:

```sql
SELECT * FROM {{ source('raw', 'books') }}
-- compiles to: SELECT * FROM raw_bookstore_<yourname>.books
```

### `{{ ref('model_name') }}`

Used to reference **another dbt model**. dbt resolves the schema automatically and builds a dependency graph so models run in the correct order.

```sql
-- models/marts/fct_orders.sql
SELECT
    o.order_id,
    b.title     AS book_title,
    a.author_name
FROM {{ ref('stg_orders') }}  o   -- depends on stg_orders
JOIN {{ ref('stg_books') }}   b USING (book_id)
JOIN {{ ref('stg_authors') }} a USING (author_id)
```

dbt sees the three `ref()` calls and knows it must run `stg_orders`, `stg_books`, and `stg_authors` before `fct_orders`.

> **Rule:** Always use `source()` for raw tables (loaded by dlt), always use `ref()` for other dbt models. Never hard-code schema names like `raw_bookstore_mk.books` inside a model.

---

## 8. Testing

dbt has two types of tests: **generic tests** defined in `.yml` files, and **singular tests** written as custom SQL. Both must return zero rows to pass.

### Step 1 — Create generic tests in `staging.yml`

Generic tests check standard data quality rules — unique keys, no nulls, valid foreign keys. Create `models/staging/staging.yml`:

```yaml
version: 2
models:
  - name: stg_authors
    columns:
      - name: author_id
        tests:
          - unique
          - not_null

  - name: stg_books
    columns:
      - name: book_id
        tests:
          - unique
          - not_null
      - name: rating
        tests:
          - not_null
      - name: author_id
        tests:
          - not_null
          - relationships:
              arguments:
                to: ref('stg_authors')
                field: author_id

  - name: stg_orders
    columns:
      - name: order_id
        tests:
          - unique
          - not_null
      - name: book_id
        tests:
          - not_null
          - relationships:
              arguments:
                to: ref('stg_books')
                field: book_id
```

> **dbt 1.12+ syntax:** The `relationships` test requires arguments nested under `arguments:`. Older tutorials show `to:` and `field:` directly under `relationships:` — that still works but triggers a deprecation warning.

The `relationships` test checks referential integrity — every `author_id` in `stg_books` must exist in `stg_authors`, and every `book_id` in `stg_orders` must exist in `stg_books`.

### Step 2 — Create singular tests

Singular tests are plain SQL files in the `tests/` folder. They return the rows that **fail** the test — zero rows means the test passes.

Create `tests/assert_positive_order_total.sql`:

```sql
SELECT *
FROM {{ ref('stg_orders') }}
WHERE total_usd <= 0
```

Create `tests/assert_valid_rating.sql`:

```sql
SELECT *
FROM {{ ref('stg_books') }}
WHERE rating < 0 OR rating > 5
```

### Step 3 — Run the tests

```bash
dbt test
```

Expected output:
```
1 of 6 PASS unique_stg_authors_author_id
2 of 6 PASS not_null_stg_books_book_id
3 of 6 PASS relationships_stg_books_author_id__author_id__ref_stg_authors_
4 of 6 PASS unique_stg_orders_order_id
5 of 6 PASS assert_positive_order_total
6 of 6 PASS assert_valid_rating
Completed successfully  PASS=6 WARN=0 ERROR=0
```

To test a single model only:

```bash
dbt test --select stg_books
```

---

## 9. Seeds

Seeds are small CSV files you place in the `seeds/` folder. dbt loads them as tables in your target schema. Useful for static lookups that change rarely — for example a genre classification table.

### Step 1 — Create `seeds/genre_map.csv`

Create the file `seeds/genre_map.csv` with the following content:

```
genre,category,is_fiction
Dystopian,Fiction,true
Satire,Fiction,true
Psychological,Fiction,true
Absurdist,Fiction,true
Historical,Fiction,true
Magical Realism,Fiction,true
Modernist,Fiction,true
Epic,Fiction,true
Romance,Fiction,true
War,Fiction,true
Literary Fiction,Fiction,true
Short Stories,Fiction,true
Philosophical,Fiction,true
Existentialist,Fiction,true
Romantic,Fiction,true
Realist,Fiction,true
Science Fiction,Fiction,true
Comedy,Fiction,true
```

### Step 2 — Load the seed

```bash
dbt seed
```

Expected output:
```
1 of 1 OK loaded seed file dbt_dev_<yourname>.genre_map
Completed successfully  PASS=1
```

Verify in DBeaver:
```sql
SELECT * FROM dbt_dev_<yourname>.genre_map;
-- expected: 18 rows
```

### Step 3 — Create `agg_sales_by_genre.sql`

Now use the seed in a new mart model that joins orders to books and enriches the result with genre metadata. Create `models/marts/agg_sales_by_genre.sql`:

```sql
SELECT
    b.genre,
    g.category,
    g.is_fiction,
    COUNT(o.order_id)        AS total_orders,
    SUM(o.quantity)          AS books_sold,
    SUM(o.total_usd)         AS total_revenue,
    AVG(b.rating)            AS avg_rating
FROM {{ ref('stg_orders') }}     o
JOIN {{ ref('stg_books') }}      b USING (book_id)
LEFT JOIN {{ ref('genre_map') }} g USING (genre)
GROUP BY b.genre, g.category, g.is_fiction
ORDER BY total_revenue DESC
```

Notice `genre_map` is referenced with `{{ ref('genre_map') }}` — exactly like any other dbt model. dbt knows it's a seed and handles it automatically.

### Step 4 — Run and verify

```bash
dbt run --select agg_sales_by_genre
```

Query it in DBeaver:
```sql
SELECT * FROM dbt_dev_<yourname>.agg_sales_by_genre;
```

You should see one row per genre with total orders, books sold, revenue, and average rating — ready to plug into a BI tool or Streamlit dashboard.

---

## 10. Snapshots (SCD Type 2)

A **snapshot** tracks how a row changes over time. Every time a tracked column changes, dbt closes the old version of the row (sets `dbt_valid_to`) and inserts a new one. This is a **Slowly Changing Dimension Type 2** — the standard way to preserve history in a data warehouse.

We will track changes to `rating` and `available` on the books table.

### Step 1 — Create the snapshot file

Create `snapshots/snap_books.sql`:

```sql
{% snapshot snap_books %}

{{
  config(
    target_schema = 'snapshots_<yourname>',
    unique_key    = 'book_id',
    strategy      = 'check',
    check_cols    = ['rating', 'available']
  )
}}

SELECT
    book_id,
    title,
    author_id,
    genre,
    rating,
    available
FROM {{ source('raw', 'books') }}

{% endsnapshot %}
```

`strategy = 'check'` tells dbt to compare the values of `check_cols` between runs and flag any row where they changed. `target_schema` is a separate schema so snapshot history is kept apart from your regular models.

### Step 2 — Run the snapshot for the first time

```bash
dbt snapshot
```

Expected output:
```
1 of 1 OK snapshotted snapshots_<yourname>.snap_books
```

Verify — every book should have `dbt_valid_to = NULL` (all rows are current):

```sql
SELECT book_id, title, rating, available, dbt_valid_from, dbt_valid_to
FROM snapshots_<yourname>.snap_books
ORDER BY book_id;
-- expected: 35 rows, all dbt_valid_to = NULL
```

### Step 3 — Change some ratings in `books.csv`

Open `files/books.csv` in your dlt lab folder and update a few ratings, for example:

| book_id | title | old rating | new rating |
|---|---|---|---|
| 1 | 1984 | 4.8 | 4.9 |
| 3 | Crime and Punishment | 4.7 | 4.6 |
| 12 | One Hundred Years of Solitude | 4.8 | 5.0 |

Also change `available` for one book from `true` to `false`.

### Step 4 — Re-run the dlt pipeline

Go to your dlt lab folder and reload the books:

```bash
cd ~/W6-dlt-Teaching-Guide-Solution
python3 pipeline_bookstore_csv.py
```

This merges the updated ratings into `raw_bookstore_<yourname>.books`.

### Step 5 — Run the snapshot again

```bash
cd ~/W6-dbt-Teaching-Guide-Solution/bookstore_dbt
dbt snapshot
```

### Step 6 — Query the history

```sql
SELECT book_id, title, rating, available, dbt_valid_from, dbt_valid_to
FROM snapshots_<yourname>.snap_books
WHERE book_id IN (1, 3, 12)
ORDER BY book_id, dbt_valid_from;
```

You should see **two rows** for each changed book:

| book_id | title | rating | dbt_valid_from | dbt_valid_to |
|---|---|---|---|---|
| 1 | 1984 | 4.8 | 2026-06-22 13:00 | 2026-06-22 14:00 |
| 1 | 1984 | 4.9 | 2026-06-22 14:00 | NULL |

The first row shows the old rating with `dbt_valid_to` set — it is now historical. The second row shows the new rating with `dbt_valid_to = NULL` — it is the current version. Books that did not change still have only one row.

| Column | Meaning |
|---|---|
| `dbt_valid_from` | When this version became current |
| `dbt_valid_to` | When it was superseded (NULL = still current) |
| `dbt_scd_id` | Unique ID for each historical version |

---

## 11. Jinja and Macros

dbt models are not plain SQL — they are **Jinja templates**. Jinja lets you use variables, loops, and functions inside SQL files. dbt compiles the Jinja into plain SQL before running it.

### Jinja syntax

| Syntax | Purpose |
|---|---|
| `{{ expression }}` | Output a value |
| `{% statement %}` | Control flow (if, for, set) |
| `{# comment #}` | Comment (not included in compiled SQL) |

### Variables

```sql
-- Set a variable in dbt_project.yml:
vars:
  min_rating: 4.0

-- Use it in a model:
WHERE rating >= {{ var("min_rating") }}
```

### if / else

```sql
{% if target.name == 'prod' %}
  WHERE ordered_on >= CURRENT_DATE - INTERVAL '90 days'
{% else %}
  WHERE ordered_on >= CURRENT_DATE - INTERVAL '7 days'   -- smaller dataset in dev
{% endif %}
```

`target.name` is `dev` or `prod` depending on which profile target you used when running dbt.

### Macros

A **macro** is a reusable Jinja function stored in the `macros/` folder.

```sql
-- macros/rating_band.sql
{% macro rating_band(column_name) %}
    CASE
        WHEN {{ column_name }} >= 4.5 THEN 'Excellent'
        WHEN {{ column_name }} >= 4.0 THEN 'Good'
        WHEN {{ column_name }} >= 3.5 THEN 'Average'
        ELSE 'Below Average'
    END
{% endmacro %}
```

Use it in any model:

```sql
-- models/marts/fct_orders.sql
SELECT
    order_id,
    book_title,
    rating,
    {{ rating_band('rating') }}  AS rating_band
FROM {{ ref('stg_orders') }}
JOIN {{ ref('stg_books') }} USING (book_id)
```

---

## 12. Documentation

Every model, source, and column can be documented in `.yml` files. dbt generates a searchable website from these descriptions plus the auto-detected lineage graph.

```yaml
# models/marts/marts.yml
version: 2
models:
  - name: fct_orders
    description: >
      One row per order. Joins orders to books and authors.
      Use this model for revenue analysis and reading trend reports.
    columns:
      - name: order_id
        description: "Primary key. Unique per order."
        tests:
          - unique
          - not_null
      - name: total_usd
        description: "Order total in USD."
      - name: book_title
        description: "Title of the book ordered."
      - name: author_name
        description: "Full name of the book's author."
      - name: genre
        description: "Literary genre of the book."

  - name: agg_sales_by_genre
    description: >
      One row per genre. Aggregates orders, books sold, revenue and average rating.
      Use this model for genre performance analysis.
    columns:
      - name: genre
        description: "Literary genre."
      - name: category
        description: "Broad category from the genre_map seed."
      - name: is_fiction
        description: "Whether the genre is fiction (true/false)."
      - name: total_orders
        description: "Number of orders for this genre."
      - name: books_sold
        description: "Total quantity of books sold."
      - name: total_revenue
        description: "Total revenue in USD."
      - name: avg_rating
        description: "Average book rating for this genre."
```

Generate and browse:

```bash
dbt docs generate
dbt docs serve       # http://localhost:8080
```

The lineage graph is interactive — click any node to see its SQL, upstream sources, and downstream dependents.

---

## 13. Core Commands Reference

### `dbt debug`

Tests the database connection and validates your configuration files. Always run this first.

```bash
dbt debug
```

If it fails, check `~/.dbt/profiles.yml` for typos in host, port, user, or password.

---

### `dbt compile`

Compiles your Jinja SQL into plain SQL without running it. The compiled output appears in `target/compiled/` — useful for inspecting exactly what dbt will execute.

```bash
dbt compile --select stg_books
```

---

### `dbt run`

Compiles and executes your models against the database. Always run from inside the `bookstore_dbt/` folder.

```bash
dbt run                          # run all models
dbt run --select stg_books       # run one model
dbt run --select +fct_orders     # run a model and all its upstream dependencies
dbt run --select stg_books+      # run a model and everything downstream
dbt run --select "staging.*"       # run all models in a folder
```

---

### `dbt test`

Runs data quality tests defined in `.yml` files. Tests are SQL queries that must return zero rows to pass.

```bash
dbt test                         # test all models
dbt test --select stg_books      # test one model
```

---

### `dbt seed`

Loads small CSV files from `seeds/` into the database as tables.

```bash
dbt seed
dbt seed --select genre_map
```

---

### `dbt snapshot`

Runs snapshot models that track historical changes (SCD Type 2).

```bash
dbt snapshot
```

---

### `dbt docs generate` and `dbt docs serve`

Builds and opens an interactive documentation website with a lineage graph.

```bash
dbt docs generate
dbt docs serve       # opens http://localhost:8080
```

---

### Quick Reference Table

| Command | What it does |
|---|---|
| `dbt init bookstore_dbt` | Create a new project |
| `dbt debug` | Test database connection |
| `dbt compile --select stg_books` | Compile Jinja → plain SQL (no DB changes) |
| `dbt run` | Run all models |
| `dbt run --select stg_books` | Run one model |
| `dbt run --select +fct_orders` | Run model + all upstream dependencies |
| `dbt run --select stg_books+` | Run model + all downstream dependents |
| `dbt run --select "staging.*"` | Run all models in a folder |
| `dbt test` | Run all data tests |
| `dbt test --select stg_books` | Test one model |
| `dbt seed` | Load CSV seeds into the database |
| `dbt snapshot` | Run snapshot models (SCD Type 2) |
| `dbt docs generate` | Build documentation site |
| `dbt docs serve` | Open documentation in browser |
| `dbt source freshness` | Check source table staleness |
| `dbt clean` | Delete the `target/` and `dbt_packages/` folders |

---

## 14. How a `dbt run` Works — Step by Step

Understanding the internals helps you debug problems.

1. **Parse** — dbt reads every `.sql` and `.yml` file in your project.
2. **Build the DAG** — dbt resolves all `ref()` and `source()` calls and builds a Directed Acyclic Graph of dependencies.
3. **Compile** — dbt renders each model's Jinja template into plain SQL and writes it to `target/compiled/`.
4. **Execute** — dbt wraps each compiled SELECT in `CREATE VIEW AS` or `CREATE TABLE AS` and runs it against Postgres.
5. **Report** — dbt prints a summary: how many models passed, failed, or were skipped.

For our bookstore project, the DAG looks like this:

```
raw_bookstore_<yourname>.authors  ──▶  stg_authors ──┐
raw_bookstore_<yourname>.books    ──▶  stg_books   ──┼──▶  fct_orders
raw_bookstore_<yourname>.orders   ──▶  stg_orders  ──┘
```

If `stg_books` fails, dbt automatically skips `fct_orders` — it won't try to build a model whose dependency is broken.

---

## 15. Common Errors and Fixes

**`Relation "raw_bookstore_<yourname>.books" does not exist`**
The dlt pipeline has not been run yet, or it used a different `dataset_name`. Run the dlt pipeline first, then check the schema name in `sources.yml` matches exactly.

**`dbt test` fails with `unique` on `book_id`**
There are duplicate `book_id` values in the source. Run:
```sql
SELECT book_id, COUNT(*) FROM raw_bookstore_<yourname>.books
GROUP BY book_id HAVING COUNT(*) > 1;
```

**`relationships` test fails on `author_id` in `stg_books`**
A book references an `author_id` that doesn't exist in `stg_authors`. This means the dlt load was incomplete — re-run the authors pipeline first, then the books pipeline.

**Model runs but produces wrong results**
Run `dbt compile --select fct_orders` and inspect `target/compiled/` — read the plain SQL to see exactly what dbt executed.

**`Nothing to do` on incremental run**
Your `WHERE` clause in the `{% if is_incremental() %}` block is not returning any new rows. Check the `MAX(ordered_on)` in the existing table against the source orders.

**`profiles.yml` not found**
dbt looks for it in `~/.dbt/profiles.yml`. Run `dbt debug` to see exactly where dbt is searching.

**`schema: dbt_dev_<yourname>` not created**
dbt creates the schema automatically on first `dbt run`. If it fails with a permissions error, ask your instructor to grant `CREATE SCHEMA` rights on the server.

**`relationships` test FAIL — Got 24 results`**
The test is working correctly — it caught a real data gap. `stg_books` references author IDs that don't exist in `stg_authors`. This happens when the JSON pipeline (which only loads 4 authors) was run but the CSV pipeline (which loads all 15 authors) was not. Fix: go back to your dlt lab folder and run the CSV pipeline to load the full authors table, then rerun `dbt test`.

**`MissingArgumentsPropertyInGenericTestDeprecation` warning**
dbt 1.12 requires `relationships` test arguments nested under `arguments:`. Update `staging.yml` to use the new syntax shown in Section 8.

---

*You are now ready for the W6 Lab. Open `W6-Lab-Warehousing-ELT.md` and work through the steps — every command you will run is explained in this guide.*

---

## 16. Bonus: Visualising dbt Data with Streamlit

Streamlit is a Python library that turns a script into an interactive web app. It connects directly to PostgreSQL and queries the models dbt built — no extra tooling needed. This completes the full ELT stack:

```
CSV files
   │  dlt  (Extract + Load)
   ▼
raw_bookstore_<yourname>
   │  dbt  (Transform)
   ▼
dbt_dev_<yourname>  ←  fct_orders, agg_sales_by_genre
   │  Streamlit  (Serve / Visualise)
   ▼
Interactive dashboard in your browser
```

### Step 1 — Install dependencies

```bash
pip3 install streamlit psycopg2-binary pandas --break-system-packages
```

Verify:
```bash
streamlit --version
```

### Step 2 — Protect your credentials

Streamlit has its own secrets file. In VS Code, create a new folder called `.streamlit` inside your `bookstore_dbt` project folder, then create a new file inside it called `secrets.toml`. Paste the following content:

```
[postgres]
host     = "172.20.14.29"
port     = 5432
dbname   = "shop_lab"
user     = "admin"
password = "yourpassword"
```

Then open `.gitignore` and add this line so the file is never committed:
```
.streamlit/secrets.toml
```

### Step 3 — Create `app.py`

Create `app.py` in your `bookstore_dbt` folder:

```python
import streamlit as st
import pandas as pd
import psycopg2

# --- Connection using secrets.toml ---
conn = psycopg2.connect(
    host     = st.secrets["postgres"]["host"],
    port     = st.secrets["postgres"]["port"],
    dbname   = st.secrets["postgres"]["dbname"],
    user     = st.secrets["postgres"]["user"],
    password = st.secrets["postgres"]["password"]
)

SCHEMA = "dbt_dev_mk"   # change to your schema

st.title("Bookstore Sales Dashboard")

# --- Revenue by genre (from agg_sales_by_genre mart) ---
st.header("Revenue by Genre")
df_genre = pd.read_sql(f"""
    SELECT genre, category, total_orders, books_sold, total_revenue, avg_rating
    FROM {SCHEMA}.agg_sales_by_genre
    ORDER BY total_revenue DESC
""", conn)

st.bar_chart(df_genre.set_index("genre")["total_revenue"])
st.dataframe(df_genre)

# --- Top authors by revenue ---
st.header("Top Authors by Revenue")
df_authors = pd.read_sql(f"""
    SELECT
        author_name,
        COUNT(*)        AS total_orders,
        SUM(total_usd)  AS total_revenue
    FROM {SCHEMA}.fct_orders
    GROUP BY author_name
    ORDER BY total_revenue DESC
    LIMIT 10
""", conn)

st.bar_chart(df_authors.set_index("author_name")["total_revenue"])
st.dataframe(df_authors)

# --- All orders ---
st.header("All Orders")
df_orders = pd.read_sql(f"""
    SELECT order_id, ordered_on, book_title, author_name, genre, quantity, total_usd
    FROM {SCHEMA}.fct_orders
    ORDER BY ordered_on DESC
""", conn)

st.dataframe(df_orders)

conn.close()
```

### Step 4 — Run the app

```bash
streamlit run app.py
```

Streamlit opens a browser tab at `http://localhost:8501`. You will see:
- a bar chart of revenue by genre
- a bar chart of top 10 authors by revenue
- a full orders table

Every time you run `dbt run` the dashboard reflects the latest data — no extra steps needed.

### Step 5 — Stop the app

Press `Ctrl+C` in the terminal to stop the Streamlit server.
