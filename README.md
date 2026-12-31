# Olist Brazilian E-Commerce: End-to-End Data Platform on Microsoft Fabric

![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Lakehouse-0078D4)
![PySpark](https://img.shields.io/badge/PySpark-Notebooks-E25A1C)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Bronze%20%7C%20Silver%20%7C%20Gold-00ADD4)
![Power BI](https://img.shields.io/badge/Power%20BI-Semantic%20Model%20%26%20Report-F2C811)
![License](https://img.shields.io/badge/License-MIT-green)

A complete data engineering project: nine raw CSV files are loaded, cleaned and modelled into a **Galaxy schema** on **Microsoft Fabric**, orchestrated by a single **Data Pipeline**, and served to a **Power BI** report through a semantic model.

![Report landing page](Images/landing%20page.png)

---

## Table of contents

1. [Project overview](#1-project-overview)
2. [Architecture](#2-architecture)
3. [Tech stack](#3-tech-stack)
4. [Dataset](#4-dataset)
5. [Repository structure](#5-repository-structure)
6. [Bronze layer](#6-bronze-layer)
7. [Silver layer](#7-silver-layer)
8. [Gold layer](#8-gold-layer)
9. [Orchestration](#9-orchestration)
10. [Data quality and reconciliation](#10-data-quality-and-reconciliation)
11. [Semantic model and report](#11-semantic-model-and-report)
12. [Key design decisions](#12-key-design-decisions)
13. [Challenges and how I solved them](#13-challenges-and-how-i-solved-them)
14. [How to reproduce](#14-how-to-reproduce)
15. [Future improvements](#15-future-improvements)
16. [Author](#16-author)

---

## 1. Project overview

Olist is a Brazilian marketplace. Its public dataset holds about 100,000 orders placed between 2016 and 2018, split across nine CSV files (orders, items, payments, reviews, customers, sellers, products, geolocation and a category translation table).

The goal of this project is to turn those raw files into a **reliable, analysis-ready model** and to automate the whole process.

What the project delivers:

- A **Medallion architecture** (Bronze, Silver, Gold) inside one Fabric Lakehouse.
- **18 PySpark notebooks**: 8 for Silver and 10 for Gold, one per table.
- A **Galaxy schema** with 3 fact tables and 7 dimension tables, including a **Slowly Changing Dimension (Type 2)** and **junk dimensions**.
- A **metadata-driven pipeline** that loads Bronze, runs every notebook in the right order, retries on failure and runs on a daily schedule.
- **Built-in data quality**: bad rows are never silently deleted, they are moved to `rejected_*` tables with a reason.
- A **semantic model** and a **Power BI report** on top of the Gold layer.

---

## 2. Architecture

```mermaid
flowchart LR
    A["9 CSV files<br/>Files/olist_raw"] -->|"Copy activity in ForEach"| B[("Bronze<br/>raw Delta tables")]
    B -->|"PySpark notebooks"| C[("Silver<br/>cleaned data<br/>+ rejected rows")]
    C -->|"PySpark notebooks"| D[("Gold<br/>star schema")]
    D --> E["Semantic model"]
    E --> F["Power BI report"]
```

All three layers live in one Lakehouse (`olist_lakehouse`) as Delta tables, in three schemas: `Bronze`, `Silver` and `Gold`.

### The pipeline

![Data pipeline](Images/pipeline.png)

---

## 3. Tech stack

| Area | Technology |
|---|---|
| Platform | Microsoft Fabric (Lakehouse, OneLake) |
| Storage format | Delta Lake |
| Processing | Apache Spark, PySpark notebooks |
| Orchestration | Fabric Data Pipeline (Data Factory) |
| Modelling | Dimensional modelling (Galaxy schema) |
| Serving | Power BI semantic model and report, DAX |
| Version control | Git and GitHub |

---

## 4. Dataset

**Brazilian E-Commerce Public Dataset by Olist** (Kaggle): <https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce>

| Source file | Rows | Content |
|---|---:|---|
| `olist_orders_dataset` | 99,441 | Orders, status and five dates |
| `olist_order_items_dataset` | 112,650 | One row per item (there is no quantity column) |
| `olist_order_payments_dataset` | 103,886 | One row per payment |
| `olist_order_reviews_dataset` | 99,224 | Score and Portuguese comment |
| `olist_customers_dataset` | 99,441 | `customer_id` changes per order, `customer_unique_id` is the real person |
| `olist_products_dataset` | 32,951 | Category, size and weight |
| `olist_sellers_dataset` | 3,095 | Seller city and state |
| `olist_geolocation_dataset` | 1,000,163 | Coordinates per zip code |
| `product_category_name_translation` | 71 | Portuguese to English categories |

---

## 5. Repository structure

```text
Olist-Brazilian-E-Commerce-Microsoft-Fabric/
├── silver/              # 8 PySpark notebooks, one per Silver table
├── gold/                # 10 PySpark notebooks: 7 dimensions and 3 facts
├── Report pbix/         # Power BI report file
├── Images/              # Pipeline and report screenshots
├── LICENSE              # MIT
└── README.md
```

---

## 6. Bronze layer

**Rule: copy the data exactly as it arrives, change nothing.**

- A single **Copy activity inside a ForEach** loads all nine files. The list of files and target tables is a pipeline **parameter** (JSON array), so the pipeline is *metadata-driven*: adding a file means adding one line.
- Every column stays as text, because CSV has no data types.
- Table action is **Overwrite**, so a re-run never duplicates rows.
- The reviews file needs **Multiline rows** enabled (customer comments contain line breaks).

Bronze was verified by comparing the row count of every table with the known size of the source (see the table in [Dataset](#4-dataset)).

---

## 7. Silver layer

Silver turns raw text into trusted, typed data. All eight notebooks follow the same recipe:

1. Read the Bronze table.
2. Clean and cast (trim, case, zero-padded zip codes, dates and numbers).
3. Remove duplicates on the business key.
4. Apply quality rules and give each bad row a `reject_reason`.
5. Split into **valid** rows and **rejected** rows (with the reason and a timestamp).
6. Add derived columns.
7. Write Delta tables with overwrite.
8. Print `before | valid | rejected` to check that no row was lost.

| Notebook | Main work | Valid | Rejected |
|---|---|---:|---:|
| `nb_silver_orders` | Timestamps, delivery and delay days, `is_late`, `arrival_bucket`, `is_valid_order` | 99,433 | 8 |
| `nb_silver_customers` | Text cleaning, zip padding | 99,441 | 0 |
| `nb_silver_order_items` | Types, price bands, integrity check against orders | 112,642 | 8 |
| `nb_silver_products` | English categories, size and weight groups, manual fix for 2 untranslated categories | 32,951 | 0 |
| `nb_silver_sellers` | Text cleaning, suspicious city flag | 3,095 | 0 |
| `nb_silver_order_payments` | Payment type groups, instalment and zero-value flags | 103,878 | 8 |
| `nb_silver_order_reviews` | Comment cleaning, sentiment, Portuguese keyword flags | 99,216 | 8 |
| `nb_silver_geolocation` | One row per zip code, coordinates outside Brazil rejected | 19,010 zips | 42 |

**One root cause, several rejected tables.** Eight orders are marked *delivered* but have no delivery date. They are rejected, and their items, payments and reviews are rejected with them, so no child row ever points to a missing parent (referential integrity enforced in code).

---

## 8. Gold layer

Gold is a **Galaxy schema** built for analysis.

```mermaid
erDiagram
    dim_date ||--o{ fact_order_items : "date_key"
    dim_date ||--o{ fact_payments : "date_key"
    dim_date ||--o{ fact_reviews_by_order : "date_key"
    dim_date ||--o{ fact_reviews_by_order : "review_date_key (inactive)"
    dim_customer ||--o{ fact_order_items : "customer_key"
    dim_customer ||--o{ fact_payments : "customer_key"
    dim_customer ||--o{ fact_reviews_by_order : "customer_key"
    dim_product ||--o{ fact_order_items : "product_key"
    dim_seller ||--o{ fact_order_items : "seller_key"
    dim_order_profile ||--o{ fact_order_items : "order_profile_key"
    dim_payment_profile ||--o{ fact_payments : "payment_profile_key"
    dim_review_profile ||--o{ fact_reviews_by_order : "review_profile_key"
```

| Table | Grain (one row =) | Rows |
|---|---|---:|
| `dim_date` | one calendar day (2016-01-01 to 2018-12-31) | 1,096 |
| `dim_customer` | one **version** of a customer (SCD Type 2) | 96,212 (96,088 current) |
| `dim_product` | one product | 32,951 |
| `dim_seller` | one seller | 3,095 |
| `dim_order_profile` | one combination of order flags (junk dimension) | 133 |
| `dim_payment_profile` | one combination of payment flags (junk dimension) | small |
| `dim_review_profile` | one combination of review flags (junk dimension) | small |
| `fact_order_items` | one item in an order | 112,642 |
| `fact_payments` | one payment | 103,878 |
| `fact_reviews_by_order` | one order (its latest review) | about 98 thousand |

### Modelling techniques used

- **Surrogate keys as hashes.** Keys are built with `xxhash64` on the business key. The same input always gives the same key, so every notebook can run on its own and a fact can compute a key without reading the dimension.
- **SCD Type 2 on `dim_customer`.** I first measured the change: 122 customers had a different city or state between orders (39 changed state, 83 changed city only), and I proved they were real changes, not spelling variants. Facts pick the customer version that was valid at purchase time.
- **Junk dimensions.** Low-variety flags (order status, `is_late`, payment type, sentiment, keyword flags and so on) are grouped into three small tables, so the facts stay narrow. Only combinations that really exist are created.
- **Degenerate dimensions.** `order_id`, `order_item_id`, `payment_sequential` and `review_id` stay in the facts.
- **Conformed dimensions, no fact-to-fact relationship.** The facts have different grains. Linking them would multiply amounts, so they only meet through the shared date and customer dimensions.
- **Role-playing date dimension.** `fact_reviews_by_order` has a purchase date (active relationship) and a review date (inactive relationship, used on demand in DAX).
- **Checks before every write.** `assert` statements stop a notebook on empty tables, duplicate keys, empty keys and orphan keys, so a bad load fails loudly and the pipeline notices.

---

## 9. Orchestration

One Data Pipeline, `pl_olist_main`, with **30 activities** (9 of them are the Copy activity inside the ForEach).

| Stage | Activities | Runs after |
|---|---|---|
| 1. Bronze | `ForEach_files` (Copy, 9 files) | start |
| 2. Silver A | orders, customers, sellers, products, geolocation | ForEach |
| 3. Silver B | order_items, order_payments, order_reviews | `nb_silver_orders` |
| 4. Barrier | `Wait_silver_done` | all 8 Silver notebooks |
| 5. Gold dimensions | 7 dimension notebooks, in parallel | barrier |
| 6. Barrier | `Wait_dims_done` | all 7 dimensions |
| 7. Gold facts | 3 fact notebooks, in parallel | barrier |

- **Barrier activities** (a 1-second Wait) replace dozens of arrows: a stage starts only when the whole previous stage has succeeded.
- **Retry:** each notebook is retried once after 30 seconds, with a 30-minute timeout.
- **Schedule:** daily run.
- **Result:** the full run (Bronze, Silver and Gold) takes about **8 minutes** on a trial capacity.

---

## 10. Data quality and reconciliation

Every layer is checked against known numbers.

| Check | Result |
|---|---|
| Bronze row counts vs source files | All 9 tables match |
| Silver: `before = valid + rejected` | Holds for every table |
| Gold fact row counts vs Silver | `fact_order_items` = 112,642, `fact_payments` = 103,878 |
| Orphan keys in facts | 0 |
| Product GMV, Jan to Aug 2018 | R$ 7,340,084.53 |
| Average order value | R$ 137.14 |
| Average payment per order | R$ 160.55 |
| Credit card / boleto share of orders | 76.2% / 18.9% |

**Explained difference.** Valid orders for Jan to Aug 2018 are 53,524 in the model against 53,530 in the benchmark. The 6 missing orders are among the 8 *delivered without a delivery date* orders isolated in `Silver.rejected_orders` (R$ 952.88 of product value). Adding them back gives the benchmark exactly. I kept them isolated on purpose, because their data is contradictory.

---

## 11. Semantic model and report

- A semantic model on top of the Gold tables, with **12 relationships**, all one-to-many from the dimension to the fact, single direction, plus one inactive role-playing relationship for the review date.
- **DAX measures** for sales (GMV, orders, AOV, year-over-year), delivery (late rate, delivery days), reviews, payments, sellers and customers.
- Real customers are counted with `DISTINCTCOUNT` on `customer_unique_id`, because the SCD Type 2 dimension has more than one row per customer.
- Order-level measures use distinct orders, so an order with several items is never counted twice.

### Report pages

#### Executive Overview
![Executive Overview](Images/Executive%20Overview.png)

#### Growth & Demand
![Growth and Demand](Images/Growth%20%26%20Demand.png)

#### Category & Product
![Category and Product](Images/Category%20%26%20Product%20.png)

#### Seller Marketplace
![Seller Marketplace](Images/Seller%20Marketplace.png)

#### Regional & Freight
![Regional and Freight](Images/Regional%20%26%20Freight%20.png)

#### Delivery & Fulfilment
![Delivery and Fulfilment](Images/Delivery%20%26%20Fulfilment.png)

#### Experience & Reviews
![Experience and Reviews](Images/Experience%20%26%20Reviews.png)

#### Payments & Basket
![Payments and Basket](Images/Payments%20%26%20Basket%20.png)
---

## 12. Key design decisions

| Decision | Choice | Why |
|---|---|---|
| Bronze tool | Copy activity in a ForEach | Plain copy, metadata-driven, one activity for nine files |
| Silver and Gold tool | PySpark notebooks | Complex logic (regex, window functions), row-level quality tracking, stable keys |
| Bad data | Move to `rejected_*` with a reason | Nothing is silently deleted and quality is measurable |
| Keys | Hash-based surrogate keys | Stable across runs, independent notebooks |
| Customer history | SCD Type 2 | Real history exists in the data |
| Status flags | Junk dimensions | Keep facts narrow |
| Fact connections | None, shared dimensions only | Avoid double counting |
| Load type | Full load first | Totals can be checked against known numbers |
| Failure handling | One notebook per table, retry, barriers | Failures are isolated and visible |

---

## 13. Challenges and how I solved them

| Problem | Cause | Solution |
|---|---|---|
| Copy failed on the reviews file (`DelimitedTextBadDataDetected`) | Line breaks inside customer comments | Enabled Multiline rows, quote and escape character set to a double quote |
| Delay flag was far too high (9,648 comments) | The word *prazo* ("deadline") also appears in *on time* comments | Used phrases that really mean lateness; the flag dropped to 1,615 |
| Nine "untranslated" categories | Names that are identical in both languages were counted | Only two were missing; added a manual mapping |
| 8 delivered orders with no delivery date | Contradictory source data | Rejected with a reason; their child rows follow |
| Was a customer's city change real or just spelling? | Possible spelling variants | Removed accents and compared: still 83 changes, so they are real |
| `AMBIGUOUS_REFERENCE` on `date_key` | Same column name in fact and dimension | Join by column name instead of comparing two `col()` expressions |
| Notebook error: no default context | No lakehouse attached | Attached `olist_lakehouse` as the default data item |
| Default schedule ran every 15 minutes | Fabric default values | Changed to a daily schedule with a long end date |

---

## 14. How to reproduce

1. Download the dataset from Kaggle and unzip it.
2. In Microsoft Fabric, create a workspace on a **Trial or Fabric capacity**.
3. Create a Lakehouse named `olist_lakehouse` with **Lakehouse schemas enabled**, then create the schemas `bronze`, `silver` and `gold`.
4. Upload the nine CSV files to `Files/olist_raw`.
5. Create a Data Pipeline with a `files` array parameter (file name and table name for each CSV), a **ForEach** over it and a **Copy activity** inside (source: `Files/olist_raw/@item().file`, destination: schema `Bronze`, table `@item().table`, action Overwrite, Multiline rows on).
6. Import the notebooks from `silver/` and `gold/` into the workspace and attach `olist_lakehouse` as the **default** data item in each one.
7. Add the notebooks to the pipeline in the order shown in [Orchestration](#9-orchestration) and run it.
8. Create a semantic model from the Gold tables, add the relationships and open the report.

---

## 15. Future improvements

- **Incremental load** with a watermark table and Delta `MERGE`, instead of a full overwrite.
- **Failure alerts** by email or Teams from the pipeline.
- **Proper NLP** for review comments (the current keyword flags are simple and not perfect).
- **Git integration** for the workspace and CI checks on the notebooks.
- **Row-level security** on the semantic model.

---

## 16. Author

**Reham Mohammed**, data analyst and data engineer.

GitHub: [RehamMohammed317](https://github.com/RehamMohammed317)

---

## License

This project is released under the [MIT License](LICENSE).
