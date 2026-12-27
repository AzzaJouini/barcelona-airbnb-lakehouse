# Barcelona after tourist flats

A Data Lakehouse on Databricks that measures what is exposed when Barcelona's 10,101 tourist flat licences (HUT) end in November 2028.

Group project, *Advanced Programming Language for BI*, 3LBC-BI, ESB, 2026-2027.

## Main results

Figures describe the listings visible on Airbnb on 17 September 2026. Revenue is an estimate by Inside Airbnb's method, not accounting data.

| Question | Answer |
|---|---|
| How much estimated revenue is exposed? | €184.0M over 12 months, 58.7% of the total |
| Where? | 51% of it is in the Eixample district |
| Who runs these flats? | 61 hosts with more than 20 listings run 38% of them |
| What drives the price? | Room type, nights booked, number of guests, day of arrival |
| How precise is the price model? | Average error of €60.8 per night, 40% below the median baseline |

![Tourist flats per 1,000 residents, by neighbourhood](images/exposed_map.png)

## Architecture

```mermaid
flowchart LR
  A[CSV, Excel] --> L[Landing<br/>volumes]
  B[JSON, GeoJSON] --> L
  C[Photos, PDF] --> L
  L --> BR[Bronze<br/>raw Delta tables]
  P[(PostgreSQL)] --> BR
  BR --> S[Silver<br/>clean and enriched]
  S --> G[Gold<br/>star schema]
  G --> D[Power BI, dashboard, Genie]
  G --> M[Price model]
```

## Data model

![Three fact tables and five dimensions](images/star_schema.png)

## Price model

![Error of each model and most useful variables](images/price_model.png)

## Power BI report

![Page 1: revenue exposed in 2028](images/powerbi_page_1.png)

![Page 2: neighbourhoods and scenario](images/powerbi_page_2.png)

![Page 3: demand and prices](images/powerbi_page_3.png)

## Repository

| Path | Content |
|---|---|
| `notebooks/00` to `02b` | Setup, download, Bronze |
| `notebooks/03` to `08` | Silver: cleaning and enrichment |
| `notebooks/09`, `10` | Gold: star schema, integrity tests, business indicators |
| `notebooks/11` | Price model |
| `notebooks/12` to `14` | Job, dashboard and Genie space, created by code |
| `data/` | Income and population by neighbourhood |
| `powerbi/` | Power BI project, compressed (open `Barcelona.pbip` after extracting it), and the report as a PDF |
| `report/` | Project report (PDF) |
| `images/` | Figures of this page |

## How to run it

1. Import the notebooks and `barcelona_neighbourhood_stats.xlsx` into the same Databricks folder.
2. Optional: run `02a_postgres_secret` once to save a PostgreSQL connection string in a Databricks secret. Without it, hosts are read from the listings file.
3. Run `12_create_job`. It creates the job and starts it.
4. Run `13_create_dashboard` and `14_create_genie_space`.
5. For Power BI, extract `powerbi/Barcelona_powerbi_project.zip`, open `Barcelona.pbip` and refresh. In another workspace, first change the server address and the HTTP path of the queries.

## Data sources

- [Inside Airbnb](https://insideairbnb.com/get-the-data/), Barcelona, snapshot of 17 September 2026 (CC BY 4.0)
- [Barcelona Dades](https://portaldades.ajuntament.barcelona.cat/), income and population by neighbourhood (CC BY 4.0)
- [Open-Meteo](https://open-meteo.com/), daily weather
- Barcelona City Council, Government Measure for Tourism Management 2024-2027

Raw data, guest names, host names and listing photos are not stored in this repository.
