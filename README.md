# Geospatial Query Engine — Apache Spark & Scala

## Overview
Implemented a distributed geospatial query engine on top of Apache Spark using Scala. Built custom spatial UDFs (User-Defined Functions) to perform range queries, distance queries, and join operations on large-scale point/rectangle datasets — mimicking core functionality found in PostGIS and spatial databases.

## Skills Demonstrated
- **Apache Spark** — distributed data processing, Spark SQL, DataFrame API
- **Scala** — functional programming, Spark UDF development
- **Geospatial Computing** — spatial predicates (ST_Contains, ST_Within), range queries, distance-based joins
- **Big Data Engineering** — processing large CSV datasets at scale with custom UDFs
- **Distributed Systems** — leveraging Spark cluster for parallel spatial computation

## Tech Stack
`Apache Spark` · `Scala` · `Spark SQL` · `GeoSpatial UDFs`

## What Was Built
Implemented 4 spatial query types:

| Query | Description |
|-------|-------------|
| **Range Query** | Find all points within a given rectangle using `ST_Contains` |
| **Range Join Query** | Join a point dataset with a rectangle dataset using spatial containment |
| **Distance Query** | Find all points within a Euclidean distance threshold using `ST_Within` |
| **Distance Join Query** | Join two point datasets on proximity using `ST_Within` |

Custom spatial predicates:
- `ST_Contains(rectangle, point)` — checks if a point lies inside a bounding box
- `ST_Within(point1, point2, distance)` — Euclidean distance check between two points

## How to Run
```bash
# Build and submit to Spark
spark-submit --class cse511.SpatialQuery CSE511-assembly-0.1.0.jar <input_path> <query_params>
```

## Files
| File | Description |
|------|-------------|
| `SpatialQuery.scala` | Core spatial query engine with all 4 query implementations |
| `report.pdf` | Full project report with performance results |
