# duckdb java playground


see also:
[DuckDB JDBC API](https://duckdb.org/docs/api/java.html)

# running the tests

Requirements:
- JDK 21 (see `.sdkmanrc`; run `sdk env` if you use [SDKMAN](https://sdkman.io/))
- Docker (`DuckdbS3Test` starts a [LocalStack](https://www.localstack.cloud/) container via [Testcontainers](https://java.testcontainers.org/))

```
mvn test
```

# duckdb extensions
- [aws](https://duckdb.org/docs/extensions/aws)
- [httpfs](https://duckdb.org/docs/extensions/httpfs/overview.html)
- [iceberg](https://duckdb.org/docs/extensions/iceberg)
- [json](https://duckdb.org/docs/extensions/json)
- [parquet](https://duckdb.org/docs/extensions/parquet)

# duckdb iceberg
- [predicate pushdown](https://github.com/duckdb/duckdb-iceberg/issues/2)

# articles
- [analyze JSON data using SQL](https://motherduck.com/blog/analyze-json-data-using-sql/)
- [Changing Data with Confidence and ACID](https://duckdb.org/2024/09/25/changing-data-with-confidence-and-acid.html)

# videos
- [duckdb: crunching data anywhere](https://www.youtube.com/watch?v=9Rdwh0rNaf0)
- [DuckDB in 100 Seconds](https://www.youtube.com/watch?v=uHm6FEb2Re4) - Fireship
- [DuckDB Tutorial For Beginners In 12 min](https://www.youtube.com/watch?v=ZX5FdqzGT1E) - MotherDuck
- [Motherduck - data analytics](https://www.youtube.com/watch?v=hZiTg_995e4)
- [DuckDB and MotherDuck](https://www.youtube.com/watch?v=tip96F_u8lc)
- [Processing Trillions of Records at Okta](https://www.youtube.com/watch?v=TrmJilG4GXk)
- [Scaling DuckDb in the Cloud](https://www.youtube.com/watch?v=wIOYAIgPdqw) - MotherDuck
- [DuckCon #4 - Amsterdam, February 2024](https://www.youtube.com/playlist?list=PLzIMXBizEZjhZcTiEFZIAxPpB6RE9TmgC)
- [DuckCon #5 - Seattle, August 2024](https://www.youtube.com/playlist?list=PLzIMXBizEZjhbacz4PWGuCUSxizmLei8Y)




