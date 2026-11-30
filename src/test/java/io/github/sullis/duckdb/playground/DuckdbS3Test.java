package io.github.sullis.duckdb.playground;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
public class DuckdbS3Test {
  private static final String BUCKET = "test-bucket";

  @Container
  private static final LocalStackContainer LOCALSTACK =
      new LocalStackContainer("localstack/localstack:4.4.0").withServices("s3");

  @Test
  public void readParquetFromS3() throws Exception {
    var mkBucket = LOCALSTACK.execInContainer("awslocal", "s3", "mb", "s3://" + BUCKET);
    assertThat(mkBucket.getExitCode()).isZero();

    final var uri = LOCALSTACK.getEndpoint();
    final String endpoint = uri.getHost() + ":" + uri.getPort();
    final String s3Path = "s3://" + BUCKET + "/people.parquet";

    try (Connection conn = DriverManager.getConnection("jdbc:duckdb:");
         Statement stmt = conn.createStatement()) {
      stmt.execute("INSTALL httpfs");
      stmt.execute("LOAD httpfs");
      stmt.execute("""
          CREATE SECRET localstack_secret (
            TYPE s3,
            KEY_ID '%s',
            SECRET '%s',
            ENDPOINT '%s',
            REGION '%s',
            URL_STYLE 'path',
            USE_SSL false
          )""".formatted(LOCALSTACK.getAccessKey(), LOCALSTACK.getSecretKey(), endpoint, LOCALSTACK.getRegion()));

      // write parquet to S3
      stmt.execute("""
          COPY (SELECT * FROM (VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')) AS t(id, name))
          TO '%s' (FORMAT parquet)""".formatted(s3Path));

      // read parquet from S3
      try (ResultSet rs = stmt.executeQuery(
          "SELECT count(*), max(name) FROM read_parquet('" + s3Path + "')")) {
        assertThat(rs.next()).isTrue();
        assertThat(rs.getInt(1)).isEqualTo(3);
        assertThat(rs.getString(2)).isEqualTo("carol");
      }

      try (ResultSet rs = stmt.executeQuery(
          "SELECT name FROM read_parquet('" + s3Path + "') WHERE id = 2")) {
        assertThat(rs.next()).isTrue();
        assertThat(rs.getString(1)).isEqualTo("bob");
      }
    }
  }
}
