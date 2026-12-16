package com.cdclab.traffic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;

class WorkloadIT {
  @Test
  void concurrentOrdersAndPairedMarkdownsCommitAsTrafficRole() throws Exception {
    try (var pg = new SourceDatabase()) {
      String url = pg.url();
      try (var db = pg.connect("traffic_gen_user");
          var lane1 = pg.connect("traffic_gen_user");
          var lane2 = pg.connect("traffic_gen_user");
          var pool = Executors.newFixedThreadPool(3)) {
        var run = new Workload(new RetailWorkloadModel(17), db, lane1, lane2, pool);
        run.launch(128);
        run.launch(500);
        var mix = new RetailWorkloadModel.Mix(2, 120, 10, 15);
        long start = System.nanoTime();
        assertThat(run.play(mix, start)).isEqualTo(120);
        assertThat(System.nanoTime() - start)
            .isGreaterThanOrEqualTo(Duration.ofSeconds(2).toNanos());
        try (var stmt = db.createStatement();
            var rows =
                stmt.executeQuery(
                    """
                    SELECT count(*),sum(stock_qty),sum(10000-price_cents),
                      (SELECT count(*) FROM orders JOIN order_items USING(order_id) WHERE total_cents=unit_price_cents),
                      (SELECT count(*) FROM price_changes WHERE new_price_cents=old_price_cents-1)
                    FROM products
                    """)) {
          assertThat(rows.next()).isTrue();
          assertThat(rows.getInt(1)).isEqualTo(628);
          assertThat(rows.getInt(2)).isEqualTo(62812);
          assertThat(rows.getInt(3)).isEqualTo(9);
          assertThat(rows.getInt(4)).isEqualTo(45);
          assertThat(rows.getInt(5)).isEqualTo(9);
        }
        assertThatThrownBy(() -> run.play(mix, start)).isInstanceOf(IllegalStateException.class);
        var invalid = new RetailWriter(db);
        invalid.catalog(new RetailWorkloadModel(99).product(0));
        assertThatThrownBy(invalid::flush).isInstanceOf(SQLException.class);
      }
      Generator.run(
          url,
          "test-local",
          new RetailWorkloadModel.Mix(2, 120, 10, 15),
          new RetailWorkloadModel.Mix(1, 300, 0, 40),
          new RetailWorkloadModel.Mix(4, 120, 10, 15));
    }
  }
}
