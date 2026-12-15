package com.cdclab.traffic;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class RetailWorkloadModelTest {
  @Test
  void syntheticSequenceIsReproducibleAndRunScoped() {
    var a = new RetailWorkloadModel(10L);
    var b = new RetailWorkloadModel(10L);
    for (int i = 0; i < 500; i++) {
      assertThat(a.nextProduct(500)).isEqualTo(b.nextProduct(500));
      assertThat(a.nextId()).isEqualTo(b.nextId());
      assertThat(a.sku(i)).isEqualTo(b.sku(i)).matches("LAB-[0-9a-f]+-[0-9]+");
    }
    assertThat(a.product(1)).isNotEqualTo(new RetailWorkloadModel(11L).product(1));
    assertThat(a.sku(1)).isNotEqualTo(a.sku(2));
  }

  @Test
  void fractionalOperationsAreCarriedAcrossTicks() {
    check(RetailWorkloadModel.BASELINE, 720, 2700, 540);
    check(RetailWorkloadModel.COOLDOWN, 180, 675, 135);
  }

  @Test
  void flashSaleAddsLaunchesToFiveTimesTheBaselineRate() {
    var steady = RetailWorkloadModel.BASELINE;
    var burst = new RetailWorkloadModel.Mix(120, 36000, 0, 40);
    assertThat(burst.events()).isEqualTo(5 * steady.events());
    check(burst, 0, 10800, 7200);
    assertThat(
            steady.events()
                + burst.events()
                + RetailWorkloadModel.LAUNCH_PRODUCTS
                + RetailWorkloadModel.COOLDOWN.events())
        .isEqualTo(45500);
  }

  private static void check(RetailWorkloadModel.Mix mix, int catalog, int orders, int markdowns) {
    int updates = 0, placed = 0, prices = 0, events = 0;
    for (int tick = 0; tick < mix.seconds() * 10; tick++) {
      var batch = mix.at(tick);
      updates += batch.catalog();
      placed += batch.orders();
      prices += batch.markdowns();
      events += batch.events();
      assertThat(events)
          .isBetween(
              (tick + 1) * mix.events() / (mix.seconds() * 10) - 4,
              (tick + 1) * mix.events() / (mix.seconds() * 10));
    }
    assertThat(updates).isEqualTo(catalog);
    assertThat(placed).isEqualTo(orders);
    assertThat(prices).isEqualTo(markdowns);
    assertThat(events).isEqualTo(mix.events());
  }
}
