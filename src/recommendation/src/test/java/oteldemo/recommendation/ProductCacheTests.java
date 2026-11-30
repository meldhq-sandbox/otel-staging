/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package oteldemo.recommendation;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import oteldemo.Demo.Product;

class ProductCacheTests {

  private static final Duration TTL = Duration.ofMinutes(10);
  private static final List<String> IDS = List.of("0PUK6V6EV0", "1YMWWN1N4O", "2ZYFJ3GM2N");

  private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-01-01T00:00:00Z"));
  private final Clock clock =
      new Clock() {
        @Override
        public Instant instant() {
          return now.get();
        }

        @Override
        public java.time.ZoneId getZone() {
          return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
          return this;
        }
      };
  private final AtomicInteger idLookups = new AtomicInteger();
  private final AtomicInteger productLookups = new AtomicInteger();
  private final ProductCache cache =
      new ProductCache(
          TTL,
          clock,
          () -> {
            idLookups.incrementAndGet();
            return IDS;
          },
          id -> {
            productLookups.incrementAndGet();
            return Product.newBuilder().setId(id).setName(id).build();
          });

  @Test
  void loadsEveryProductOnTheFirstCall() {
    List<Product> products = cache.getProducts();

    assertThat(products).extracting(Product::getId).containsExactlyElementsOf(IDS);
    assertThat(productLookups).hasValue(IDS.size());
  }

  @Test
  void servesRepeatCallsFromMemoryUntilTheTtlPasses() {
    cache.getProducts();
    now.set(now.get().plus(TTL.minusSeconds(1)));

    assertThat(cache.getProducts()).hasSize(IDS.size());

    assertThat(idLookups).hasValue(1);
    assertThat(productLookups).hasValue(IDS.size());
  }

  @Test
  void reloadsTheCatalogOnceTheTtlHasPassed() {
    cache.getProducts();
    now.set(now.get().plus(TTL));

    assertThat(cache.getProducts()).hasSize(IDS.size());

    assertThat(idLookups).hasValue(2);
    assertThat(productLookups).hasValue(IDS.size() * 2);
  }
}
