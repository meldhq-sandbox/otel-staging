/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package oteldemo.recommendation;

import io.opentelemetry.context.Context;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.function.Supplier;
import oteldemo.Demo.Product;

/**
 * Keeps the catalog's product details in memory so a recommendation does not need a round trip to
 * product-catalog. The whole catalog is loaded together and kept for the configured time to live.
 *
 * <p>Products are fetched one by one, in parallel, rather than with a single ListProducts call, so
 * one slow lookup does not hold up the others.
 */
final class ProductCache {

  private record Snapshot(List<Product> products, Instant expiresAt) {}

  private final Duration ttl;
  private final Clock clock;
  private final Supplier<List<String>> idLoader;
  private final Function<String, Product> productLoader;
  private final Executor executor;

  private volatile Snapshot snapshot = new Snapshot(List.of(), Instant.MIN);

  ProductCache(
      Duration ttl,
      Clock clock,
      Supplier<List<String>> idLoader,
      Function<String, Product> productLoader) {
    ExecutorService lookups = Executors.newVirtualThreadPerTaskExecutor();
    this.ttl = ttl;
    this.clock = clock;
    this.idLoader = idLoader;
    this.productLoader = productLoader;
    this.executor = Context.taskWrapping(lookups);
  }

  List<Product> getProducts() {
    Snapshot current = snapshot;
    if (clock.instant().isBefore(current.expiresAt())) {
      return current.products();
    }
    return refresh();
  }

  private List<Product> refresh() {
    List<CompletableFuture<Product>> lookups =
        idLoader.get().stream()
            .map(id -> CompletableFuture.supplyAsync(() -> productLoader.apply(id), executor))
            .toList();
    List<Product> products = lookups.stream().map(CompletableFuture::join).toList();
    snapshot = new Snapshot(products, clock.instant().plus(ttl));
    return products;
  }
}
