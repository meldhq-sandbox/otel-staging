// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
using System;

namespace cart.cartstore;

public static class CartLimits
{
    /// <summary>The most units of any one product a single cart may hold.</summary>
    public const int MaxQuantityPerProduct = 10;

    /// <summary>
    /// Quantity a cart line should hold after adding <paramref name="addQuantity"/> to
    /// <paramref name="existingQuantity"/>. Additions are clamped to <see cref="MaxQuantityPerProduct"/>
    /// rather than rejected, so callers such as the load generator keep working. A line that is already
    /// above the cap is never increased and never reduced; removals pass through unchanged.
    /// </summary>
    public static int ApplyAdd(int existingQuantity, int addQuantity)
    {
        var total = existingQuantity + addQuantity;
        if (addQuantity > 0 && total > MaxQuantityPerProduct)
        {
            return Math.Max(existingQuantity, MaxQuantityPerProduct);
        }

        return total;
    }
}
