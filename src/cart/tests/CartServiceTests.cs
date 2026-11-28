// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading.Tasks;
using cart.cartstore;
using CartServiceImplementation = cart.services.CartService;
using Grpc.Net.Client;
using Oteldemo;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OpenFeature;
using Xunit;
using static Oteldemo.CartService;

namespace cart.tests;

public class CartServiceTests
{
    private readonly IHostBuilder _host;

    public CartServiceTests()
    {
        _host = new HostBuilder().ConfigureWebHost(webBuilder =>
        {
            webBuilder
                .UseTestServer()
                .ConfigureServices(services =>
                {
                    services.AddGrpc();
                    services.AddSingleton<ICartStore, InMemoryCartStore>();
                    services.AddSingleton<IFeatureClient>(_ => Api.Instance.GetClient());
                    services.AddSingleton<CartServiceImplementation>();
                })
                .Configure(app =>
                {
                    app.UseRouting();
                    app.UseEndpoints(endpoints => endpoints.MapGrpcService<CartServiceImplementation>());
                });
        });
    }

    [Fact]
    public async Task GetItem_NoAddItemBefore_EmptyCartReturned()
    {
        // Setup test server and client
        using var server = await _host.StartAsync(TestContext.Current.CancellationToken);
        var httpClient = server.GetTestClient();
        Assert.NotNull(httpClient.BaseAddress);

        string userId = Guid.NewGuid().ToString();

        // Create a GRPC communication channel between the client and the server
        var channel = GrpcChannel.ForAddress(httpClient.BaseAddress, new GrpcChannelOptions
        {
            HttpClient = httpClient
        });

        var cartClient = new CartServiceClient(channel);

        var request = new GetCartRequest
        {
            UserId = userId,
        };

        var cart = await cartClient.GetCartAsync(request, cancellationToken: TestContext.Current.CancellationToken);
        Assert.NotNull(cart);

        // All grpc objects implement IEquitable, so we can compare equality with by-value semantics
        Assert.Equal(new Cart(), cart);
    }

    [Fact]
    public async Task AddItem_ItemExists_Updated()
    {
        // Setup test server and client
        using var server = await _host.StartAsync(TestContext.Current.CancellationToken);
        var httpClient = server.GetTestClient();
        Assert.NotNull(httpClient.BaseAddress);

        string userId = Guid.NewGuid().ToString();

        // Create a GRPC communication channel between the client and the server
        var channel = GrpcChannel.ForAddress(httpClient.BaseAddress, new GrpcChannelOptions
        {
            HttpClient = httpClient
        });

        var client = new CartServiceClient(channel);
        var request = new AddItemRequest
        {
            UserId = userId,
            Item = new CartItem
            {
                ProductId = "1",
                Quantity = 1
            }
        };

        // First add - nothing should fail
        await client.AddItemAsync(request, cancellationToken: TestContext.Current.CancellationToken);

        // Second add of existing product - quantity should be updated
        await client.AddItemAsync(request, cancellationToken: TestContext.Current.CancellationToken);

        var getCartRequest = new GetCartRequest
        {
            UserId = userId
        };
        var cart = await client.GetCartAsync(getCartRequest, cancellationToken: TestContext.Current.CancellationToken);
        Assert.NotNull(cart);
        Assert.Equal(userId, cart.UserId);
        Assert.Single(cart.Items);
        Assert.Equal(2, cart.Items[0].Quantity);

        // Cleanup
        await client.EmptyCartAsync(new EmptyCartRequest { UserId = userId }, cancellationToken: TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task AddItem_New_Inserted()
    {
        // Setup test server and client
        using var server = await _host.StartAsync(TestContext.Current.CancellationToken);
        var httpClient = server.GetTestClient();
        Assert.NotNull(httpClient.BaseAddress);

        string userId = Guid.NewGuid().ToString();

        // Create a GRPC communication channel between the client and the server
        var channel = GrpcChannel.ForAddress(httpClient.BaseAddress, new GrpcChannelOptions
        {
            HttpClient = httpClient
        });

        // Create a proxy object to work with the server
        var client = new CartServiceClient(channel);

        var request = new AddItemRequest
        {
            UserId = userId,
            Item = new CartItem
            {
                ProductId = "1",
                Quantity = 1
            }
        };

        await client.AddItemAsync(request, cancellationToken: TestContext.Current.CancellationToken);

        var getCartRequest = new GetCartRequest
        {
            UserId = userId
        };
        var cart = await client.GetCartAsync(getCartRequest, cancellationToken: TestContext.Current.CancellationToken);
        Assert.NotNull(cart);
        Assert.Equal(userId, cart.UserId);
        Assert.Single(cart.Items);

        await client.EmptyCartAsync(new EmptyCartRequest { UserId = userId }, cancellationToken: TestContext.Current.CancellationToken);
        cart = await client.GetCartAsync(getCartRequest, cancellationToken: TestContext.Current.CancellationToken);
        Assert.Empty(cart.Items);
    }

    [Theory]
    [InlineData(0, 1, 1)]
    [InlineData(9, 1, 10)]
    [InlineData(10, 1, 10)]
    [InlineData(5, 100, 10)]
    [InlineData(0, 25, 10)]
    [InlineData(12, 1, 12)]
    [InlineData(10, -3, 7)]
    public void ApplyAdd_ClampsToLimit(int existing, int add, int expected)
    {
        Assert.Equal(expected, CartLimits.ApplyAdd(existing, add));
    }

    [Fact]
    public async Task AddItem_OverLimit_ClampedToTenPerProduct()
    {
        using var server = await _host.StartAsync(TestContext.Current.CancellationToken);
        var httpClient = server.GetTestClient();
        Assert.NotNull(httpClient.BaseAddress);

        string userId = Guid.NewGuid().ToString();
        var channel = GrpcChannel.ForAddress(httpClient.BaseAddress, new GrpcChannelOptions { HttpClient = httpClient });
        var client = new CartServiceClient(channel);

        AddItemRequest Add(string product, int qty) => new()
        {
            UserId = userId,
            Item = new CartItem { ProductId = product, Quantity = qty }
        };

        // Repeat adds of one product stop at 10.
        for (var i = 0; i < 4; i++)
        {
            await client.AddItemAsync(Add("A", 4), cancellationToken: TestContext.Current.CancellationToken);
        }

        // A single oversized add of a new product is clamped; the other product is unaffected.
        await client.AddItemAsync(Add("B", 50), cancellationToken: TestContext.Current.CancellationToken);
        await client.AddItemAsync(Add("C", 3), cancellationToken: TestContext.Current.CancellationToken);

        var cart = await client.GetCartAsync(new GetCartRequest { UserId = userId }, cancellationToken: TestContext.Current.CancellationToken);
        Assert.Equal(10, cart.Items.Single(i => i.ProductId == "A").Quantity);
        Assert.Equal(10, cart.Items.Single(i => i.ProductId == "B").Quantity);
        Assert.Equal(3, cart.Items.Single(i => i.ProductId == "C").Quantity);

        await client.EmptyCartAsync(new EmptyCartRequest { UserId = userId }, cancellationToken: TestContext.Current.CancellationToken);
    }

    private sealed class InMemoryCartStore : ICartStore
    {
        private readonly ConcurrentDictionary<string, Cart> _carts = new();

        public void Initialize()
        {
        }

        public Task AddItemAsync(string userId, string productId, int quantity)
        {
            _carts.AddOrUpdate(
                userId,
                new Cart
                {
                    UserId = userId,
                    Items = { new CartItem { ProductId = productId, Quantity = CartLimits.ApplyAdd(0, quantity) } }
                },
                (_, cart) =>
                {
                    var item = cart.Items.SingleOrDefault(item => item.ProductId == productId);
                    if (item is null)
                    {
                        cart.Items.Add(new CartItem { ProductId = productId, Quantity = CartLimits.ApplyAdd(0, quantity) });
                    }
                    else
                    {
                        item.Quantity = CartLimits.ApplyAdd(item.Quantity, quantity);
                    }

                    return cart;
                });

            return Task.CompletedTask;
        }

        public Task EmptyCartAsync(string userId)
        {
            _carts[userId] = new Cart();
            return Task.CompletedTask;
        }

        public Task<Cart> GetCartAsync(string userId)
        {
            return Task.FromResult(_carts.TryGetValue(userId, out var cart) ? cart : new Cart());
        }

        public bool Ping()
        {
            return true;
        }
    }
}
