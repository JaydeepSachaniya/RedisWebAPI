using Microsoft.Data.SqlClient;
using RedisWebAPI.Models;

namespace RedisWebAPI.Services;

public class ProductService
{
    private readonly string _connectionString;

    public ProductService(IConfiguration configuration)
    {
        _connectionString = configuration.GetConnectionString("SqlServer")
            ?? throw new InvalidOperationException("SQL Server connection string is missing.");
    }

    public async Task<Product?> GetProductAsync(int id)
    {
        const string sql = """
            SELECT
                Id,
                Name,
                Price,
                IsActive
            FROM Products
            WHERE Id = @Id
            """;

        await using var connection = new SqlConnection(_connectionString);

        await connection.OpenAsync();

        await using var command = new SqlCommand(sql, connection);

        command.Parameters.AddWithValue("@Id", id);

        await using var reader = await command.ExecuteReaderAsync();

        if (!await reader.ReadAsync())
        {
            return null;
        }

        return new Product
        {
            Id = reader.GetInt32(reader.GetOrdinal("Id")),
            Name = reader.GetString(reader.GetOrdinal("Name")),
            Price = reader.GetDecimal(reader.GetOrdinal("Price")),
            IsActive = reader.GetBoolean(reader.GetOrdinal("IsActive"))
        };
    }

    public async Task<bool> UpdateProductAsync(Product product)
    {
        const string sql = """
            UPDATE Products SET
                Name = @Name,
                Price = @Price,
                IsActive = @IsActive
            WHERE Id = @Id
        """;

        await using var connection = new SqlConnection(_connectionString);

        await connection.OpenAsync();

        await using var command = new SqlCommand(sql, connection);

        command.Parameters.AddWithValue("@Id", product.Id);
        command.Parameters.AddWithValue("@Name", product.Name);
        command.Parameters.AddWithValue("@Price", product.Price);
        command.Parameters.AddWithValue("@IsActive", product.IsActive);

        int rowsAffected = await command.ExecuteNonQueryAsync();

        return rowsAffected > 0;
    }

    public async Task<bool> InsertProductAsync(Product product)
    {
        const string sql = """
        INSERT INTO Products
        (
            Id,
            Name,
            Price,
            IsActive
        )
        VALUES
        (
            @Id,
            @Name,
            @Price,
            @IsActive
        )
        """;

        await using var connection =
            new SqlConnection(_connectionString);

        await connection.OpenAsync();

        await using var command = new SqlCommand(sql, connection);

        command.Parameters.AddWithValue("@Id", product.Id);
        command.Parameters.AddWithValue("@Name", product.Name);
        command.Parameters.AddWithValue("@Price", product.Price);
        command.Parameters.AddWithValue("@IsActive", product.IsActive);

        try
        {
            int rowsAffected = await command.ExecuteNonQueryAsync();
            return rowsAffected > 0;
        }
        catch (SqlException ex) when (ex.Number == 2627 || ex.Number == 2601)
        {
            Console.WriteLine($"Product ID {product.Id} already exists in SQL Server.");
            return false;
        }
    }


    public async Task<List<int>> GetAllProductIdsAsync()
    {
        var productIds = new List<int>();

        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();

        const string query = "SELECT Id FROM Products";

        using var command = new SqlCommand(query, connection);
        using var reader = await command.ExecuteReaderAsync();

        while (await reader.ReadAsync())
        {
            productIds.Add(reader.GetInt32(0));
        }

        return productIds;
    }


    public async Task<bool> DeleteProductAsync(int id)
    {
        using var connection = new SqlConnection(_connectionString);
        await connection.OpenAsync();

        const string query = "DELETE FROM Products WHERE Id = @Id";

        using var command = new SqlCommand(query, connection);

        command.Parameters.Add("@Id", System.Data.SqlDbType.Int).Value = id;

        int rowsAffected = await command.ExecuteNonQueryAsync();

        return rowsAffected > 0;
    }

}