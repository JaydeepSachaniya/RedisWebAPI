namespace RedisWebAPI.Models;

public class ProductChangeMessage
{
    public int ProductId { get; set; }

    public string Action { get; set; } = string.Empty;
}