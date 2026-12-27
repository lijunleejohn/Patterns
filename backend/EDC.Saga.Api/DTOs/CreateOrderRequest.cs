using System.ComponentModel.DataAnnotations;

namespace EDC.Saga.Api.DTOs;

public class CreateOrderRequest
{
    [Required]
    [StringLength(200, MinimumLength = 1)]
    public required string CustomerName { get; set; }

    [Range(typeof(decimal), "0.01", "9999999999999999.99")]
    public decimal Amount { get; set; }
}