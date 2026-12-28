using System.Globalization;
using System.Net;
using Microsoft.Playwright;

namespace EDC.Saga.Worker.Services;

public sealed class InvoiceGenerator
{
    private readonly ILogger<InvoiceGenerator> _logger;

    public InvoiceGenerator(
        ILogger<InvoiceGenerator> logger)
    {
        _logger = logger;
    }

    public async Task<string> GenerateAsync(
        Guid orderId,
        string customerName,
        decimal amount,
        CancellationToken cancellationToken = default)
    {
        var templatePath = Path.Combine(
            AppContext.BaseDirectory,
            "Templates",
            "Invoice.html");

        var outputDirectory = Path.Combine(
            AppContext.BaseDirectory,
            "Invoices");

        Directory.CreateDirectory(outputDirectory);

        var outputPath = Path.Combine(
            outputDirectory,
            $"{orderId}.pdf");

        // Stable output path makes repeated processing predictable.
        if (File.Exists(outputPath))
        {
            return outputPath;
        }

        var html = await File.ReadAllTextAsync(
            templatePath,
            cancellationToken);

        html = html
            .Replace("{{InvoiceId}}", orderId.ToString())
            .Replace("{{OrderId}}", orderId.ToString())
            .Replace(
                "{{CustomerName}}",
                WebUtility.HtmlEncode(customerName))
            .Replace(
                "{{Amount}}",
                amount.ToString("C", CultureInfo.GetCultureInfo("en-CA")))
            .Replace(
                "{{Date}}",
                DateTime.UtcNow.ToString("yyyy-MM-dd"));

        var temporaryPath = outputPath + "." +
            Guid.NewGuid().ToString("N") + ".tmp";

        try
        {
            using var playwright = await Playwright.CreateAsync();

            await using var browser =
                await playwright.Chromium.LaunchAsync(
                    new BrowserTypeLaunchOptions
                    {
                        Headless = true
                    });

            var page = await browser.NewPageAsync();

            await page.SetContentAsync(html);

            await page.PdfAsync(new PagePdfOptions
            {
                Path = temporaryPath,
                Format = "A4",
                PrintBackground = true
            });

            cancellationToken.ThrowIfCancellationRequested();

            // Publish the completed PDF using an atomic file rename.
            File.Move(temporaryPath, outputPath, overwrite: false);

            _logger.LogInformation(
                "Invoice generated for Order {OrderId}: {Path}",
                orderId,
                outputPath);

            return outputPath;
        }
        finally
        {
            if (File.Exists(temporaryPath))
            {
                File.Delete(temporaryPath);
            }
        }
    }
}
