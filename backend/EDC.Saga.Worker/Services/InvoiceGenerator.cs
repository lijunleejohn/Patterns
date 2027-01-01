using System.Globalization;
using System.Net;
using Microsoft.Playwright;

namespace EDC.Saga.Worker.Services;

public sealed class InvoiceGenerator
{
    private readonly ILogger<InvoiceGenerator> _logger;
    private readonly IConfiguration _configuration;

    public InvoiceGenerator(
        ILogger<InvoiceGenerator> logger,
        IConfiguration configuration)
    {
        _logger = logger;
        _configuration = configuration;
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

        var outputDirectory =
            _configuration["Invoices:OutputDirectory"];

        if (string.IsNullOrWhiteSpace(outputDirectory) ||
            !Path.IsPathFullyQualified(outputDirectory))
        {
            throw new InvalidOperationException(
                "Invoices:OutputDirectory must be an absolute path.");
        }

        Directory.CreateDirectory(outputDirectory);

        var outputPath = Path.Combine(
            outputDirectory,
            $"{orderId}.pdf");

        if (File.Exists(outputPath))
            return outputPath;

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
                amount.ToString(
                    "C",
                    CultureInfo.GetCultureInfo("en-CA")))
            .Replace(
                "{{Date}}",
                DateTime.UtcNow.ToString("yyyy-MM-dd"));

        var temporaryPath =
            outputPath + "." + Guid.NewGuid().ToString("N") + ".tmp";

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

            try
            {
                File.Move(
                    temporaryPath,
                    outputPath,
                    overwrite: false);
            }
            catch (IOException) when (File.Exists(outputPath))
            {
                // Another attempt has already published the PDF.
            }

            _logger.LogInformation(
                "Invoice available for Order {OrderId}: {Path}",
                orderId,
                outputPath);

            return outputPath;
        }
        finally
        {
            if (File.Exists(temporaryPath))
                File.Delete(temporaryPath);
        }
    }
}