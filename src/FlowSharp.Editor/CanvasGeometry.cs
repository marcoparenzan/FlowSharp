using System.Globalization;

namespace FlowSharp.Editor;

/// <summary>
/// The one definition of how a node is drawn: sizes, where each port sits and how an edge curve is described. The browser script
/// (<c>geometry.js</c>) repeats these numbers and formulas so edges can follow a node while it is dragged; a test runs both on the same
/// inputs and requires identical output.
/// </summary>
public static class CanvasGeometry
{
    public const double NodeWidth = 180;
    public const double HeaderHeight = 30;
    public const double PortSpacing = 22;
    public const double PortPadding = 10;
    public const double PortRadius = 6;

    public static double NodeHeight(int inputs, int outputs) => HeaderHeight + PortPadding * 2 + Math.Max(Math.Max(inputs, outputs), 1) * PortSpacing;

    /// <summary>Vertical position of port <paramref name="index"/>, from the top of the node.</summary>
    public static double PortY(int index) => HeaderHeight + PortPadding + index * PortSpacing + PortSpacing / 2;

    public static (double X, double Y) OutputAnchor(double nodeX, double nodeY, int index) => (nodeX + NodeWidth, nodeY + PortY(index));
    public static (double X, double Y) InputAnchor(double nodeX, double nodeY, int index) => (nodeX, nodeY + PortY(index));

    /// <summary>An SVG cubic curve leaving (x1, y1) to the right and entering (x2, y2) from the left.</summary>
    public static string EdgePath(double x1, double y1, double x2, double y2)
    {
        var control = Math.Abs(x2 - x1) * 0.4 + 40;
        return $"M {Fmt(x1)} {Fmt(y1)} C {Fmt(x1 + control)} {Fmt(y1)}, {Fmt(x2 - control)} {Fmt(y2)}, {Fmt(x2)} {Fmt(y2)}";
    }

    /// <summary>Numbers with at most two decimals and no trailing zeros, the same text the script produces.</summary>
    public static string Fmt(double value)
    {
        var rounded = Math.Round(value, 2, MidpointRounding.AwayFromZero);
        if (rounded == 0) rounded = 0;   // no "-0"
        return rounded.ToString("0.##", CultureInfo.InvariantCulture);
    }
}
