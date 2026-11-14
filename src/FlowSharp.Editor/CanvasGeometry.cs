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

    /// <summary>The time handle of a node: top or bottom centre. Both are the same port; an edge uses the one nearer to its source.</summary>
    public static (double X, double Y) TimeAnchor(double nodeX, double nodeY, int inputs, int outputs, bool top) =>
        (nodeX + NodeWidth / 2, top ? nodeY : nodeY + NodeHeight(inputs, outputs));

    /// <summary>True when an edge coming from <paramref name="sourceY"/> should enter the node by its top time handle.</summary>
    public static bool TimeOnTop(double sourceY, double nodeY, int inputs, int outputs) => sourceY <= nodeY + NodeHeight(inputs, outputs) / 2;

    /// <summary>An SVG cubic curve leaving (x1, y1) to the right and entering a time handle (x2, y2) vertically: from above, or from below.</summary>
    public static string TimeEdgePath(double x1, double y1, double x2, double y2, bool top)
    {
        var horizontal = Math.Abs(x2 - x1) * 0.3 + 40;
        var vertical = Math.Abs(y2 - y1) * 0.3 + 40;
        return $"M {Fmt(x1)} {Fmt(y1)} C {Fmt(x1 + horizontal)} {Fmt(y1)}, {Fmt(x2)} {Fmt(top ? y2 - vertical : y2 + vertical)}, {Fmt(x2)} {Fmt(y2)}";
    }

    /// <summary>An SVG cubic curve leaving (x1, y1) to the right and entering (x2, y2) from the left.</summary>
    public static string EdgePath(double x1, double y1, double x2, double y2)
    {
        var control = Math.Abs(x2 - x1) * 0.4 + 40;
        return $"M {Fmt(x1)} {Fmt(y1)} C {Fmt(x1 + control)} {Fmt(y1)}, {Fmt(x2 - control)} {Fmt(y2)}, {Fmt(x2)} {Fmt(y2)}";
    }

    /// <summary>
    /// Numbers with at most two decimals and no trailing zeros, the same text the script produces. The rounding is spelled out as the
    /// operations both languages do the same way (scale the magnitude by 100, round halves up, divide, restore the sign) because
    /// <c>Math.Round(x, 2)</c> and JavaScript's <c>Math.round</c> disagree on values such as 2.675, which binary floating point cannot hold exactly.
    /// </summary>
    public static string Fmt(double value)
    {
        var scaled = Math.Round(Math.Abs(value) * 100, MidpointRounding.AwayFromZero);
        if (scaled == 0) return "0";   // never "-0"
        return (Math.Sign(value) * scaled / 100).ToString("0.##", CultureInfo.InvariantCulture);
    }
}
