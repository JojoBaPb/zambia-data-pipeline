"""
Builds small PDFs that look like ZamStats' monthly bulletin, for the parser tests.

We don't copy ZamStats' files into this repository: the tests build their own PDF with
the same table layout (wrapped names, bracketed negatives, "1 000") and the real numbers
from the October 2026 bulletin.
"""

from pathlib import Path

from fpdf import FPDF

MONTH_HEADERS = ["Oct-25", "Nov-25", "Dec-25", "Jan-26", "Feb-26", "Mar-26", "Apr-26",
                 "May-26", "Jun-26", "Jul-26", "Aug-26", "Sep-26", "Oct-26"]  # fmt: skip

# Name (as printed, with its line breaks), weight, 13 months: from The Monthly, Oct 2026
OCTOBER_2026 = [
    ("All Items", "1 000", "11.9 10.9 11.2 9.4 7.5 7.1 6.8 6.6 6.5 6.5 6.2 6.1 6.3"),
    ("Food and Non-\nalcoholic Beverages", "534.85", "14.1 13.9 12.9 10.9 8.2 7.8 7.3 6.9 6.7 6.4 6.0 5.8 5.7"),
    ("Alcoholic Beverages\nand Tobacco", "15.21", "9.5 9.9 9.6 9.3 8.6 8.0 7.7 7.7 7.9 7.8 7.7 7.6 7.5"),
    ("Clothing and Footwear", "80.78", "7.9 8.0 8.4 8.5 8.2 7.6 7.3 7.3 7.0 6.6 6.7 6.5 6.5"),
    ("Housing, Water,\nElectricity, Gas, and\nOther Fuels", "114.11", "17.1 9.6 9.7 9.9 8.8 8.3 8.0 7.1 7.5 7.9 7.7 7.7 7.6"),
    ("Furnishing, Household\nEquip., Routine\nHousehold\nMaintenance", "82.36", "6.6 6.7 6.4 6.6 6.3 5.4 5.5 5.4 5.3 5.7 5.8 5.6 5.4"),
    ("Health", "8.15", "8.8 8.9 8.7 9.3 9.6 8.8 8.4 8.5 9.6 8.9 9.0 8.9 8.9"),
    ("Transport", "58.08", "(0.6) (1.6) 9.3 2.2 0.4 (0.3) 1.3 3.4 2.4 5.7 5.3 5.8 10.8"),
    ("Communication", "12.94", "5.0 5.2 5.3 4.2 4.8 6.0 6.0 5.6 4.8 4.7 4.5 4.5 3.4"),
    ("Recreation and Culture", "13.84", "7.0 6.9 7.2 6.7 6.5 6.2 6.3 7.3 6.6 6.7 6.7 6.1 6.3"),
    ("Education", "26.62", "7.8 7.9 7.9 5.9 5.4 5.4 5.4 3.8 4.3 4.3 4.3 4.7 4.6"),
    ("Restaurant and Hotel", "3.37", "10.7 10.2 9.5 10.1 9.5 9.2 9.0 8.9 8.7 8.4 8.3 8.1 8.1"),
    ("Miscellaneous Goods\n& Services", "49.69", "9.3 9.5 9.7 9.5 9.4 8.0 7.4 7.3 7.4 6.9 6.9 6.9 7.0"),
]  # fmt: skip

OCTOBER_TITLE = "Table 1: Annual Inflation by CPI Main Groups: October 2025 - October 2026 (%)"


def make_bulletin(
    path: Path,
    title: str = OCTOBER_TITLE,
    rows: list[tuple[str, str, str]] = OCTOBER_2026,
    pages_before: int = 1,
) -> Path:
    """Writes a bulletin-like PDF: some pages of text, then the title and the table."""
    pdf = FPDF(orientation="landscape")
    pdf.set_font("Helvetica", size=8)
    for number in range(pages_before):
        pdf.add_page()
        pdf.multi_cell(0, 5, f"Volume 283 - The Monthly - page {number + 1}\nINFLATION\nText...")

    pdf.add_page()
    pdf.cell(0, 8, title, new_x="LMARGIN", new_y="NEXT")
    widths = (45, 16) + (16,) * len(MONTH_HEADERS)
    with pdf.table(col_widths=widths, text_align="LEFT", line_height=4) as table:
        table.row(["Main Group", "Division\nWeight", *MONTH_HEADERS])
        for name, weight, values in rows:
            table.row([name, weight, *values.split()])
    pdf.output(str(path))
    return path
