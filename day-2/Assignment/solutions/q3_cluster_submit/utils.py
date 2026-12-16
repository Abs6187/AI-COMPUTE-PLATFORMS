"""Helper utilities packaged for spark-submit --py-files in Day 02 Question 3."""


def parse_and_filter_line(line: str):
    """Parse a CSV line 'id,category,amount' and return (category, amount) if valid & amount >= 100."""
    line = line.strip()
    if not line or line.startswith("id,"):
        return None
    parts = line.split(",")
    if len(parts) != 3:
        return None
    try:
        category = parts[1].strip()
        amount = float(parts[2].strip())
    except ValueError:
        return None
    if amount >= 100.0:
        return (category, amount)
    return None
