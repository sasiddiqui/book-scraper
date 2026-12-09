# Approximate conversion rates to USD, used by the generic scrapers that read a
# price currency from the store (Store API, JSON-LD, Shopify cart.js).
# The frontend treats every stored price as USD. Update these occasionally; older
# per-store constants (TRY_TO_USD in the Turkish scrapers) read from here too.
TO_USD: dict[str, float] = {
    "USD": 1.0,
    "CAD": 0.72,
    "GBP": 1.33,
    "EUR": 1.16,
    "AUD": 0.66,
    "TRY": 0.024,
    "SAR": 0.2667,
    "AED": 0.2723,
    "QAR": 0.2747,
    "KWD": 3.26,
    "JOD": 1.41,
    "EGP": 0.0205,
    "INR": 0.0113,
    "PKR": 0.0036,
    "MYR": 0.235,
    "IDR": 0.00006,
}


def to_usd(amount: float, currency: str | None, default_currency: str = "USD") -> float | None:
    """Convert amount in currency (ISO code) to USD; None when the code is unknown."""
    code = (currency or default_currency or "USD").strip().upper()
    rate = TO_USD.get(code)
    if rate is None:
        return None
    return round(float(amount) * rate, 2)
