"""Derived values use the same report's comparatives. Values remain in yuan."""

from decimal import ROUND_HALF_UP, Decimal, localcontext

CORE = ("revenue", "parent_profit", "sales_cash", "operating_cashflow")
FLOW = ("sales_cash", "deposit_inflow", "interbank_outflow", "operating_cashflow")


def summarize(metrics):
    """Use the latest visible fields, with explicit omissions and no imputed values."""
    by_name = {r["metric"]: r for r in metrics}
    comparison = {}
    with localcontext() as ctx:
        ctx.prec = 64
        for metric in CORE:
            row = by_name.get(metric)
            item = {"delta_yuan": None, "yoy_pct": None}
            if row is None:
                item["status"] = "missing"
            elif row["prior_year"] is None:
                item["status"] = "no_comparison"
            else:
                base = row["prior_year"]
                delta = row["value"] - base
                item.update(delta_yuan=delta, status="nonpositive_base")
                if base > 0:
                    item.update(
                        status="ok",
                        yoy_pct=(delta * 100 / base).quantize(Decimal("0.01"), ROUND_HALF_UP),
                    )
            comparison[metric] = item

        missing = [m for m in FLOW if m not in by_name or by_name[m]["prior_year"] is None]
        if missing:
            bridge = {"status": "incomplete", "missing": missing}
        else:
            changes = {m: by_name[m]["value"] - by_name[m]["prior_year"] for m in FLOW}
            # Outflows reduce operating cash. The remainder has no causal interpretation.
            total = changes.pop("operating_cashflow")
            changes["interbank_outflow"] *= -1
            changes["other"] = total - sum(changes.values())
            bridge = {"status": "ok", "total_delta_yuan": total, "contributions_yuan": changes}
    return {"version": "consolidated-ytd-v1", "comparison": comparison, "cashflow": bridge}
