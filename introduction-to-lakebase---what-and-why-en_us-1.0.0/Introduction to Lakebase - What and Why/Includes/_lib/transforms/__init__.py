"""
Named data transforms used by the samples loader.

A transform is a function that takes (samples_table: str, row_count: int)
and returns a Spark DataFrame in the shape the course expects. Register a
new transform by adding a module here and importing its functions into
_TRANSFORMS below.

Curriculum-wide convention: every Lakebase course uses the OrionRetail
shared scenario (samples.tpch.* re-indexed and renamed). Add additional
transforms only for genuinely-different shapes (extensions, agent memory,
RAG) - and even then, keep them in the OrionRetail domain.
"""
from .orionretail import (
    orionretail_orders,
    orionretail_customers,
    orionretail_order_items,
    orionretail_products,
)


_TRANSFORMS = {
    "orionretail_orders":       orionretail_orders,
    "orionretail_customers":    orionretail_customers,
    "orionretail_order_items":  orionretail_order_items,
    "orionretail_products":     orionretail_products,
}


def get_transform(name: str):
    if name not in _TRANSFORMS:
        raise KeyError(
            f"Unknown transform '{name}'. Available: {sorted(_TRANSFORMS.keys())}"
        )
    return _TRANSFORMS[name]
