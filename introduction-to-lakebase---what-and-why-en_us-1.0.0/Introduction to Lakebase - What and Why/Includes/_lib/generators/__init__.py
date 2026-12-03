"""
Generator registry for AI-generated data.

Used by setup_orchestrator when config.data.source == 'generated'. A
generator is a function that produces a Spark DataFrame and is registered
by name. Generators are deterministic (seeded) so demos are reproducible
across cohorts.

Curriculum policy: prefer samples-catalog data first. Use a generator only
when no `samples.*` table has the shape the course needs (agent memory
threads, app metrics, customer-service conversation history, etc.). Even
then, keep the data in the OrionRetail domain (customers, products, the
OrionRetail support bot) so the curriculum reads as one company's story.
"""
from typing import Callable

# Auto-import generator modules so their @register_generator decorators run.
# Add new generator modules here as they are added.

_GENERATORS = {}


def register_generator(name: str):
    """Decorator: register a generator function under the given name."""
    def _decorator(fn: Callable):
        if name in _GENERATORS:
            raise KeyError(f"Generator '{name}' already registered")
        _GENERATORS[name] = fn
        return fn
    return _decorator


def get_generator(name: str):
    if name not in _GENERATORS:
        raise KeyError(
            f"Unknown generator '{name}'. Available: {sorted(_GENERATORS.keys())}"
        )
    return _GENERATORS[name]


def list_generators() -> list:
    return sorted(_GENERATORS.keys())


# Wave 5 will add: lb502_agent_memory_seed, lb503_product_descriptions,
# lb503_customer_reviews, lb102_app_metrics, lb205_product_embeddings, etc.
# Each lives in its own module here.
