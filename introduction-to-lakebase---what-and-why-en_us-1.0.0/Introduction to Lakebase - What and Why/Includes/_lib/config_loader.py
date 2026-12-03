import yaml
from pathlib import Path
from typing import Any, Dict, Optional


class ConfigLoader:
    """Loads and manages demo configuration from a YAML file."""

    def __init__(self, config_path: Optional[str | Path] = None):
        if config_path is None:
            config_path = Path(__file__).parent.parent / "config" / "config.yaml"
        self.config_path = Path(config_path)
        self.config = self._load_config()

    def _load_config(self) -> Dict[str, Any]:
        if not self.config_path.exists():
            raise FileNotFoundError(
                f"Config file not found: {self.config_path}\n"
                "Please create a config file based on Includes_v2/config/config.yaml"
            )
        with open(self.config_path, "r") as f:
            config = yaml.safe_load(f)
        if not config:
            raise ValueError(f"Config file is empty: {self.config_path}")
        return config

    def get(self, key: str, default: Any = None) -> Any:
        """Get a value using dot notation (e.g. 'catalog.schema_name', 'agents.llm_endpoint_name')."""
        value = self.config
        for k in key.split("."):
            if isinstance(value, dict) and k in value:
                value = value[k]
            else:
                return default
        return value

    def get_all(self) -> Dict[str, Any]:
        return self.config

    def get_catalog_config(self) -> Dict[str, Any]:
        return self.config.get("catalog", {})

    def get_data_config(self) -> Dict[str, Any]:
        return self.config.get("data", {})

    def get_genie_config(self) -> Dict[str, Any]:
        return self.config.get("genie", {})

    def get_agent_config(self) -> Dict[str, Any]:
        return self.config.get("agents", {})

    def get_apps_config(self) -> Dict[str, Any]:
        return self.config.get("apps", {})

    def get_mlflow_config(self) -> Dict[str, Any]:
        return self.config.get("mlflow", {})

    def validate(self) -> bool:
        """Validate required fields are present.

        Data section schema (new, OrionRetail era):

            data:
              source: samples | generated | none

              # When source: samples
              samples_table: samples.tpch.orders     # required
              target_table: orders                   # required
              row_count: 10000                       # optional
              transform: orionretail_orders          # optional, name in _lib/transforms/
              enable_change_data_feed: true          # optional

              # When source: generated
              generator: lb502_memory_seed           # required, name in _lib/generators/
              target_table: agent_memory             # required
              generator_params: {...}                # optional kwargs forwarded to the generator
              enable_change_data_feed: false         # optional

        Marketplace Delta Shares are no longer supported. If you still have
        databricks_share_name in your config, this validator warns and falls
        back to the legacy path so older courses keep working until rebased.
        """
        errors = []
        warnings = []

        catalog = self.config.get("catalog", {})
        if not catalog.get("schema_name"):
            errors.append("catalog.schema_name is required")

        data = self.config.get("data") or {}
        if data:
            source = data.get("source")
            if source is None and data.get("databricks_share_name"):
                # Legacy config: warn but allow. setup_orchestrator handles fallback.
                warnings.append(
                    "data.databricks_share_name is deprecated. "
                    "Use data.source: samples + data.samples_table instead."
                )
            elif source is None:
                errors.append(
                    "data.source is required when data section exists. "
                    "Use 'samples', 'generated', or 'none' (or omit the data section)."
                )
            elif source == "samples":
                if not data.get("samples_table"):
                    errors.append("data.samples_table is required when data.source is 'samples'")
                if not data.get("target_table"):
                    errors.append("data.target_table is required when data.source is 'samples'")
            elif source == "generated":
                if not data.get("generator"):
                    errors.append("data.generator is required when data.source is 'generated'")
                if not data.get("target_table"):
                    errors.append("data.target_table is required when data.source is 'generated'")
            elif source == "none":
                pass  # explicit opt-out, no further fields required
            else:
                errors.append(
                    f"data.source must be one of: samples, generated, none. Got: '{source}'"
                )

        for w in warnings:
            print(f"[config-loader] WARNING: {w}")

        if errors:
            msg = "Configuration validation failed:\n"
            for i, e in enumerate(errors, 1):
                msg += f"  {i}. {e}\n"
            msg += f"\nConfig file: {self.config_path}"
            raise ValueError(msg)

        return True


def load_config(config_path: Optional[str | Path] = None) -> ConfigLoader:
    """Convenience function to load configuration."""
    return ConfigLoader(config_path)
