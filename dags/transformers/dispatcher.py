import importlib
import logging

logger = logging.getLogger(__name__)


def default_transform_json_data(input_data, **kwargs) -> dict:
    logger.warning("No transformer found. Using pass-through.")
    return input_data


def get_transformer(state: str, county: str, site_type: str):
    """
    Dynamically load state registry and return transformer function.
    """

    state = state.upper()
    county = county.upper()

    try:
        module_path = f"transformers.{state}.registry"
        state_registry_module = importlib.import_module(module_path)
    except ModuleNotFoundError:
        logger.warning(f"State {state} not found.")
        return default_transform_json_data

    registry = getattr(state_registry_module, "TRANSFORMER_REGISTRY", {})

    county_map = registry.get(county)
    if not county_map:
        logger.warning(f"County {county} not found in {state}.")
        return default_transform_json_data

    transformer_func = county_map.get(site_type)
    if not transformer_func:
        logger.warning(
            f"Site type {site_type} not found for {county}, {state}."
        )
        return default_transform_json_data

    logger.info(f"Transformer resolved: {transformer_func}")
    return transformer_func