"""Settings for a served app that has no runtime: handed to ``configure_fastapi(settings=)``."""

from collections.abc import Mapping
from typing import Any, TypeVar

from arkitekt_spec.declare.app import AppRegistry
from arkitekt_spec.declare.settings import apply_settings, registry_settings

T = TypeVar("T")


class HandedSettings:
    """A bound app with no clients, holding the settings it was handed."""

    def __init__(self, values: Mapping[str, str]) -> None:
        self.values = dict(values)
        self.settings: dict[str, str | None] = {}

    @property
    def clients(self) -> Mapping[str, Any]:
        return {}

    def get(self, key: type[T], /) -> T | None:
        return None

    def resolve(self, registry: AppRegistry) -> None:
        """Apply defaults; refuse unknown keys and missing required ones.

        Raises:
            ValueError: If a key is unknown or a required setting has no value.
        """
        declared = registry_settings(registry)
        unknown = sorted(set(self.values) - {s.key for s in declared})
        if unknown:
            raise ValueError(
                f"Settings the app does not declare: {', '.join(unknown)}."
            )
        self.settings, missing = apply_settings(declared, self.values)
        if missing:
            raise ValueError(
                f"This app needs {', '.join(missing)}: pass them in settings={{...}}."
            )
