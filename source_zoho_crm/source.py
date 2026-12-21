#
# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
#

import logging
from typing import TYPE_CHECKING, Any, List, Mapping, Tuple

from airbyte_cdk.sources import AbstractSource

from .api import ZohoAPI
from .streams import ZohoStreamFactory


if TYPE_CHECKING:
    # This is a workaround to avoid circular import in the future.
    # TYPE_CHECKING is False at runtime, but True when system performs type checking
    # See details here https://docs.python.org/3/library/typing.html#typing.TYPE_CHECKING
    from airbyte_cdk.sources.streams import Stream


class SourceZohoCrm(AbstractSource):
    def check_connection(self, logger: logging.Logger, config: Mapping[str, Any]) -> Tuple[bool, any]:
        """
        :param config:  the user-input config object conforming to the connector's spec.json
        :param logger:  logger object
        :return Tuple[bool, any]: (True, None) if the input config can be used to connect to the API successfully, (False, error) otherwise.
        """
        api = ZohoAPI(config)
        return api.check_connection()

    def read(self, logger, config, catalog, state=None):
        # The configured Deals stream must not vanish during dynamic discovery.
        # Otherwise an overwrite destination could finalize an empty generation.
        self._configured_stream_names = {item.stream.name for item in catalog.streams}
        self._configured_deals_names = {
            item.stream.name for item in catalog.streams
            if item.stream.name.lower().replace("_", "") in (
                "incrementaldealszohocrmstream", "incrementalpotentialszohocrmstream", "incrementalcontactszohocrmstream",
                "incrementalproductszohocrmstream", "incrementalproductsformzohocrmstream"
            )
        }
        try:
            yield from super().read(logger, config, catalog, state)
        finally:
            self._configured_deals_names = set()
            self._configured_stream_names = None

    def streams(self, config: Mapping[str, Any]) -> List["Stream"]:
        """
        :param config: A Mapping of the user input configuration as defined in the connector spec.
        """
        stream_factory = ZohoStreamFactory(config)
        configured = getattr(self, "_configured_stream_names", None)
        streams = stream_factory.produce(configured_stream_names=configured)
        expected = set(configured) if configured is not None else getattr(self, "_configured_deals_names", set())
        missing = expected - {stream.name for stream in streams}
        if missing:
            raise RuntimeError("Configured stream missing from discovery: " + ", ".join(sorted(missing)))
        return streams
