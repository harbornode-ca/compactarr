"""Async clients for Sonarr and Radarr v3 APIs."""

from __future__ import annotations

from typing import Any

import httpx

from compactarr.config import ArrConfig


class ArrError(Exception):
    """Sanitized error raised for Sonarr/Radarr API failures."""


class ArrClient:
    """Minimal Sonarr/Radarr client for root folders and post-encode rescans."""

    def __init__(
        self,
        kind: str,
        url: str,
        api_key: str,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 30.0,
    ) -> None:
        self.kind = kind
        self.url = url.rstrip("/")
        self.api_key = api_key
        self.timeout = timeout
        self._transport = transport

    @classmethod
    def from_config(
        cls, kind: str, instance: ArrConfig, *, transport: httpx.AsyncBaseTransport | None = None
    ) -> ArrClient:
        return cls(kind, instance.url, instance.api_key, transport=transport)

    def _client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self.url,
            headers={"X-Api-Key": self.api_key, "Accept": "application/json"},
            timeout=self.timeout,
            transport=self._transport,
        )

    async def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        try:
            async with self._client() as client:
                response = await client.request(method, path, **kwargs)
        except httpx.HTTPError as exc:
            raise ArrError(f"{self.kind} request failed: {exc}") from exc
        if response.status_code >= 400:
            body = response.text[:300].strip()
            raise ArrError(
                f"{self.kind} API {method} {path} returned HTTP {response.status_code}"
                + (f": {body}" if body else "")
            )
        if response.status_code == 204 or not response.content:
            return None
        try:
            return response.json()
        except ValueError as exc:
            raise ArrError(f"{self.kind} API returned invalid JSON for {path}") from exc

    async def list_root_folders(self) -> list[dict[str, Any]]:
        data = await self._request("GET", "/api/v3/rootfolder")
        if not isinstance(data, list):
            raise ArrError(f"{self.kind} rootfolder response was not a list")
        return [item for item in data if isinstance(item, dict) and item.get("path")]

    async def _post_command(self, payload: dict[str, Any]) -> Any:
        return await self._request("POST", "/api/v3/command", json=payload)

    async def _find_radarr_movie_id(self, remote_path: str) -> int | None:
        files = await self._request("GET", "/api/v3/moviefile")
        if isinstance(files, list):
            for item in files:
                if isinstance(item, dict) and item.get("path") == remote_path:
                    movie_id = item.get("movieId")
                    if isinstance(movie_id, int):
                        return movie_id
        movies = await self._request("GET", "/api/v3/movie")
        if isinstance(movies, list):
            for movie in movies:
                if not isinstance(movie, dict):
                    continue
                movie_file = movie.get("movieFile")
                if movie.get("path") == remote_path:
                    return int(movie["id"])
                if isinstance(movie_file, dict) and movie_file.get("path") == remote_path:
                    return int(movie["id"])
        return None

    async def _find_sonarr_series_id(self, remote_path: str) -> int | None:
        files = await self._request("GET", "/api/v3/episodefile")
        if isinstance(files, list):
            for item in files:
                if isinstance(item, dict) and item.get("path") == remote_path:
                    series_id = item.get("seriesId")
                    if isinstance(series_id, int):
                        return series_id
        series = await self._request("GET", "/api/v3/series")
        if isinstance(series, list):
            for show in series:
                if not isinstance(show, dict) or not isinstance(show.get("id"), int):
                    continue
                series_id = int(show["id"])
                episode_files = await self._request(
                    "GET", "/api/v3/episodefile", params={"seriesId": series_id}
                )
                if isinstance(episode_files, list):
                    for item in episode_files:
                        if isinstance(item, dict) and item.get("path") == remote_path:
                            return series_id
        return None

    async def rescan_file(self, remote_path: str) -> dict[str, Any]:
        """Ask Sonarr/Radarr to rescan the item owning ``remote_path``."""
        if self.kind == "radarr":
            movie_id = await self._find_radarr_movie_id(remote_path)
            if movie_id is None:
                raise ArrError(f"Radarr could not find a movie file at {remote_path}")
            result = await self._post_command({"name": "RescanMovie", "movieId": movie_id})
        elif self.kind == "sonarr":
            series_id = await self._find_sonarr_series_id(remote_path)
            if series_id is None:
                raise ArrError(f"Sonarr could not find an episode file at {remote_path}")
            result = await self._post_command({"name": "RescanSeries", "seriesId": series_id})
        else:
            raise ArrError(f"Unsupported arr kind {self.kind!r}")
        return result if isinstance(result, dict) else {"result": result}


async def test_arr_connection(
    kind: str,
    url: str,
    api_key: str,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
) -> list[dict[str, Any]]:
    client = ArrClient(kind, url, api_key, transport=transport)
    return await client.list_root_folders()
