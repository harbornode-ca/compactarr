"""Async clients for Sonarr and Radarr v3 APIs."""

from __future__ import annotations

import logging
from typing import Any

import httpx

from compactarr.config import ArrConfig

logger = logging.getLogger(__name__)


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

    async def _find_radarr_movie_file(self, remote_path: str) -> dict[str, Any] | None:
        # Radarr requires a movieId (or movieFileIds) filter; an unfiltered request
        # returns HTTP 400 on current versions.
        movies = await self._request("GET", "/api/v3/movie")
        if not isinstance(movies, list):
            return None
        for movie in movies:
            if not isinstance(movie, dict) or not isinstance(movie.get("id"), int):
                continue
            files = await self._request(
                "GET", "/api/v3/moviefile", params={"movieId": int(movie["id"])}
            )
            if not isinstance(files, list):
                continue
            for item in files:
                if isinstance(item, dict) and item.get("path") == remote_path:
                    return item
        return None

    async def _find_radarr_movie_id(self, remote_path: str) -> int | None:
        movie_file = await self._find_radarr_movie_file(remote_path)
        if movie_file is not None and isinstance(movie_file.get("movieId"), int):
            return int(movie_file["movieId"])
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

    async def _find_sonarr_episode_file(self, remote_path: str) -> dict[str, Any] | None:
        # Sonarr requires a seriesId (or episodeFileIds) filter; an unfiltered request
        # returns HTTP 400 on current versions.
        series = await self._request("GET", "/api/v3/series")
        if not isinstance(series, list):
            return None
        for show in series:
            if not isinstance(show, dict) or not isinstance(show.get("id"), int):
                continue
            episode_files = await self._request(
                "GET", "/api/v3/episodefile", params={"seriesId": int(show["id"])}
            )
            if not isinstance(episode_files, list):
                continue
            for item in episode_files:
                if isinstance(item, dict) and item.get("path") == remote_path:
                    return item
        return None

    async def _find_sonarr_series_id(self, remote_path: str) -> int | None:
        episode_file = await self._find_sonarr_episode_file(remote_path)
        if episode_file is None:
            return None
        series_id = episode_file.get("seriesId")
        return int(series_id) if isinstance(series_id, int) else None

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

    async def refresh_item(self, remote_path: str) -> dict[str, Any]:
        """Ask Sonarr/Radarr to fully refresh the series or movie owning ``remote_path``."""
        if self.kind == "radarr":
            movie_id = await self._find_radarr_movie_id(remote_path)
            if movie_id is None:
                raise ArrError(f"Radarr could not find a movie file at {remote_path}")
            result = await self._post_command({"name": "RefreshMovie", "movieIds": [movie_id]})
        elif self.kind == "sonarr":
            series_id = await self._find_sonarr_series_id(remote_path)
            if series_id is None:
                raise ArrError(f"Sonarr could not find an episode file at {remote_path}")
            result = await self._post_command({"name": "RefreshSeries", "seriesId": series_id})
        else:
            raise ArrError(f"Unsupported arr kind {self.kind!r}")
        return result if isinstance(result, dict) else {"result": result}

    @staticmethod
    def _select_grabbed_history_ids(
        records: list[dict[str, Any]], episode_ids: set[int] | None = None
    ) -> list[int]:
        """Pick grabbed history IDs to mark failed/blocklisted, newest first.

        Prefers a grabbed event whose ``downloadId`` matches the most recent
        import event; falls back to the latest grabbed event if no downloadId
        matches. Deduplicates IDs (e.g., for Sonarr season packs).
        """
        filtered: list[dict[str, Any]] = []
        for rec in records:
            if not isinstance(rec, dict):
                continue
            if episode_ids is not None:
                rec_ep_id = rec.get("episodeId")
                if not isinstance(rec_ep_id, int) or rec_ep_id not in episode_ids:
                    continue
            filtered.append(rec)

        def _is_import(rec: dict[str, Any]) -> bool:
            ev = str(rec.get("eventType") or "")
            return ev in {"downloadFolderImported", "episodeFileImported", "movieFileImported"}

        def _is_grabbed(rec: dict[str, Any]) -> bool:
            return str(rec.get("eventType") or "") == "grabbed" and isinstance(rec.get("id"), int)

        import_download_ids: set[str] = set()
        if episode_ids is not None:
            seen_eps: set[int] = set()
            for rec in filtered:
                if _is_import(rec):
                    ep_id = rec.get("episodeId")
                    dl_id = rec.get("downloadId")
                    if isinstance(ep_id, int) and ep_id not in seen_eps:
                        seen_eps.add(ep_id)
                        if isinstance(dl_id, str) and dl_id:
                            import_download_ids.add(dl_id)
        else:
            for rec in filtered:
                if _is_import(rec):
                    dl_id = rec.get("downloadId")
                    if isinstance(dl_id, str) and dl_id:
                        import_download_ids.add(dl_id)
                    break

        selected: list[int] = []
        if import_download_ids:
            for rec in filtered:
                if _is_grabbed(rec) and rec.get("downloadId") in import_download_ids:
                    hid = int(rec["id"])
                    if hid not in selected:
                        selected.append(hid)

        if not selected:
            if episode_ids is not None:
                matched_eps: set[int] = set()
                for rec in filtered:
                    if _is_grabbed(rec):
                        ep_id = rec.get("episodeId")
                        hid = int(rec["id"])
                        if isinstance(ep_id, int) and ep_id not in matched_eps:
                            matched_eps.add(ep_id)
                            if hid not in selected:
                                selected.append(hid)
            else:
                for rec in filtered:
                    if _is_grabbed(rec):
                        selected.append(int(rec["id"]))
                        break

        return selected

    async def _blocklist_history(self, history_path: str, params: dict[str, Any], episode_ids: set[int] | None = None) -> list[int]:
        """Mark the grabbed release(s) as failed/blocklisted via the History API."""
        records = await self._request("GET", history_path, params=params)
        if not isinstance(records, list):
            logger.warning(
                "%s history response for %s was not a list; skipping blocklist",
                self.kind,
                params,
                extra={"arr_kind": self.kind},
            )
            return []
        history_ids = self._select_grabbed_history_ids(records, episode_ids=episode_ids)
        if not history_ids:
            logger.warning(
                "%s found no grabbed history record for %s; proceeding without blocklist",
                self.kind,
                params,
                extra={"arr_kind": self.kind},
            )
            return []
        blocklisted: list[int] = []
        for hid in history_ids:
            await self._request("POST", f"/api/v3/history/failed/{hid}")
            blocklisted.append(hid)
        return blocklisted

    async def remove_and_redownload(
        self, remote_path: str, *, delete_file: bool = True
    ) -> dict[str, Any]:
        """Blocklist the previous release, optionally delete the arr-managed file, and search again."""
        if self.kind == "radarr":
            movie_file = await self._find_radarr_movie_file(remote_path)
            if movie_file is None:
                raise ArrError(f"Radarr could not find a movie file at {remote_path}")
            file_id = movie_file.get("id")
            movie_id = movie_file.get("movieId")
            if not isinstance(file_id, int) or not isinstance(movie_id, int):
                raise ArrError(f"Radarr movie file record is incomplete for {remote_path}")
            blocklisted = await self._blocklist_history(
                "/api/v3/history/movie", {"movieId": movie_id}
            )
            if delete_file:
                await self._request("DELETE", f"/api/v3/moviefile/{file_id}")
            result = await self._post_command({"name": "MoviesSearch", "movieIds": [movie_id]})
        elif self.kind == "sonarr":
            episode_file = await self._find_sonarr_episode_file(remote_path)
            if episode_file is None:
                raise ArrError(f"Sonarr could not find an episode file at {remote_path}")
            file_id = episode_file.get("id")
            series_id = episode_file.get("seriesId")
            if not isinstance(file_id, int) or not isinstance(series_id, int):
                raise ArrError(f"Sonarr episode file record is incomplete for {remote_path}")
            episodes = await self._request(
                "GET", "/api/v3/episode", params={"seriesId": series_id}
            )
            episode_ids = (
                [
                    int(episode["id"])
                    for episode in episodes
                    if isinstance(episode, dict)
                    and episode.get("episodeFileId") == file_id
                    and isinstance(episode.get("id"), int)
                ]
                if isinstance(episodes, list)
                else []
            )
            blocklisted = await self._blocklist_history(
                "/api/v3/history/series",
                {"seriesId": series_id},
                episode_ids=set(episode_ids) if episode_ids else None,
            )
            if delete_file:
                await self._request("DELETE", f"/api/v3/episodefile/{file_id}")
            if episode_ids:
                result = await self._post_command(
                    {"name": "EpisodeSearch", "episodeIds": episode_ids}
                )
            else:
                result = await self._post_command(
                    {"name": "SeriesSearch", "seriesId": series_id}
                )
        else:
            raise ArrError(f"Unsupported arr kind {self.kind!r}")
        payload = result if isinstance(result, dict) else {"result": result}
        payload["blocklisted_history_ids"] = blocklisted
        payload["deleted_file"] = delete_file
        return payload


async def test_arr_connection(
    kind: str,
    url: str,
    api_key: str,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
) -> list[dict[str, Any]]:
    client = ArrClient(kind, url, api_key, transport=transport)
    return await client.list_root_folders()
