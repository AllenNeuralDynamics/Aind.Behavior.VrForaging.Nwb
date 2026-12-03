import json
import logging
import typing as t
from importlib import resources

import numpy as np
import pandas as pd

from .._base import AbstractProcessor, cached_frame
from ._helper import (
    parse_manual_water_delivery,
    parse_odor_offset,
    parse_stop_edges,
    parse_water_delivery,
)
from ._licks import LicksProcessor

logger = logging.getLogger(__name__)

#: HED schema version the sidecar's annotations are written against (validated against 8.4.0 and 8.5.0).
HED_SCHEMA_VERSION = "8.4.0"

#: Columns of the events table after ``event_type``. Each is described in ``nwb_file/events_sidecar.json``.
CONTEXT_COLUMNS = (
    "site_index",
    "patch_index",
    "block_index",
    "odor_id",
    "concentration",
    "reward_volume",
    "reward_probability",
    "reward_source",
)
EVENT_COLUMNS = ("event_type", *CONTEXT_COLUMNS)
_STRING_COLUMNS = ("event_type", "reward_source")

#: ``Site.site_label`` -> (enter, exit) event types. ``Unspecified`` is a placeholder and emits nothing.
_SITE_EVENTS: dict[str, tuple[str, str]] = {
    "RewardSite": ("reward_site_enter", "reward_site_exit"),
    "InterSite": ("inter_site_enter", "inter_site_exit"),
    "InterPatch": ("inter_patch_enter", "inter_patch_exit"),
    "PostPatch": ("post_patch_enter", "post_patch_exit"),
}

#: ``Site.reward_amount`` is in milliliters; the events table (and its HED annotation) uses cubic meters.
_ML_TO_M3 = 1e-6


def load_events_sidecar() -> dict[str, t.Any]:
    """The BIDS-style sidecar (descriptions + HED) shipped with the package."""
    path = resources.files("aind_behavior_vr_foraging_packaging.nwb_file").joinpath("events_sidecar.json")
    return json.loads(path.read_text(encoding="utf-8"))


def _empty_events() -> pd.DataFrame:
    empty = pd.DataFrame({col: pd.Series(dtype=object if col in _STRING_COLUMNS else float) for col in EVENT_COLUMNS})
    empty.index = pd.Index([], dtype=float, name="timestamp")
    return empty


class _EventBuilder:
    """Accumulates event rows, filling site/patch/block context from the site intervals."""

    def __init__(self, sites: pd.DataFrame) -> None:
        self.sites = sites.sort_values("start_time").reset_index(drop=True)
        self._starts = self.sites["start_time"].to_numpy(dtype=float)
        self._stops = self.sites["stop_time"].to_numpy(dtype=float)
        self._frames: list[pd.DataFrame] = []

    def add(
        self,
        times: t.Iterable[float],
        event_type: str,
        *,
        positions: np.ndarray | None = None,
        context: t.Sequence[str] = (),
        **columns: t.Any,
    ) -> None:
        """Append one row per time.

        The *context* columns (site/patch/block index) are taken from the sites at ``positions``; *columns*
        set the remaining columns explicitly. Context is limited to what the event's own HED annotation
        references: events sharing a timestamp are validated as one HED string, so an index repeated across
        simultaneous events would be a repeated tag group.
        """
        times = np.asarray(list(times), dtype=float)
        if times.size == 0:
            return
        frame = pd.DataFrame({"event_type": event_type}, index=pd.Index(times, name="timestamp"))
        for col in context:
            frame[col] = self.sites[col].to_numpy(dtype=float)[positions]
        for col, value in columns.items():
            frame[col] = value
        self._frames.append(frame)

    def result(self) -> pd.DataFrame:
        if not self._frames:
            return _empty_events()
        events = pd.concat(self._frames)
        for col in EVENT_COLUMNS:
            if col not in events:
                events[col] = None if col == "reward_source" else np.nan
        events = events[list(EVENT_COLUMNS)].sort_index(kind="stable")
        events["reward_source"] = events["reward_source"].astype(object).where(events["reward_source"].notna(), None)
        events.index.name = "timestamp"
        return events


def build_events(
    sites: pd.DataFrame,
    *,
    lick_onsets: t.Iterable[float] = (),
    valve_opens: t.Iterable[float] = (),
    manual_valve_opens: t.Iterable[float] = (),
    odor_offsets: t.Iterable[float] = (),
    stop_onsets: t.Iterable[float] = (),
    stop_offsets: t.Iterable[float] = (),
) -> pd.DataFrame:
    """Assemble the unified events table, one row per event, sorted by timestamp.

    Pure function of already-parsed streams, so it is testable without a dataset. See
    :class:`EventsProcessor` for where each input comes from.
    """
    if sites.empty:
        return _empty_events()
    b = _EventBuilder(sites)
    s = b.sites
    own = np.arange(len(s))
    starts = s["start_time"].to_numpy(dtype=float)
    stops = s["stop_time"].to_numpy(dtype=float)

    # Site enter / exit, by label.
    for label, (enter, leave) in _SITE_EVENTS.items():
        pos = own[(s["site_label"] == label).to_numpy()]
        b.add(starts[pos], enter, positions=pos, context=("site_index",))
        b.add(stops[pos], leave, positions=pos, context=("site_index",))

    # Patch and block enter / exit: first start and last stop of each run of sites.
    for key, enter, leave, context in (
        ("patch_index", "patch_enter", "patch_exit", ("patch_index",)),
        ("block_index", "block_onset", "block_offset", ("block_index",)),
    ):
        grouped = s.groupby(key, sort=False)
        first, last = grouped.head(1).index.to_numpy(), grouped.tail(1).index.to_numpy()
        b.add(starts[first], enter, positions=first, context=context)
        b.add(stops[last], leave, positions=last, context=context)

    # Odor: one onset row per active channel (a mixture has several); one offset per valve closing.
    has_odor = s["odor_onset_time"].notna().to_numpy()
    for pos in own[has_odor]:
        concentrations = np.asarray(s["odor_concentration"].iloc[pos], dtype=float)
        channels = np.flatnonzero(concentrations > 0)
        onset = s["odor_onset_time"].iloc[pos]
        if channels.size == 0:
            b.add([onset], "odor_onset")
        for channel in channels:
            b.add([onset], "odor_onset", odor_id=float(channel), concentration=concentrations[channel])
    offsets = np.sort(np.asarray(list(odor_offsets), dtype=float))
    onsets = s.loc[has_odor, "odor_onset_time"].to_numpy(dtype=float)
    after = np.searchsorted(offsets, onsets, side="right")
    b.add(offsets[after[after < len(offsets)]], "odor_offset")

    # Choice tone, and the reward probability (sampled at the reward, else when the choice was made).
    choice = s["choice_cue_time"].notna().to_numpy()
    b.add(s["choice_cue_time"].to_numpy(dtype=float)[choice], "tone")
    when = s["reward_onset_time"].where(s["reward_onset_time"].notna(), s["choice_cue_time"]).to_numpy(dtype=float)
    sampled = s["reward_probability"].notna().to_numpy() & ~np.isnan(when)
    b.add(
        when[sampled],
        "reward_probability",
        reward_probability=s["reward_probability"].to_numpy(dtype=float)[sampled],
    )

    # Water: every valve opening is a reward row; manual ones are flagged and carry no site volume.
    valve = np.asarray(list(valve_opens), dtype=float)
    manual = np.isin(valve, np.asarray(list(manual_valve_opens), dtype=float))
    volume_by_time = {
        float(time): float(amount) * _ML_TO_M3
        for time, amount in zip(s["reward_onset_time"], s["reward_amount"], strict=True)
        if pd.notna(time) and pd.notna(amount)
    }
    volumes = np.array(
        [
            np.nan if is_manual else volume_by_time.get(float(v), np.nan)
            for v, is_manual in zip(valve, manual, strict=True)
        ]
    )
    b.add(valve, "reward", reward_volume=volumes, reward_source=np.where(manual, "manual", "earned"))

    b.add(lick_onsets, "lick")
    b.add(stop_onsets, "stop_onset")
    b.add(stop_offsets, "stop_offset")
    return b.result()


class EventsProcessor(AbstractProcessor):
    """Unified behavioral events, one row per event, described by ``nwb_file/events_sidecar.json``.

    Collects the events of the virtual foraging task from the site table, lickometer, hardware valves and
    operation-control streams into one tall table. ``event_type`` is one of the sidecar's levels; the
    remaining columns give each event's context and are empty (NaN / ``None``) where they do not apply.

    | Column | Type | Unit | Description |
    | --- | --- | --- | --- |
    | `timestamp` | `float` | second | Harp time. |
    | `event_type` | `string` | | Sidecar level, e.g. `reward`, `odor_onset`, `lick`. |
    | `site_index` | `float` | | Site the event happened in. |
    | `patch_index` | `float` | | Patch the event happened in. |
    | `block_index` | `float` | | Block the event happened in. |
    | `odor_id` | `float` | | Olfactometer channel of the odor (one `odor_onset` row per active channel). |
    | `concentration` | `float` | percentage | Concentration of that odor channel. |
    | `reward_volume` | `float` | cubic meter | Volume delivered; empty for manual deliveries. |
    | `reward_probability` | `float` | | Probability of reward when it was sampled (`reward_probability` events). |
    | `reward_source` | `string` | | `earned` (task logic) or `manual` (experimenter), on `reward` events. |

    Every valve opening is a `reward` event, so manual and earned water are both accounted for.
    ``stop_*`` events are every IsStopped transition, not only the last stop before a choice.
    """

    __output_name__ = "events"

    def _site_table(self) -> pd.DataFrame:
        from ..pipeline.session import resolve_site_table_processor  # deferred: pipeline imports this package

        return resolve_site_table_processor(self.dataset, strict_parsing=self._strict_parsing).compute()

    @cached_frame
    def _compute(self) -> pd.DataFrame:
        """Returns all events sorted by timestamp. Index ``"timestamp"`` (harp seconds); columns ``EVENT_COLUMNS``."""
        licks = LicksProcessor(self.dataset, strict_parsing=self._strict_parsing).compute()
        stop_onsets, stop_offsets = parse_stop_edges(self.dataset)
        return build_events(
            self._site_table(),
            lick_onsets=licks.index[licks["is_lick_onset"].astype(bool)],
            valve_opens=parse_water_delivery(self.dataset).index,
            manual_valve_opens=parse_manual_water_delivery(self.dataset).index,
            odor_offsets=parse_odor_offset(self.dataset).index,
            stop_onsets=stop_onsets,
            stop_offsets=stop_offsets,
        )

    def nwbize(self, nwb_file: t.Any) -> t.Any:
        """Add the events to *nwb_file* as an ``EventsTable`` with a ``MeaningsTable`` per categorical column.

        ``event_type`` and ``reward_source`` become categorical columns whose meanings tables carry the
        sidecar's descriptions and per-level HED; the numeric context columns carry their HED value
        templates. Definitions and the schema version go in the file's ``HedLabMetaData``.
        No table is added when there are no events.
        """
        from ndx_hed import HedLabMetaData
        from ndx_hed.utils.bids2nwb import extract_meanings, get_events_table

        df = self.compute()
        if df.empty:
            return nwb_file

        sidecar = load_events_sidecar()
        table_df = df.reset_index().rename(columns={"timestamp": "onset"})
        table_df["reward_source"] = table_df["reward_source"].fillna("n/a")

        if "hed_schema" not in nwb_file.lab_meta_data:
            nwb_file.add_lab_meta_data(
                HedLabMetaData(
                    hed_schema_version=HED_SCHEMA_VERSION,
                    definitions=sidecar["hed_defs"]["HED"]["alldefs"],
                )
            )
        table = get_events_table(
            "events",
            "Behavioral events of the virtual foraging task, annotated with HED.",
            table_df,
            extract_meanings(sidecar),
        )
        nwb_file.add_events_table(table)
        return nwb_file
