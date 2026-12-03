"""Tests for EventsProcessor."""

import typing as t
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from aind_behavior_vr_foraging_packaging.processing._events import (
    EVENT_COLUMNS,
    EventsProcessor,
    build_events,
    load_events_sidecar,
)
from aind_behavior_vr_foraging_packaging.processing._helper import (
    nearest_positions,
    parse_force_reward,
    parse_manual_water_delivery,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_processor(strict_parsing: bool = False) -> EventsProcessor:
    proc = EventsProcessor.__new__(EventsProcessor)
    proc._dataset = MagicMock()
    proc._dataset.version = "0.6.0"  # required by AbstractProcessor.compute() for dataset_version
    proc._strict_parsing = strict_parsing
    return proc


def _make_force_reward_dataset(index, data, *, start_session_times=None, rng_seed_times=None):
    """Dataset stub whose Behavior/SoftwareEvents/ForceGiveReward stream returns the given rows.

    ``StartSessionTime``/``RngSeed`` streams exist only when their times are given; otherwise they
    are undeclared nodes, as in schemas without them.
    """
    streams = {"ForceGiveReward": (index, data)}
    if start_session_times is not None:
        streams["StartSessionTime"] = (start_session_times, ["2026-01-01T00:00:00Z"] * len(start_session_times))
    if rng_seed_times is not None:
        streams["RngSeed"] = (rng_seed_times, [0] * len(rng_seed_times))

    class _Stream:
        def __init__(self, df: pd.DataFrame) -> None:
            self.data = df
            self.has_data = not df.empty

    class _Node:
        def __init__(self, name: str) -> None:
            self._name = name

        def load(self) -> _Stream:
            index, data = streams[self._name]
            return _Stream(pd.DataFrame({"data": data}, index=np.asarray(index, dtype=float)))

    class _SoftwareEvents:
        def at(self, name: str) -> _Node:
            if name not in streams:
                raise KeyError(f"Stream with name: '{name}' not found in data streams.")
            return _Node(name)

    class _Behavior:
        def at(self, name: str) -> _SoftwareEvents:
            assert name == "SoftwareEvents"
            return _SoftwareEvents()

    class _Dataset:
        def at(self, name: str) -> _Behavior:
            assert name == "Behavior"
            return _Behavior()

    return _Dataset()


def _make_absent_stream_dataset():
    """Dataset stub matching a pre-0.6.0 schema: ForceGiveReward isn't a declared node at all.

    Verified against the real data contract: ``dataset.at("SoftwareEvents").at("ForceGiveReward")``
    raises ``KeyError`` (not ``FileNotFoundError``) when the node was never registered for that
    dataset version -- see ``contraqctor.contract.base._At.__call__``.
    """

    class _SoftwareEvents:
        def at(self, name: str) -> t.NoReturn:
            raise KeyError(f"Stream with name: '{name}' not found in data streams.")

    class _Behavior:
        def at(self, name: str) -> _SoftwareEvents:
            assert name == "SoftwareEvents"
            return _SoftwareEvents()

    class _Dataset:
        def at(self, name: str) -> _Behavior:
            assert name == "Behavior"
            return _Behavior()

    return _Dataset()


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestNearestPositions:
    """Positional nearest-neighbour lookup used to snap software events onto valve openings."""

    def test_exact_below_and_above(self):
        sorted_values = np.array([0.0, 10.0, 20.0])
        query = np.array([-5.0, 0.0, 4.0, 6.0, 20.0, 100.0])
        assert nearest_positions(sorted_values, query).tolist() == [0, 0, 0, 1, 2, 2]

    def test_tie_breaks_toward_earlier(self):
        sorted_values = np.array([0.0, 10.0])
        assert nearest_positions(sorted_values, np.array([5.0])).tolist() == [0]


class TestParseForceReward:
    """The ForceGiveReward stream may be genuinely absent (pre-0.6.0) as well as empty or present."""

    def test_absent_node_returns_empty(self):
        # KeyError from .at() -- the node isn't declared at all for this dataset version.
        result = parse_force_reward(_make_absent_stream_dataset())
        assert result.empty
        assert list(result.columns) == ["data"]

    def test_present_with_data(self):
        dataset = _make_force_reward_dataset(index=[1.0, 2.0], data=["a", "b"])
        result = parse_force_reward(dataset)
        assert result.index.tolist() == [1.0, 2.0]
        assert result["data"].tolist() == ["a", "b"]

    def test_drops_events_before_session_start(self):
        # The pre-fix BehaviorSubject logs one spurious event before the session starts.
        dataset = _make_force_reward_dataset(
            index=[0.5, 0.8, 3.0], data=[0.0, 3.0, 3.0], start_session_times=[0.7], rng_seed_times=[0.9]
        )
        result = parse_force_reward(dataset)
        assert result.index.tolist() == [0.8, 3.0]

    def test_falls_back_to_rng_seed_without_start_session_time(self):
        dataset = _make_force_reward_dataset(index=[0.5, 1.0], data=[0.0, 3.0], rng_seed_times=[0.7])
        result = parse_force_reward(dataset)
        assert result.index.tolist() == [1.0]

    def test_no_session_start_keeps_all_events(self):
        dataset = _make_force_reward_dataset(index=[0.5, 1.0], data=[0.0, 3.0])
        result = parse_force_reward(dataset)
        assert result.index.tolist() == [0.5, 1.0]


class TestManualWaterDelivery:
    """ForceGiveReward events resolve to the valve openings left after automatic deliveries claim theirs."""

    @staticmethod
    def _patch(monkeypatch, valve_times, auto_times, auto_amounts=None):
        amounts = [3.0] * len(auto_times) if auto_amounts is None else auto_amounts
        monkeypatch.setattr(
            "aind_behavior_vr_foraging_packaging.processing._helper.parse_water_delivery",
            lambda ds: pd.Series(True, index=np.asarray(valve_times, dtype=float)),
        )
        monkeypatch.setattr(
            "aind_behavior_vr_foraging_packaging.processing._helper.parse_reward_metadata",
            lambda ds: pd.DataFrame({"data": amounts}, index=np.asarray(auto_times, dtype=float)),
        )

    def test_returns_hardware_valve_times_with_payload(self, monkeypatch):
        # Valve opens at 1.0 (auto), 2.01 (force), 3.0 (auto), 4.02 (force). Force events are
        # software-timestamped slightly off the valve; the returned rows are indexed by valve time
        # but keep the original event payload.
        self._patch(monkeypatch, valve_times=[1.0, 2.01, 3.0, 4.02], auto_times=[1.0, 3.0])
        dataset = _make_force_reward_dataset(index=[2.0, 4.0], data=["a", "b"])
        result = parse_manual_water_delivery(dataset)
        assert result.index.tolist() == [2.01, 4.02]
        assert result["data"].tolist() == ["a", "b"]

    def test_forced_reward_adjacent_to_automatic(self, monkeypatch):
        # A forced reward fires right next to an automatic one. Removing the automatic valve open
        # first prevents the force event from being mis-attributed to the automatic delivery.
        self._patch(monkeypatch, valve_times=[1.0, 1.05], auto_times=[1.0])
        dataset = _make_force_reward_dataset(index=[1.04], data=["a"])
        result = parse_manual_water_delivery(dataset)
        assert result.index.tolist() == [1.05]

    def test_zero_amount_give_reward_does_not_claim_valve(self, monkeypatch):
        # GiveReward with amount 0 is not a real delivery, so it must not consume a valve open.
        self._patch(monkeypatch, valve_times=[5.0], auto_times=[5.0], auto_amounts=[0.0])
        dataset = _make_force_reward_dataset(index=[5.0], data=["a"])
        result = parse_manual_water_delivery(dataset)
        assert result.index.tolist() == [5.0]

    def test_no_unclaimed_valve_returns_empty(self, monkeypatch):
        self._patch(monkeypatch, valve_times=[1.0], auto_times=[1.0])
        dataset = _make_force_reward_dataset(index=[1.0], data=["a"])
        result = parse_manual_water_delivery(dataset)
        assert result.empty

    def test_no_force_reward_events_returns_empty(self, monkeypatch):
        self._patch(monkeypatch, valve_times=[1.0, 2.0], auto_times=[1.0])
        dataset = _make_force_reward_dataset(index=[], data=[])
        result = parse_manual_water_delivery(dataset)
        assert result.empty

    def test_absent_stream_returns_empty(self):
        # Pre-0.6.0 schemas do not register ForceGiveReward.
        result = parse_manual_water_delivery(_make_absent_stream_dataset())
        assert result.empty
        assert list(result.columns) == ["data"]


# ---------------------------------------------------------------------------
# Unified events table
# ---------------------------------------------------------------------------


def _sites() -> pd.DataFrame:
    """Four sites in one patch and block: inter-patch, reward site, inter-site, reward site."""
    nan = np.nan
    return pd.DataFrame(
        {
            "start_time": [0.0, 10.0, 20.0, 30.0],
            "stop_time": [10.0, 20.0, 30.0, 40.0],
            "site_label": ["InterPatch", "RewardSite", "InterSite", "RewardSite"],
            "site_index": [0, 1, 2, 3],
            "patch_index": [0, 0, 0, 0],
            "block_index": [0, 0, 0, 0],
            "odor_concentration": [[0.0, 0.0, 0.0], [100.0, 0.0, 25.0], [0.0, 0.0, 0.0], [0.0, 50.0, 0.0]],
            "odor_onset_time": [nan, 10.5, nan, 30.5],
            "choice_cue_time": [nan, 12.0, nan, 32.0],
            "reward_onset_time": [nan, 13.0, nan, nan],
            "reward_amount": [nan, 0.003, nan, nan],
            "reward_probability": [nan, 0.8, nan, 0.4],
        }
    )


def _single_odor_sites() -> pd.DataFrame:
    sites = _sites()
    sites.at[1, "odor_concentration"] = [100.0, 0.0, 0.0]
    return sites


def _events(sites: pd.DataFrame | None = None, **kwargs) -> pd.DataFrame:
    defaults = {
        "lick_onsets": [12.5],
        "valve_opens": [13.0, 25.0],
        "manual_valve_opens": [25.0],
        "odor_offsets": [11.5, 31.5],
        "stop_onsets": [11.8],
        "stop_offsets": [14.0],
    }
    return build_events(_sites() if sites is None else sites, **{**defaults, **kwargs})


def _of(events: pd.DataFrame, event_type: str) -> pd.DataFrame:
    return events[events["event_type"] == event_type]


class TestBuildEvents:
    def test_columns_and_sorted_index(self):
        events = _events()
        assert list(events.columns) == list(EVENT_COLUMNS)
        assert events.index.name == "timestamp"
        assert events.index.is_monotonic_increasing

    def test_site_events_follow_label(self):
        events = _events()
        assert _of(events, "reward_site_enter").index.tolist() == [10.0, 30.0]
        assert _of(events, "reward_site_exit").index.tolist() == [20.0, 40.0]
        assert _of(events, "inter_site_enter").index.tolist() == [20.0]
        assert _of(events, "inter_patch_enter").index.tolist() == [0.0]
        assert _of(events, "reward_site_enter")["site_index"].tolist() == [1, 3]

    def test_post_patch_label_emits_post_patch_events(self):
        sites = _sites()
        sites.loc[2, "site_label"] = "PostPatch"
        events = build_events(sites)
        assert _of(events, "post_patch_enter").index.tolist() == [20.0]
        assert _of(events, "post_patch_exit").index.tolist() == [30.0]

    def test_unspecified_label_emits_no_site_events(self):
        sites = _sites()
        sites["site_label"] = "Unspecified"
        events = build_events(sites)
        assert not events["event_type"].str.endswith(("_site_enter", "_site_exit")).any()
        assert not events["event_type"].isin(["inter_patch_enter", "post_patch_enter"]).any()

    def test_patch_and_block_span_their_sites(self):
        events = _events()
        assert _of(events, "patch_enter").index.tolist() == [0.0]
        assert _of(events, "patch_exit").index.tolist() == [40.0]
        assert _of(events, "block_onset").index.tolist() == [0.0]
        assert _of(events, "block_offset").index.tolist() == [40.0]

    def test_odor_mixture_gives_one_onset_row_per_active_channel(self):
        onsets = _of(_events(), "odor_onset")
        site1 = onsets.loc[10.5]
        assert len(site1) == 2
        assert sorted(zip(site1["odor_id"], site1["concentration"], strict=True)) == [(0.0, 100.0), (2.0, 25.0)]

    def test_odor_offset_is_the_next_valve_closing(self):
        offsets = _of(_events(), "odor_offset")
        assert offsets.index.tolist() == [11.5, 31.5]

    def test_every_valve_opening_is_a_reward_with_its_source(self):
        rewards = _of(_events(), "reward")
        assert rewards.index.tolist() == [13.0, 25.0]
        assert rewards["reward_source"].tolist() == ["earned", "manual"]

    def test_reward_volume_is_cubic_meters_for_earned_only(self):
        rewards = _of(_events(), "reward")
        assert rewards["reward_volume"].iloc[0] == pytest.approx(0.003e-6)
        assert np.isnan(rewards["reward_volume"].iloc[1])

    def test_context_is_limited_to_what_the_events_annotation_references(self):
        # Simultaneous events are validated as one HED string, so indices are not repeated across them.
        events = _events()
        for event_type in ("reward", "lick", "tone", "stop_onset", "odor_offset"):
            assert (
                events.loc[events["event_type"] == event_type, ["site_index", "patch_index", "block_index"]]
                .isna()
                .all()
                .all()
            )
        assert _of(events, "patch_enter")[["site_index", "block_index"]].isna().all().all()

    def test_reward_probability_is_sampled_at_reward_else_choice(self):
        probs = _of(_events(), "reward_probability")
        assert probs.index.tolist() == [13.0, 32.0]
        assert probs["reward_probability"].tolist() == [0.8, 0.4]

    def test_licks_tone_and_stops(self):
        events = _events()
        assert _of(events, "lick").index.tolist() == [12.5]
        assert _of(events, "tone").index.tolist() == [12.0, 32.0]
        assert _of(events, "stop_onset").index.tolist() == [11.8]
        assert _of(events, "stop_offset").index.tolist() == [14.0]

    def test_empty_sites_give_empty_frame_with_columns(self):
        events = build_events(_sites().iloc[0:0])
        assert events.empty
        assert list(events.columns) == list(EVENT_COLUMNS)

    def test_event_types_are_all_in_the_sidecar(self):
        levels = set(load_events_sidecar()["event_type"]["Levels"])
        assert set(_events()["event_type"]) <= levels


class TestEventsProcessor:
    def test_output_name_is_events(self):
        assert EventsProcessor.__new__(EventsProcessor).output_name == "events"


class TestEventsNwbize:
    """The events land in the file as an EventsTable, with meanings tables and HED that validate."""

    @staticmethod
    def _run(monkeypatch, events: pd.DataFrame | None = None):
        events = _events(_single_odor_sites()) if events is None else events
        import datetime

        from pynwb import NWBFile

        monkeypatch.setattr(EventsProcessor, "compute", lambda self: events)
        nwb = NWBFile(  # ty: ignore[abstract-class-instantiation]
            session_description="test", identifier="test", session_start_time=datetime.datetime.now(datetime.UTC)
        )
        return _make_processor().nwbize(nwb)

    def test_writes_events_table_with_meanings(self, monkeypatch):
        nwb = self._run(monkeypatch)
        table = nwb.events["events"]
        assert len(table) == len(_events(_single_odor_sites()))
        assert set(table.colnames) >= {"event_type", "reward_source", "site_index", "reward_volume"}
        meanings = table.get_meanings_for_column("event_type")
        assert "post_patch_enter" in meanings["value"][:]
        assert "HED" in meanings.colnames

    def test_hed_metadata_carries_version_and_definitions(self, monkeypatch):
        hed = self._run(monkeypatch).lab_meta_data["hed_schema"]
        assert hed.hed_schema_version == "8.4.0"
        assert "definition/post-patch-in" in hed.definitions.lower()

    def test_hed_annotations_validate(self, monkeypatch):
        from ndx_hed.utils.hed_nwb_validator import HedNWBValidator

        nwb = self._run(monkeypatch)
        issues = HedNWBValidator(nwb.lab_meta_data["hed_schema"]).validate_table(nwb.events["events"])
        assert [i for i in issues if "warning" not in str(i).lower()] == []

    @pytest.mark.xfail(
        reason="HED allows one Onset per definition per timestamp, but a mixture emits one odor_onset per channel",
        strict=True,
    )
    def test_odor_mixture_validates(self, monkeypatch):
        from ndx_hed.utils.hed_nwb_validator import HedNWBValidator

        nwb = self._run(monkeypatch, _events())
        issues = HedNWBValidator(nwb.lab_meta_data["hed_schema"]).validate_table(nwb.events["events"])
        assert [i for i in issues if "warning" not in str(i).lower()] == []

    def test_no_events_adds_no_table(self, monkeypatch):
        nwb = self._run(monkeypatch, build_events(_sites().iloc[0:0]))
        assert len(nwb.events) == 0
