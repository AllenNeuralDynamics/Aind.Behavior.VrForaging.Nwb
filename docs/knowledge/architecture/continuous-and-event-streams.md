---
type: Component
title: Continuous and event stream processors
description: Position/velocity, licks, sniffing, software-events, and events processors — the non-site outputs and their NWB representations.
resource: src/aind_behavior_vr_foraging_packaging/processing/
tags: [architecture, processor, position, velocity, licks, sniffing, software-events, events, timestamp, index]
timestamp: 2026-09-17T00:00:00Z
---

Beyond the [site table](site-table.md), five processors produce continuous
or event-level outputs. All subclass [`AbstractProcessor`](processor-abstraction.md)
and follow the same `_compute`/`nwbize` contract.

# The shared index convention

Every one of these five `_compute()` frames is indexed by [harp
time](data-contract-and-versioning.md), in seconds, with the pandas index
explicitly named **`"timestamp"`**. This is an enforced convention, not an
accident of whatever the upstream raw column happened to be called:
`position_velocity` and `licks` used to leak the raw Harp column's index name
(`"Time"`) unchanged, and `sniffing`'s resampled grid used to carry no name at
all (`None`) on its populated path — only its empty-frame fallback set
`"timestamp"`. All three now set `df.index.name = "timestamp"` explicitly
before returning, matching what `events` and `software_events` already did
deliberately.

`"timestamp"` was chosen over `"Time"` because it is NWB's own vocabulary, not
because it looks nicer: `pynwb.event.EventsTable` requires a column literally
named `timestamp`, and `pynwb.TimeSeries` calls its time array `timestamps`.
`"Time"` appears nowhere in NWB's schema — it only survived here because two
processors forgot to rename an inherited raw column. `position_velocity`'s
own `nwbize()` already renamed its index to `timestamp` when building its
`DynamicTable`, so standardizing the parquet-facing index on the same name
just makes the two outputs agree.

# PositionAndVelocityProcessor

`output_name = "position_velocity"`. Computes `position` (cm) and `velocity`
(cm/s) from the treadmill encoder, indexed by `timestamp` (harp time).

- Reads `Behavior/HarpTreadmill/SensorData` (`Encoder`) and the rig calibration
  (`harp_treadmill.calibration`: `wheel_diameter`, `pulses_per_revolution`,
  `invert_direction`). Missing calibration raises `KeyError` with a note.
- `sampling_rate_hz` (default 250 Hz via the pipeline; `None` = native): when
  set, the series is resampled with `resample(...).mean()` and the index is
  converted back to harp seconds.
- `compute_position_and_velocity_from_treadmill(dataset, rig_config)` is a
  `@staticmethod` reused by the site table to derive velocity.
- `nwbize()` adds a `Position`/`SpatialSeries` and a velocity `TimeSeries` to
  the `behavior` processing module.

# LicksProcessor

`output_name = "licks"`. Produces a boolean `is_lick_onset` series indexed by
`timestamp` (harp time).

- Reads `Behavior/HarpLickometer/LickState` (`Channel0`), keeps distinct
  state transitions (alternating onset/offset starting on the first onset),
  mirroring `contraqctor.qc.harp.lickety_split`.
- `refractory_period_s` (default 0.01): onsets closer than this to the prior
  onset are treated as spurious double-detections and removed with their
  paired offset.
- `nwbize()` adds a `licks` `TimeSeries` to the `behavior` module.

# SniffingProcessor

`output_name = "sniffing"`. Produces a filtered breathing signal (`voltage`,
V) indexed by `timestamp` (harp time); the sampling rate is stored in
`df.attrs["sampling_rate_hz"]`.

- Reads `Behavior/HarpSniffDetector/RawVoltage`, resamples onto a uniform grid
  (default: median sample rate, or `resampling_frequency_hz`), then applies a
  0.2–20 Hz Butterworth band-pass (`scipy.signal.butter` + `filtfilt`),
  mirroring `contraqctor.qc.harp.sniff_detector`.
- `nwbize()` adds a `sniffing` `TimeSeries` to the `behavior` module.

# SoftwareEventsProcessor

`output_name = "software_events"`. Collects **all** `Behavior/SoftwareEvents`
streams into a single tall table: columns `event_name` (str) and `data`
(JSON-serialized payload), indexed by `timestamp` (harp seconds).

- Payloads are polymorphic; parse back with `df["data"].apply(json.loads)`,
  or flatten one type with `pd.json_normalize`.
- Streams contraqctor flags via `has_error` are skipped (or raise if
  `strict_parsing`) — that is a *known* condition, already reported upstream. An
  event type that never fired is skipped as empty. Anything else — a stream that
  loads but lacks its `data` column, say — propagates; see
  [error-policy.md](../conventions/error-policy.md).
- `nwbize()` differs from `compute()`: it writes **one `DynamicTable`
  acquisition per event type** (preserving the original stream structure)
  rather than the single tall table, using
  `acquisition.helper.clean_dataframe_for_nwb` to coerce NWB-safe dtypes.

# EventsProcessor

`output_name = "events"`. One tall table of the task's behavioral events, one row
per event, described by the sidecar `nwb_file/events_sidecar.json` (the event
vocabulary, per-level descriptions, and HED annotations). Unlike
`SoftwareEventsProcessor` (a passthrough of raw streams) it is **derived** from
the site table, lickometer, hardware valve and `IsStopped` streams.

- Columns: `event_type` (a sidecar level) plus `site_index`, `patch_index`,
  `block_index`, `odor_id`, `concentration`, `reward_volume`,
  `reward_probability`, `reward_source`. A context column is filled only where
  that event's own HED annotation references it (site events get `site_index`,
  patch events `patch_index`, `odor_onset` gets `odor_id`/`concentration`, ...):
  events sharing a timestamp are validated as one HED string, so an index repeated
  across simultaneous events is a repeated tag group. Join to the trials table by
  time for the rest. Index columns are floats so they can be NaN.
- `build_events()` is a pure function of already-parsed streams (testable without a
  dataset); `_compute()` gathers them: the site table (`resolve_site_table_processor`),
  `LicksProcessor`, `parse_water_delivery`, `parse_manual_water_delivery`,
  `parse_odor_offset` and `parse_stop_edges`.
- Event sources: site/patch/block enter/exit from the site rows (`site_label` ->
  `RewardSite`/`InterSite`/`InterPatch`/`PostPatch`; `Unspecified` emits nothing);
  odor onset from the site's `odor_onset_time` (**one row per active olfactometer
  channel**), odor offset from the next falling edge of `EndValve0`; tone at
  `choice_cue_time`; `reward_probability` at the choice time (`choice_cue_time`);
  `stop_onset`/`stop_offset` for every `IsStopped` transition; licks are onsets.
- **Every valve opening is a `reward` row.** `reward_source` is `manual` for the
  openings `parse_manual_water_delivery` recovers for `ForceGiveReward`, else
  `earned`. `_helper.parse_manual_water_delivery` stays the **single source of truth**
  for forced rewards: `Site.has_forced_rewards` bins the same de-conflicted hardware
  times, so the site table and the events table cannot disagree. `reward_volume` is
  `Site.reward_amount` (uL, per the task logic) converted to **m^3** (HED's only volume unit) for earned
  rewards; manual deliveries have no known volume and stay empty.
- `nwbize()` builds a `pynwb.event.EventsTable` named `"events"` with
  `ndx_hed.utils.bids2nwb.get_events_table` from the sidecar: `event_type` and
  `reward_source` get a `MeaningsTable` (descriptions plus a per-level `HED`
  column), numeric columns get `HedValueVector` templates, and the schema version
  (`HED_SCHEMA_VERSION`, 8.4.0) and definitions live in a `HedLabMetaData`. The
  tall frame's index becomes the required `timestamp` column. No table when there
  are no events.
- **Known limitation:** HED allows one `Onset` per definition per timestamp, so an odor
  *mixture* (several active channels, one row each) fails HED validation
  (`TEMPORAL_TAG_ERROR`); single-odor sites validate. Pinned by a strict xfail in
  `tests/processing/test_events.py`.
- Legacy (`< 0.6.0`) datasets go through the legacy site-table processor and are
  untested for events.
- A source that raises **propagates**; see
  [error-policy.md](../conventions/error-policy.md).

# Legacy variants

`LegacyPositionAndVelocityProcessor` and `LegacySiteTableProcessor` handle
datasets with schema version `< 0.6.0` (different odor-specification format,
block-stream fallback, optional `PatchStateAtReward`, absent
`IsStopped`/velocity). The [session pipeline](session.md) selects them automatically;
licks, sniffing, software events, and events have no legacy variant.
