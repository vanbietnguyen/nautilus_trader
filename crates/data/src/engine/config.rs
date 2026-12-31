// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use std::{collections::HashMap, time::Duration};

use nautilus_model::{
    enums::{BarAggregation, BarIntervalType},
    identifiers::ClientId,
};
use serde::{Deserialize, Serialize};

/// The hours of the day a session bar covers, within one local day.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BarSessionWindow {
    /// The IANA time zone of `open` and `close`.
    pub time_zone: String,
    /// The first instant in the session, from local midnight.
    pub open: Duration,
    /// The first instant after the session, from the same midnight.
    pub close: Duration,
}

/// Configuration for `DataEngine` instances.
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.data", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.data")
)]
#[derive(Clone, Debug, Serialize, Deserialize, bon::Builder)]
#[serde(default, deny_unknown_fields)]
pub struct DataEngineConfig {
    /// If time bar aggregators will build and emit bars with no new market updates.
    #[builder(default = true)]
    pub time_bars_build_with_no_updates: bool,
    /// If time bar aggregators will timestamp `ts_event` on bar close.
    /// If False, then will timestamp on bar open.
    #[builder(default = true)]
    pub time_bars_timestamp_on_close: bool,
    /// If time bar aggregators will skip emitting a bar if the aggregation starts mid-interval.
    #[builder(default)]
    pub time_bars_skip_first_non_full_bar: bool,
    /// Determines the type of interval used for time aggregation.
    /// - `LeftOpen`: start time is excluded and end time is included (default).
    /// - `RightOpen`: start time is included and end time is excluded.
    #[builder(default = BarIntervalType::LeftOpen)]
    pub time_bars_interval_type: BarIntervalType,
    /// The time delay (microseconds) before building and emitting a bar.
    #[builder(default)]
    pub time_bars_build_delay: u64,
    /// A dictionary mapping time bar aggregations to their origin time offsets.
    #[builder(default)]
    pub time_bars_origin_offset: HashMap<BarAggregation, Duration>,
    /// The hours of each session bar aggregation. One without hours here cannot be aggregated.
    #[builder(default)]
    pub time_bars_session_windows: HashMap<BarAggregation, BarSessionWindow>,
    /// The IANA time zone for day and longer bars, defaulting to UTC.
    pub time_bars_time_zone: Option<String>,
    /// Minimum interval in milliseconds between live snapshots of the same forming bar.
    ///
    /// Defaults to `None` (disabled, with no snapshot work). When enabled, live bar handlers
    /// publish on `data.bars.forming.<bar_type>` via `msgbus::publish_bar`, bypassing the cache
    /// and indicators. The interval uses input initialization timestamps. Each newly opened
    /// bar can publish immediately, and `Some(0)` publishes on every applied update that leaves
    /// a forming bar.
    ///
    /// Wildcard `data.bars.*` subscribers such as `SandboxExecutionClient` match this topic.
    /// Enable only on chart or display nodes without a sandbox execution client.
    pub forming_bar_interval_ms: Option<u64>,
    /// Grace for queued ticks before a subscription timer commits a time bar, in milliseconds.
    /// The bar grid is unchanged. A tick in a later interval still closes the bar immediately.
    #[serde(default)]
    pub time_bars_timer_grace_ms: Option<u64>,
    /// If data objects timestamp sequencing will be validated and handled.
    #[builder(default)]
    pub validate_data_sequence: bool,
    /// If order book deltas should be buffered until the `F_LAST` flag is set for a delta.
    #[builder(default)]
    pub buffer_deltas: bool,
    /// If quotes should be emitted on order book updates.
    #[builder(default)]
    pub emit_quotes_from_book: bool,
    /// If quotes should be emitted on order book depth updates.
    #[builder(default)]
    pub emit_quotes_from_book_depths: bool,
    /// If data published through the pipeline path should be suppressed from the cache.
    ///
    /// When `true`, historical replays still publish on pipeline topics but the engine does not
    /// write the data to the cache.
    #[builder(default)]
    pub disable_historical_cache: bool,
    /// The client IDs declared for external stream processing.
    /// The data engine will not attempt to send data commands to these client IDs.
    pub external_clients: Option<Vec<ClientId>>,
    /// If debug mode is active (will provide extra debug logging).
    #[builder(default)]
    pub debug: bool,
}

impl Default for DataEngineConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}
