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

//! Core Databento historical client for both Rust and Python usage.

use std::{fmt::Debug, fs, num::NonZeroU64, path::PathBuf, str::FromStr, sync::Arc};

use ahash::{AHashMap, AHashSet};
use databento::{
    dbn::{
        self,
        decode::{AsyncDbnDecoder, DbnMetadata},
    },
    error::ApiError,
    historical::timeseries::GetRangeParams,
};
use indexmap::IndexMap;
use nautilus_core::{AtomicMap, UnixNanos, consts::NAUTILUS_USER_AGENT, time::AtomicTime};
use nautilus_model::{
    data::{Bar, Data, InstrumentStatus, OrderBookDelta, OrderBookDepth, QuoteTick, TradeTick},
    enums::BarAggregation,
    identifiers::{InstrumentId, Symbol, Venue, futures::FuturesYearDigits},
    instruments::{Instrument, InstrumentAny},
};
use reqwest::{ClientBuilder, Url, redirect::Policy};
use time::{
    OffsetDateTime, PrimitiveDateTime,
    format_description::well_known::{Iso8601, Rfc3339},
};
use tokio::io::AsyncReadExt;

use crate::{
    common::{Credential, get_date_time_range, ohlcv_schema_from_aggregation},
    decode::{
        DatabentoDecodeConfig, MboDeltaBuffer, TsEventSource, decode_imbalance_msg,
        decode_instrument_def_msg, decode_mbo_msg, decode_mbp10_msg, decode_record,
        decode_record_with_config, decode_statistics_msg, decode_status_msg,
        is_supported_stat_type, skip_glbx_outright_without_multiplier,
    },
    symbology::{
        MetadataCache, check_consistent_symbology, decode_nautilus_instrument_id,
        infer_symbology_type, nautilus_symbol, raw_symbol,
    },
    types::{DatabentoImbalance, DatabentoPublisher, DatabentoStatistics, PublisherId},
};

/// The decode config of a range stamped from `ts_event_source`: none for the receive time, so
/// such a range decodes as [`decode_record`] does.
pub(crate) fn ts_event_decode_config(
    ts_event_source: TsEventSource,
) -> Option<DatabentoDecodeConfig> {
    (ts_event_source == TsEventSource::Exchange).then(|| DatabentoDecodeConfig {
        ts_event_source,
        ..DatabentoDecodeConfig::default()
    })
}

/// Decodes one record of a trades range into its trade, if it carries one, as the range does:
/// `ts_init` is the record's `ts_recv`.
///
/// # Errors
///
/// Returns an error if the record fails to decode or decodes to data other than a trade.
pub(crate) fn decode_range_trade(
    record: &dbn::RecordRef,
    instrument_id: InstrumentId,
    price_precision: u8,
    decode_config: Option<&DatabentoDecodeConfig>,
) -> anyhow::Result<Option<TradeTick>> {
    let (data, data2) = decode_record_with_config(
        record,
        instrument_id,
        price_precision,
        None,
        true,
        true,
        decode_config,
    )?;

    match (data, data2) {
        (Some(Data::Trade(trade)), _) | (_, Some(Data::Trade(trade))) => Ok(Some(trade)),
        (Some(_) | None, None) => Ok(None),
        (None, Some(data)) | (Some(data), Some(_)) => {
            anyhow::bail!("Invalid data element not `TradeTick`, was {data:?}")
        }
    }
}

/// Decodes one record of a quotes range into its quote, as the range does: none when its bid or
/// ask price is undefined; `ts_init` is the record's `ts_recv`.
///
/// # Errors
///
/// Returns an error if the record fails to decode or decodes to data other than a quote.
pub(crate) fn decode_range_quote(
    record: &dbn::RecordRef,
    instrument_id: InstrumentId,
    price_precision: u8,
    decode_config: Option<&DatabentoDecodeConfig>,
) -> anyhow::Result<Option<QuoteTick>> {
    let (data, _) = decode_record_with_config(
        record,
        instrument_id,
        price_precision,
        None,
        false, // Don't include trades
        true,
        decode_config,
    )?;

    match data {
        Some(Data::Quote(quote)) => Ok(Some(quote)),
        None => Ok(None),
        _ => anyhow::bail!("Invalid data element not `QuoteTick`, was {data:?}"),
    }
}

/// The available end a range was clamped to, which it excludes; none when it was not clamped.
fn clamped_end(range_end: RangeEnd) -> anyhow::Result<Option<UnixNanos>> {
    range_end
        .clamped
        .then(|| offset_date_time_to_unix_nanos(range_end.end))
        .transpose()
}

/// Where a range with no data yet stops short: the available end the API named, or `start`.
fn unavailable_from(
    available_end: Option<OffsetDateTime>,
    start: UnixNanos,
) -> anyhow::Result<UnixNanos> {
    available_end.map_or(Ok(start), offset_date_time_to_unix_nanos)
}

/// Databento API error case for a range whose `start` is after the dataset's available end.
const DATA_START_AFTER_AVAILABLE_END: &str = "data_start_after_available_end";

/// Databento API error case for a range whose `end` is after the dataset's available end.
const DATA_END_AFTER_AVAILABLE_END: &str = "data_end_after_available_end";

/// Core Databento historical client for fetching historical market data.
///
/// This client provides both synchronous and asynchronous interfaces for fetching
/// various types of historical market data from Databento.
#[derive(Clone)]
pub struct DatabentoHistoricalClient {
    futures_year_digits: FuturesYearDigits,
    share_class_space: bool,
    credential: Credential,
    clock: &'static AtomicTime,
    inner: Arc<databento::HistoricalClient>,
    publisher_venue_map: Arc<IndexMap<PublisherId, Venue>>,
    symbol_venue_map: Arc<AtomicMap<Symbol, Venue>>,
    price_precisions: Arc<AtomicMap<Symbol, u8>>,
    use_exchange_as_venue: bool,
    futures_symbols: Arc<AtomicMap<(PublisherId, u32, time::Date), Symbol>>,
}

/// Parameters for range queries to Databento historical API.
#[derive(Debug)]
pub struct RangeQueryParams {
    pub dataset: String,
    pub symbols: Vec<String>,
    pub start: UnixNanos,
    pub end: Option<UnixNanos>,
    pub limit: Option<u64>,
    pub price_precision: Option<u8>,
}

/// The end a timeseries range was asked through, which Databento excludes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RangeEnd {
    /// The requested end, or the dataset's available end when the request was clamped to it.
    pub end: OffsetDateTime,
    /// Whether the request's end was clamped to the dataset's available end.
    pub clamped: bool,
}

/// What a timeseries range was answered with.
enum RangeAnswer<D> {
    /// The range's records, with the end it was asked through.
    Data(D, RangeEnd),
    /// No data yet within the range; the dataset's available end when the API named one.
    Unavailable(Option<OffsetDateTime>),
}

/// The trade ticks of a range, with where the range really ended.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TradesRange {
    pub trades: Vec<TradeTick>,
    /// The dataset's available end, which it excludes, when the request's end was clamped to it.
    pub available_end: Option<UnixNanos>,
    /// The exchange time of the last trade decoded: its record header's `ts_event`, where the
    /// tick's `ts_event` is the record's `ts_recv`.
    pub last_trade_exchange_ts: Option<UnixNanos>,
    /// When the dataset had no data yet anywhere in the range: its available end, or the
    /// range's start when the API named none.
    pub unavailable_from: Option<UnixNanos>,
}

/// The quote ticks of a range, with where the range really ended (as [`TradesRange`]).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct QuotesRange {
    pub quotes: Vec<QuoteTick>,
    /// The dataset's available end, which it excludes, when the request's end was clamped to it.
    pub available_end: Option<UnixNanos>,
    /// When the dataset had no data yet anywhere in the range: its available end, or the
    /// range's start when the API named none.
    pub unavailable_from: Option<UnixNanos>,
}

/// Result containing dataset date range information.
#[derive(Clone, Debug)]
pub struct DatasetRange {
    pub start: String,
    pub end: String,
}

impl Debug for DatabentoHistoricalClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(DatabentoHistoricalClient))
            .field("credential", &self.credential)
            .finish()
    }
}

impl DatabentoHistoricalClient {
    /// Returns the API key from the stored credential.
    #[must_use]
    pub fn api_key(&self) -> &str {
        self.credential.api_key()
    }

    /// Creates a new [`DatabentoHistoricalClient`] instance.
    ///
    /// # Errors
    ///
    /// Returns an error if client creation or publisher loading fails.
    pub fn new(
        credential: Credential,
        publishers_filepath: PathBuf,
        clock: &'static AtomicTime,
        use_exchange_as_venue: bool,
    ) -> anyhow::Result<Self> {
        Self::build(
            credential,
            publishers_filepath,
            clock,
            use_exchange_as_venue,
            None,
        )
    }

    /// Selects one- or two-digit years for futures instrument IDs.
    #[must_use]
    pub fn with_futures_year_digits(mut self, futures_year_digits: FuturesYearDigits) -> Self {
        self.futures_year_digits = futures_year_digits;
        self
    }

    /// Spells a share class with a space in instrument IDs (`BRK.B` -> `BRK B`).
    #[must_use]
    pub fn with_share_class_space(mut self, share_class_space: bool) -> Self {
        self.share_class_space = share_class_space;
        self
    }

    /// Creates a new [`DatabentoHistoricalClient`] instance with a custom API base URL.
    ///
    /// This is intended for tests, benchmarks, and controlled deployments that route
    /// Databento Historical API requests through a proxy.
    ///
    /// # Errors
    ///
    /// Returns an error if client creation, URL parsing, or publisher loading fails.
    pub fn new_with_base_url(
        credential: Credential,
        publishers_filepath: PathBuf,
        clock: &'static AtomicTime,
        use_exchange_as_venue: bool,
        base_url: &str,
    ) -> anyhow::Result<Self> {
        let base_url = base_url.parse().map_err(|e| {
            anyhow::anyhow!("Failed to parse Databento Historical API base URL: {e}")
        })?;

        Self::build(
            credential,
            publishers_filepath,
            clock,
            use_exchange_as_venue,
            Some(base_url),
        )
    }

    fn build(
        credential: Credential,
        publishers_filepath: PathBuf,
        clock: &'static AtomicTime,
        use_exchange_as_venue: bool,
        base_url: Option<Url>,
    ) -> anyhow::Result<Self> {
        let mut builder = databento::HistoricalClient::builder()
            .user_agent_extension(NAUTILUS_USER_AGENT.into())
            .http_client_builder(ClientBuilder::new().redirect(Policy::custom(|attempt| {
                attempt.error("Databento Historical API redirects are disabled")
            })));

        if let Some(base_url) = base_url {
            builder = builder.base_url(base_url);
        }

        let client = builder
            .key(credential.api_key())
            .map_err(|e| anyhow::anyhow!("Failed to create client builder: {e}"))?
            .build()
            .map_err(|e| anyhow::anyhow!("Failed to build client: {e}"))?;

        let file_content = fs::read_to_string(publishers_filepath)?;
        let publishers_vec: Vec<DatabentoPublisher> = serde_json::from_str(&file_content)?;

        let publisher_venue_map = publishers_vec
            .into_iter()
            .map(|p| (p.publisher_id, Venue::from(p.venue.as_str())))
            .collect::<IndexMap<u16, Venue>>();

        Ok(Self {
            clock,
            futures_year_digits: FuturesYearDigits::default(),
            share_class_space: true,
            inner: Arc::new(client),
            publisher_venue_map: Arc::new(publisher_venue_map),
            symbol_venue_map: Arc::new(AtomicMap::new()),
            price_precisions: Arc::new(AtomicMap::new()),
            credential,
            use_exchange_as_venue,
            futures_symbols: Arc::new(AtomicMap::new()),
        })
    }

    /// Caches a `price_precision` for the given `symbol`.
    ///
    /// When market data is fetched without an explicit `price_precision`, the
    /// client resolves precision per record from this cache. Instruments
    /// returned by [`Self::get_range_instruments`] are inserted automatically.
    pub fn set_price_precision(&self, symbol: Symbol, price_precision: u8) {
        self.price_precisions.insert(symbol, price_precision);
    }

    /// Returns a cached `price_precision` for the given `symbol`.
    #[must_use]
    pub fn price_precision(&self, symbol: Symbol) -> Option<u8> {
        self.price_precisions.load().get(&symbol).copied()
    }

    /// Resolves a price precision for the given `instrument_id`.
    ///
    /// Resolution order:
    /// 1. The explicit `price_precision` argument (if `Some`).
    /// 2. The cached precision for the instrument's symbol.
    ///
    /// # Errors
    ///
    /// Returns an error if no precision is available.
    fn resolve_price_precision(
        &self,
        instrument_id: &InstrumentId,
        price_precision: Option<u8>,
    ) -> anyhow::Result<u8> {
        if let Some(precision) = price_precision {
            return Ok(precision);
        }

        let precisions = self.price_precisions.load();
        precisions
            .get(&instrument_id.symbol)
            .copied()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Could not resolve `price_precision` for {instrument_id}: \
                     pass `price_precision` explicitly, call `set_price_precision`, \
                     or fetch the instrument definitions first via `get_range_instruments`"
                )
            })
    }

    fn resolve_cached_price_precision(
        &self,
        instrument_id: &InstrumentId,
        price_precision: Option<u8>,
        precision_cache: &mut AHashMap<InstrumentId, u8>,
    ) -> anyhow::Result<u8> {
        if let Some(precision) = price_precision {
            return Ok(precision);
        }

        if let Some(precision) = precision_cache.get(instrument_id) {
            return Ok(*precision);
        }

        let precision = self.resolve_price_precision(instrument_id, None)?;
        precision_cache.insert(*instrument_id, precision);
        Ok(precision)
    }

    /// Gets the date range for a specific dataset.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request fails.
    pub async fn get_dataset_range(&self, dataset: &str) -> anyhow::Result<DatasetRange> {
        let mut client = (*self.inner).clone();
        let response = client
            .metadata()
            .get_dataset_range(dataset)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to get dataset range: {e}"))?;

        Ok(DatasetRange {
            start: response.start.to_string(),
            end: response.end.to_string(),
        })
    }

    /// Requests a timeseries range, clamping its end to the data the dataset has available.
    ///
    /// Databento Historical lags real time, so a request ending at the current time can be
    /// rejected with `data_end_after_available_end`. Such a request is retried once with its
    /// end clamped to the available end, taken from the error payload or, when the payload
    /// lacks it, from the dataset range. Returns the decoder with the end it was asked through,
    /// or `None` when the dataset has no data yet within the requested range.
    async fn get_range_clamped(
        &self,
        range_params: GetRangeParams,
    ) -> anyhow::Result<Option<(AsyncDbnDecoder<impl AsyncReadExt + Unpin>, RangeEnd)>> {
        Ok(match self.get_range_answer(range_params).await? {
            RangeAnswer::Data(decoder, end) => Some((decoder, end)),
            RangeAnswer::Unavailable(_) => None,
        })
    }

    /// Requests a timeseries range as [`Self::get_range_clamped`] does, saying, when the dataset
    /// has no data yet within the range, the available end it named: the
    /// `data_start_after_available_end` error's payload `available_end` (no other request is
    /// made for it), or the available end found for a range wholly at or after it.
    async fn get_range_answer(
        &self,
        mut range_params: GetRangeParams,
    ) -> anyhow::Result<RangeAnswer<AsyncDbnDecoder<impl AsyncReadExt + Unpin>>> {
        let mut client = (*self.inner).clone();
        let api_err = match client.timeseries().get_range(&range_params).await {
            Ok(decoder) => {
                let end = RangeEnd {
                    end: range_params.date_time_range.end,
                    clamped: false,
                };
                return Ok(RangeAnswer::Data(decoder, end));
            }
            Err(databento::Error::Api(api_err)) => api_err,
            Err(e) => anyhow::bail!("Failed to get range: {e}"),
        };

        match api_err.case.as_deref() {
            Some(DATA_START_AFTER_AVAILABLE_END) => {
                log::info!(
                    "No {} {} data available yet from {}: {}",
                    range_params.dataset,
                    range_params.schema,
                    range_params.date_time_range.start,
                    api_err.message,
                );
                return Ok(RangeAnswer::Unavailable(payload_available_end(&api_err)));
            }
            Some(DATA_END_AFTER_AVAILABLE_END) => {}
            _ => anyhow::bail!("Failed to get range: {}", databento::Error::Api(api_err)),
        }

        let Some(available_end) = available_end(&mut client, &range_params, &api_err).await else {
            anyhow::bail!("Failed to get range: {}", databento::Error::Api(api_err));
        };
        let requested = &range_params.date_time_range;

        if available_end <= requested.start {
            log::info!(
                "No {} {} data available yet from {}: available end is {available_end}",
                range_params.dataset,
                range_params.schema,
                requested.start,
            );
            return Ok(RangeAnswer::Unavailable(Some(available_end)));
        }

        if available_end >= requested.end {
            anyhow::bail!("Failed to get range: {}", databento::Error::Api(api_err));
        }

        log::info!(
            "Clamping {} {} request end from {} to available end {available_end}",
            range_params.dataset,
            range_params.schema,
            requested.end,
        );
        range_params.date_time_range.end = available_end;

        let end = RangeEnd {
            end: available_end,
            clamped: true,
        };

        client
            .timeseries()
            .get_range(&range_params)
            .await
            .map(|decoder| RangeAnswer::Data(decoder, end))
            .map_err(|e| {
                anyhow::anyhow!("Failed to get range after clamping end to {available_end}: {e}")
            })
    }

    /// Fetches instrument definitions for the given parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_instruments(
        &self,
        params: RangeQueryParams,
    ) -> anyhow::Result<Vec<InstrumentAny>> {
        let (raw_symbols, requested_symbols) = self.prepare_symbols(&params);
        let symbols: Vec<&str> = raw_symbols.iter().map(String::as_str).collect();
        check_consistent_symbology(&symbols)?;

        let first_symbol = params
            .symbols
            .first()
            .ok_or_else(|| anyhow::anyhow!("No symbols provided"))?;
        let stype_in = infer_symbology_type(first_symbol);
        let end = params.end.unwrap_or_else(|| self.clock.get_time_ns());
        let time_range = get_date_time_range(params.start, end)?;

        let range_params = GetRangeParams::builder()
            .dataset(params.dataset)
            .date_time_range(time_range)
            .symbols(symbols)
            .stype_in(stype_in)
            .schema(dbn::Schema::Definition)
            .maybe_limit(params.limit.and_then(NonZeroU64::new))
            .build();

        let Some((mut decoder, _)) = self.get_range_clamped(range_params).await? else {
            return Ok(Vec::new());
        };

        let metadata = decoder.metadata().clone();
        let mut metadata_cache = MetadataCache::new(metadata);
        let mut instruments = Vec::new();
        let mut futures_symbols = Vec::new();

        while let Some((record, msg)) =
            next_record::<_, dbn::InstrumentDefMsg>(&mut decoder).await?
        {
            if skip_glbx_outright_without_multiplier(msg) {
                continue;
            }

            let sym_map = self.symbol_venue_map.load();
            let mut instrument_id = decode_nautilus_instrument_id(
                &record,
                &mut metadata_cache,
                &self.publisher_venue_map,
                &sym_map,
                self.futures_year_digits,
                self.share_class_space,
                &self.futures_symbols.load(),
                Some(&requested_symbols),
            )?;

            if self.use_exchange_as_venue && instrument_id.venue == Venue::GLBX() {
                let exchange = msg
                    .exchange()
                    .map_err(|e| anyhow::anyhow!("Missing exchange in record: {e}"))?;
                let venue = Venue::from_code(exchange)
                    .map_err(|e| anyhow::anyhow!("Venue not found for exchange {exchange}: {e}"))?;
                instrument_id.venue = venue;
            }

            match decode_instrument_def_msg(msg, instrument_id, None, None) {
                Ok(Some(instrument)) => {
                    if nautilus_symbol(instrument.raw_symbol().as_str(), self.share_class_space)
                        != instrument.id().symbol
                    {
                        let date = time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(
                            msg.ts_recv,
                        ))?
                        .date();
                        futures_symbols.push((
                            (msg.hd.publisher_id, msg.hd.instrument_id, date),
                            instrument.id().symbol,
                        ));
                    }

                    instruments.push(instrument);
                }
                Ok(None) => {}
                Err(e) => anyhow::bail!("Failed to decode instrument {instrument_id}: {e}"),
            }
        }

        if !futures_symbols.is_empty() {
            self.futures_symbols
                .rcu(|symbols| symbols.extend(futures_symbols.iter().copied()));
        }

        self.cache_price_precisions(&instruments);

        Ok(instruments)
    }

    fn cache_price_precisions(&self, instruments: &[InstrumentAny]) {
        if instruments.is_empty() {
            return;
        }

        self.price_precisions.rcu(|precisions| {
            for instrument in instruments {
                precisions.insert(instrument.id().symbol, instrument.price_precision());
            }
        });
    }

    /// Fetches quote ticks for the given parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_quotes(
        &self,
        params: RangeQueryParams,
        schema: Option<String>,
    ) -> anyhow::Result<Vec<QuoteTick>> {
        self.get_range_quotes_stamped(params, schema, TsEventSource::Receive)
            .await
    }

    /// Fetches quote ticks for the given parameters as [`Self::get_range_quotes`] does, each
    /// stamped as `ts_event_source` says: with [`TsEventSource::Exchange`] a quote's `ts_event` is
    /// its record header's `ts_event` (the exchange's time) instead of `ts_recv`. Only `ts_event`
    /// changes: `ts_init` stays the record's `ts_recv`.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_quotes_stamped(
        &self,
        params: RangeQueryParams,
        schema: Option<String>,
        ts_event_source: TsEventSource,
    ) -> anyhow::Result<Vec<QuoteTick>> {
        Ok(self
            .get_range_quotes_range_stamped(params, schema, ts_event_source)
            .await?
            .quotes)
    }

    /// Fetches quote ticks for the given parameters as [`Self::get_range_quotes_stamped`] does,
    /// with where the range really ended: the dataset's available end when the request's end
    /// was clamped to it (see [`Self::get_range_clamped`]), or, when the dataset had no data yet
    /// anywhere in the range, that end or the range's start.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_quotes_range_stamped(
        &self,
        params: RangeQueryParams,
        schema: Option<String>,
        ts_event_source: TsEventSource,
    ) -> anyhow::Result<QuotesRange> {
        let decode_config = ts_event_decode_config(ts_event_source);
        let (raw_symbols, requested_symbols) = self.prepare_symbols(&params);
        let symbols: Vec<&str> = raw_symbols.iter().map(String::as_str).collect();
        check_consistent_symbology(&symbols)?;

        let first_symbol = params
            .symbols
            .first()
            .ok_or_else(|| anyhow::anyhow!("No symbols provided"))?;
        let stype_in = infer_symbology_type(first_symbol);
        let end = params.end.unwrap_or_else(|| self.clock.get_time_ns());
        let time_range = get_date_time_range(params.start, end)?;
        let schema = schema.unwrap_or_else(|| "mbp-1".to_string());
        let dbn_schema = dbn::Schema::from_str(&schema)?;

        match dbn_schema {
            dbn::Schema::Mbp1
            | dbn::Schema::Tbbo
            | dbn::Schema::Bbo1S
            | dbn::Schema::Bbo1M
            | dbn::Schema::Cmbp1
            | dbn::Schema::Tcbbo
            | dbn::Schema::Cbbo1S
            | dbn::Schema::Cbbo1M => (),
            _ => anyhow::bail!(
                "Invalid schema. Must be one of: mbp-1, tbbo, bbo-1s, bbo-1m, cmbp-1, tcbbo, cbbo-1s, cbbo-1m"
            ),
        }

        let range_params = GetRangeParams::builder()
            .dataset(params.dataset)
            .date_time_range(time_range)
            .symbols(symbols)
            .stype_in(stype_in)
            .schema(dbn_schema)
            .maybe_limit(params.limit.and_then(NonZeroU64::new))
            .build();

        let price_precision_arg = params.price_precision;

        let (mut decoder, range_end) = match self.get_range_answer(range_params).await? {
            RangeAnswer::Data(decoder, range_end) => (decoder, range_end),
            RangeAnswer::Unavailable(available_end) => {
                return Ok(QuotesRange {
                    unavailable_from: Some(unavailable_from(available_end, params.start)?),
                    ..QuotesRange::default()
                });
            }
        };

        let metadata = decoder.metadata().clone();
        let mut metadata_cache = MetadataCache::new(metadata);
        let mut precision_cache = AHashMap::new();
        let mut result: Vec<QuoteTick> = Vec::new();

        let mut process_record = |record: dbn::RecordRef| -> anyhow::Result<()> {
            let instrument_id =
                self.instrument_id(&record, &mut metadata_cache, &requested_symbols)?;
            let price_precision = self.resolve_cached_price_precision(
                &instrument_id,
                price_precision_arg,
                &mut precision_cache,
            )?;

            // Skip records with undefined bid/ask prices
            if let Some(quote) = decode_range_quote(
                &record,
                instrument_id,
                price_precision,
                decode_config.as_ref(),
            )? {
                result.push(quote);
            }
            Ok(())
        };

        match dbn_schema {
            dbn::Schema::Mbp1 => {
                while let Some((record, _)) = next_record::<_, dbn::Mbp1Msg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            dbn::Schema::Tbbo => {
                while let Some((record, _)) = next_record::<_, dbn::TbboMsg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            dbn::Schema::Cmbp1 => {
                while let Some((record, _)) = next_record::<_, dbn::Cmbp1Msg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            dbn::Schema::Tcbbo => {
                while let Some((record, _)) = next_record::<_, dbn::TcbboMsg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            dbn::Schema::Bbo1M => {
                while let Some((record, _)) = next_record::<_, dbn::Bbo1MMsg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            dbn::Schema::Bbo1S => {
                while let Some((record, _)) = next_record::<_, dbn::Bbo1SMsg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            dbn::Schema::Cbbo1S | dbn::Schema::Cbbo1M => {
                while let Some((record, _)) = next_record::<_, dbn::CbboMsg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            _ => anyhow::bail!("Invalid schema {dbn_schema}"),
        }

        Ok(QuotesRange {
            quotes: result,
            available_end: clamped_end(range_end)?,
            unavailable_from: None,
        })
    }

    /// Fetches order book depth snapshots for the given parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_order_book_depth(
        &self,
        params: RangeQueryParams,
        depth: Option<usize>,
    ) -> anyhow::Result<Vec<OrderBookDepth>> {
        let (raw_symbols, requested_symbols) = self.prepare_symbols(&params);
        let symbols: Vec<&str> = raw_symbols.iter().map(String::as_str).collect();
        check_consistent_symbology(&symbols)?;

        let first_symbol = params
            .symbols
            .first()
            .ok_or_else(|| anyhow::anyhow!("No symbols provided"))?;
        let stype_in = infer_symbology_type(first_symbol);
        let end = params.end.unwrap_or_else(|| self.clock.get_time_ns());
        let time_range = get_date_time_range(params.start, end)?;

        // For now, only support MBP_10 schema for depth 10
        let _depth = depth.unwrap_or(10);
        if _depth != 10 {
            anyhow::bail!("Only depth=10 is currently supported for order book depths");
        }

        let range_params = GetRangeParams::builder()
            .dataset(params.dataset)
            .date_time_range(time_range)
            .symbols(symbols)
            .stype_in(stype_in)
            .schema(dbn::Schema::Mbp10)
            .maybe_limit(params.limit.and_then(NonZeroU64::new))
            .build();

        let price_precision_arg = params.price_precision;

        let Some((mut decoder, _)) = self.get_range_clamped(range_params).await? else {
            return Ok(Vec::new());
        };

        let metadata = decoder.metadata().clone();
        let mut metadata_cache = MetadataCache::new(metadata);
        let mut precision_cache = AHashMap::new();
        let mut result: Vec<OrderBookDepth> = Vec::new();

        let mut process_record = |record: dbn::RecordRef| -> anyhow::Result<()> {
            let instrument_id =
                self.instrument_id(&record, &mut metadata_cache, &requested_symbols)?;
            let price_precision = self.resolve_cached_price_precision(
                &instrument_id,
                price_precision_arg,
                &mut precision_cache,
            )?;

            if let Some(msg) = record.get::<dbn::Mbp10Msg>() {
                let depth = decode_mbp10_msg(msg, instrument_id, price_precision, None)?;
                result.push(depth);
            }

            Ok(())
        };

        while let Some((record, _)) = next_record::<_, dbn::Mbp10Msg>(&mut decoder).await? {
            process_record(record)?;
        }

        Ok(result)
    }

    /// Fetches order book deltas for the given parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_order_book_deltas(
        &self,
        params: RangeQueryParams,
    ) -> anyhow::Result<Vec<OrderBookDelta>> {
        let (raw_symbols, requested_symbols) = self.prepare_symbols(&params);
        let symbols: Vec<&str> = raw_symbols.iter().map(String::as_str).collect();
        check_consistent_symbology(&symbols)?;

        let first_symbol = params
            .symbols
            .first()
            .ok_or_else(|| anyhow::anyhow!("No symbols provided"))?;
        let stype_in = infer_symbology_type(first_symbol);
        let end = params.end.unwrap_or_else(|| self.clock.get_time_ns());
        let time_range = get_date_time_range(params.start, end)?;

        let range_params = GetRangeParams::builder()
            .dataset(params.dataset)
            .date_time_range(time_range)
            .symbols(symbols)
            .stype_in(stype_in)
            .schema(dbn::Schema::Mbo)
            .maybe_limit(params.limit.and_then(NonZeroU64::new))
            .build();

        let price_precision_arg = params.price_precision;

        let Some((mut decoder, _)) = self.get_range_clamped(range_params).await? else {
            return Ok(Vec::new());
        };

        let metadata = decoder.metadata().clone();
        let mut metadata_cache = MetadataCache::new(metadata);
        let mut precision_cache = AHashMap::new();
        let mut result: Vec<OrderBookDelta> = Vec::new();
        let mut delta_buffer = MboDeltaBuffer::default();

        let mut process_record = |record: dbn::RecordRef| -> anyhow::Result<()> {
            let instrument_id =
                self.instrument_id(&record, &mut metadata_cache, &requested_symbols)?;
            let price_precision = self.resolve_cached_price_precision(
                &instrument_id,
                price_precision_arg,
                &mut precision_cache,
            )?;

            if let Some(msg) = record.get::<dbn::MboMsg>() {
                let (delta, _trade) =
                    decode_mbo_msg(msg, instrument_id, price_precision, None, false)?;
                delta_buffer.push(msg, instrument_id, delta);
                while let Some(delta) = delta_buffer.pop_ready() {
                    result.push(delta);
                }
            }

            Ok(())
        };

        while let Some((record, _)) = next_record::<_, dbn::MboMsg>(&mut decoder).await? {
            process_record(record)?;
        }

        delta_buffer.finish();
        while let Some(delta) = delta_buffer.pop_ready() {
            result.push(delta);
        }

        Ok(result)
    }

    /// Fetches trade ticks for the given parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_trades(
        &self,
        params: RangeQueryParams,
        schema: Option<String>,
    ) -> anyhow::Result<Vec<TradeTick>> {
        Ok(self.get_range_trades_range(params, schema).await?.trades)
    }

    /// Fetches trade ticks for the given parameters, with where the range really ended: the
    /// dataset's available end when the request's end was clamped to it (see
    /// [`Self::get_range_clamped`]), and the exchange time of the last trade decoded.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_trades_range(
        &self,
        params: RangeQueryParams,
        schema: Option<String>,
    ) -> anyhow::Result<TradesRange> {
        self.get_range_trades_range_stamped(params, schema, TsEventSource::Receive)
            .await
    }

    /// Fetches trade ticks for the given parameters as [`Self::get_range_trades_range`] does,
    /// each stamped as `ts_event_source` says: with [`TsEventSource::Exchange`] a trade's
    /// `ts_event` is its record header's `ts_event` (the exchange's time) instead of `ts_recv`.
    /// Only `ts_event` changes: `ts_init` stays the record's `ts_recv`.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_trades_range_stamped(
        &self,
        params: RangeQueryParams,
        schema: Option<String>,
        ts_event_source: TsEventSource,
    ) -> anyhow::Result<TradesRange> {
        let decode_config = ts_event_decode_config(ts_event_source);
        let (raw_symbols, requested_symbols) = self.prepare_symbols(&params);
        let symbols: Vec<&str> = raw_symbols.iter().map(String::as_str).collect();
        check_consistent_symbology(&symbols)?;

        let first_symbol = params
            .symbols
            .first()
            .ok_or_else(|| anyhow::anyhow!("No symbols provided"))?;
        let stype_in = infer_symbology_type(first_symbol);
        let end = params.end.unwrap_or_else(|| self.clock.get_time_ns());
        let time_range = get_date_time_range(params.start, end)?;
        let schema = schema.unwrap_or_else(|| "trades".to_string());
        let dbn_schema = dbn::Schema::from_str(&schema)?;

        match dbn_schema {
            dbn::Schema::Trades
            | dbn::Schema::Tbbo
            | dbn::Schema::Tcbbo
            | dbn::Schema::Mbp1
            | dbn::Schema::Cmbp1 => (),
            _ => {
                anyhow::bail!("Invalid schema. Must be one of: trades, tbbo, tcbbo, mbp-1, cmbp-1")
            }
        }

        let range_params = GetRangeParams::builder()
            .dataset(params.dataset)
            .date_time_range(time_range)
            .symbols(symbols)
            .stype_in(stype_in)
            .schema(dbn_schema)
            .maybe_limit(params.limit.and_then(NonZeroU64::new))
            .build();

        let price_precision_arg = params.price_precision;

        let (mut decoder, range_end) = match self.get_range_answer(range_params).await? {
            RangeAnswer::Data(decoder, range_end) => (decoder, range_end),
            RangeAnswer::Unavailable(available_end) => {
                return Ok(TradesRange {
                    unavailable_from: Some(unavailable_from(available_end, params.start)?),
                    ..TradesRange::default()
                });
            }
        };

        let metadata = decoder.metadata().clone();
        let mut metadata_cache = MetadataCache::new(metadata);
        let mut precision_cache = AHashMap::new();
        let mut result: Vec<TradeTick> = Vec::new();
        let mut last_trade_exchange_ts = None;

        let mut process_record = |record: dbn::RecordRef| -> anyhow::Result<()> {
            let instrument_id =
                self.instrument_id(&record, &mut metadata_cache, &requested_symbols)?;
            let price_precision = self.resolve_cached_price_precision(
                &instrument_id,
                price_precision_arg,
                &mut precision_cache,
            )?;

            if let Some(trade) = decode_range_trade(
                &record,
                instrument_id,
                price_precision,
                decode_config.as_ref(),
            )? {
                result.push(trade);
                last_trade_exchange_ts = Some(UnixNanos::from(record.header().ts_event));
            }
            Ok(())
        };

        match dbn_schema {
            dbn::Schema::Trades => {
                while let Some((record, _)) = next_record::<_, dbn::TradeMsg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            dbn::Schema::Mbp1 => {
                while let Some((record, _)) = next_record::<_, dbn::Mbp1Msg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            dbn::Schema::Tbbo => {
                while let Some((record, _)) = next_record::<_, dbn::TbboMsg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            dbn::Schema::Cmbp1 => {
                while let Some((record, _)) = next_record::<_, dbn::Cmbp1Msg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            dbn::Schema::Tcbbo => {
                while let Some((record, _)) = next_record::<_, dbn::TcbboMsg>(&mut decoder).await? {
                    process_record(record)?;
                }
            }
            _ => anyhow::bail!("Invalid schema {dbn_schema}"),
        }

        Ok(TradesRange {
            trades: result,
            available_end: clamped_end(range_end)?,
            last_trade_exchange_ts,
            unavailable_from: None,
        })
    }

    /// Fetches bars for the given parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_bars(
        &self,
        params: RangeQueryParams,
        aggregation: BarAggregation,
        timestamp_on_close: bool,
    ) -> anyhow::Result<Vec<Bar>> {
        let (raw_symbols, requested_symbols) = self.prepare_symbols(&params);
        let symbols: Vec<&str> = raw_symbols.iter().map(String::as_str).collect();
        check_consistent_symbology(&symbols)?;

        let first_symbol = params
            .symbols
            .first()
            .ok_or_else(|| anyhow::anyhow!("No symbols provided"))?;
        let stype_in = infer_symbology_type(first_symbol);
        let schema = ohlcv_schema_from_aggregation(aggregation)?;

        let end = params.end.unwrap_or_else(|| self.clock.get_time_ns());
        let time_range = get_date_time_range(params.start, end)?;

        let range_params = GetRangeParams::builder()
            .dataset(params.dataset)
            .date_time_range(time_range)
            .symbols(symbols)
            .stype_in(stype_in)
            .schema(schema)
            .maybe_limit(params.limit.and_then(NonZeroU64::new))
            .build();

        let price_precision_arg = params.price_precision;

        let Some((mut decoder, _)) = self.get_range_clamped(range_params).await? else {
            return Ok(Vec::new());
        };

        let metadata = decoder.metadata().clone();
        let mut metadata_cache = MetadataCache::new(metadata);
        let mut precision_cache = AHashMap::new();
        let mut result: Vec<Bar> = Vec::new();

        while let Some((record, _)) = next_record::<_, dbn::OhlcvMsg>(&mut decoder).await? {
            let instrument_id =
                self.instrument_id(&record, &mut metadata_cache, &requested_symbols)?;
            let price_precision = self.resolve_cached_price_precision(
                &instrument_id,
                price_precision_arg,
                &mut precision_cache,
            )?;

            let (data, _) = decode_record(
                &record,
                instrument_id,
                price_precision,
                None,
                false, // Not applicable
                timestamp_on_close,
            )?;

            match data {
                Some(Data::Bar(bar)) => {
                    result.push(bar);
                }
                _ => anyhow::bail!("Invalid data element not `Bar`, was {data:?}"),
            }
        }

        Ok(result)
    }

    /// Fetches imbalance data for the given parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_imbalance(
        &self,
        params: RangeQueryParams,
    ) -> anyhow::Result<Vec<DatabentoImbalance>> {
        let (raw_symbols, requested_symbols) = self.prepare_symbols(&params);
        let symbols: Vec<&str> = raw_symbols.iter().map(String::as_str).collect();
        check_consistent_symbology(&symbols)?;

        let first_symbol = params
            .symbols
            .first()
            .ok_or_else(|| anyhow::anyhow!("No symbols provided"))?;
        let stype_in = infer_symbology_type(first_symbol);
        let end = params.end.unwrap_or_else(|| self.clock.get_time_ns());
        let time_range = get_date_time_range(params.start, end)?;

        let range_params = GetRangeParams::builder()
            .dataset(params.dataset)
            .date_time_range(time_range)
            .symbols(symbols)
            .stype_in(stype_in)
            .schema(dbn::Schema::Imbalance)
            .maybe_limit(params.limit.and_then(NonZeroU64::new))
            .build();

        let price_precision_arg = params.price_precision;

        let Some((mut decoder, _)) = self.get_range_clamped(range_params).await? else {
            return Ok(Vec::new());
        };

        let metadata = decoder.metadata().clone();
        let mut metadata_cache = MetadataCache::new(metadata);
        let mut precision_cache = AHashMap::new();
        let mut result: Vec<DatabentoImbalance> = Vec::new();

        while let Some((record, msg)) = next_record::<_, dbn::ImbalanceMsg>(&mut decoder).await? {
            let instrument_id =
                self.instrument_id(&record, &mut metadata_cache, &requested_symbols)?;
            let price_precision = self.resolve_cached_price_precision(
                &instrument_id,
                price_precision_arg,
                &mut precision_cache,
            )?;

            let imbalance = decode_imbalance_msg(msg, instrument_id, price_precision, None)?;
            result.push(imbalance);
        }

        Ok(result)
    }

    /// Fetches statistics data for the given parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_statistics(
        &self,
        params: RangeQueryParams,
    ) -> anyhow::Result<Vec<DatabentoStatistics>> {
        let (raw_symbols, requested_symbols) = self.prepare_symbols(&params);
        let symbols: Vec<&str> = raw_symbols.iter().map(String::as_str).collect();
        check_consistent_symbology(&symbols)?;

        let first_symbol = params
            .symbols
            .first()
            .ok_or_else(|| anyhow::anyhow!("No symbols provided"))?;
        let stype_in = infer_symbology_type(first_symbol);
        let end = params.end.unwrap_or_else(|| self.clock.get_time_ns());
        let time_range = get_date_time_range(params.start, end)?;

        let range_params = GetRangeParams::builder()
            .dataset(params.dataset)
            .date_time_range(time_range)
            .symbols(symbols)
            .stype_in(stype_in)
            .schema(dbn::Schema::Statistics)
            .maybe_limit(params.limit.and_then(NonZeroU64::new))
            .build();

        let price_precision_arg = params.price_precision;

        let Some((mut decoder, _)) = self.get_range_clamped(range_params).await? else {
            return Ok(Vec::new());
        };

        let metadata = decoder.metadata().clone();
        let mut metadata_cache = MetadataCache::new(metadata);
        let mut precision_cache = AHashMap::new();
        let mut result: Vec<DatabentoStatistics> = Vec::new();

        while let Some((record, msg)) = next_record::<_, dbn::StatMsg>(&mut decoder).await? {
            // Precheck before precision resolution so unmodeled types skip cleanly
            if !is_supported_stat_type(msg.stat_type) {
                log::warn!("Skipping unsupported `stat_type` {}", msg.stat_type);
                continue;
            }

            let instrument_id =
                self.instrument_id(&record, &mut metadata_cache, &requested_symbols)?;
            let price_precision = self.resolve_cached_price_precision(
                &instrument_id,
                price_precision_arg,
                &mut precision_cache,
            )?;

            if let Some(statistics) =
                decode_statistics_msg(msg, instrument_id, price_precision, None)?
            {
                result.push(statistics);
            }
        }

        Ok(result)
    }

    /// Fetches status data for the given parameters.
    ///
    /// # Errors
    ///
    /// Returns an error if the API request or data processing fails.
    pub async fn get_range_status(
        &self,
        params: RangeQueryParams,
    ) -> anyhow::Result<Vec<InstrumentStatus>> {
        let (raw_symbols, requested_symbols) = self.prepare_symbols(&params);
        let symbols: Vec<&str> = raw_symbols.iter().map(String::as_str).collect();
        check_consistent_symbology(&symbols)?;

        let first_symbol = params
            .symbols
            .first()
            .ok_or_else(|| anyhow::anyhow!("No symbols provided"))?;
        let stype_in = infer_symbology_type(first_symbol);
        let end = params.end.unwrap_or_else(|| self.clock.get_time_ns());
        let time_range = get_date_time_range(params.start, end)?;

        let range_params = GetRangeParams::builder()
            .dataset(params.dataset)
            .date_time_range(time_range)
            .symbols(symbols)
            .stype_in(stype_in)
            .schema(dbn::Schema::Status)
            .maybe_limit(params.limit.and_then(NonZeroU64::new))
            .build();

        let Some((mut decoder, _)) = self.get_range_clamped(range_params).await? else {
            return Ok(Vec::new());
        };

        let metadata = decoder.metadata().clone();
        let mut metadata_cache = MetadataCache::new(metadata);
        let mut result: Vec<InstrumentStatus> = Vec::new();

        while let Some((record, msg)) = next_record::<_, dbn::StatusMsg>(&mut decoder).await? {
            let instrument_id =
                self.instrument_id(&record, &mut metadata_cache, &requested_symbols)?;

            let status = decode_status_msg(msg, instrument_id, None)?;
            result.push(status);
        }

        Ok(result)
    }

    fn instrument_id(
        &self,
        record: &dbn::RecordRef,
        metadata: &mut MetadataCache,
        requested_symbols: &AHashSet<Symbol>,
    ) -> anyhow::Result<InstrumentId> {
        decode_nautilus_instrument_id(
            record,
            metadata,
            &self.publisher_venue_map,
            &self.symbol_venue_map.load(),
            self.futures_year_digits,
            self.share_class_space,
            &self.futures_symbols.load(),
            Some(requested_symbols),
        )
    }

    fn prepare_symbols(&self, params: &RangeQueryParams) -> (Vec<String>, AHashSet<Symbol>) {
        let mut requested_symbols = AHashSet::new();

        let raw_symbols = params
            .symbols
            .iter()
            .map(|symbol| {
                let raw = raw_symbol(
                    symbol,
                    &params.dataset,
                    self.futures_year_digits,
                    self.share_class_space,
                );

                if raw != *symbol {
                    requested_symbols.insert(Symbol::from(symbol.as_str()));
                }

                raw
            })
            .collect();

        (raw_symbols, requested_symbols)
    }

    /// Prepares symbols from instrument IDs.
    pub fn prepare_symbols_from_instrument_ids(
        &self,
        instrument_ids: &[InstrumentId],
    ) -> Vec<String> {
        self.symbol_venue_map.rcu(|m| {
            for id in instrument_ids {
                m.entry(id.symbol).or_insert(id.venue);
            }
        });

        instrument_ids
            .iter()
            .map(|id| id.symbol.to_string())
            .collect()
    }
}

// Returns the decoder's own record reference, which keeps the `ts_out` suffix that a typed record
// omits, with its typed view.
async fn next_record<'a, R, T>(
    decoder: &'a mut AsyncDbnDecoder<R>,
) -> dbn::Result<Option<(dbn::RecordRef<'a>, &'a T)>>
where
    R: AsyncReadExt + Unpin,
    T: dbn::v3::HasRType + 'a,
{
    let Some(record) = decoder.decode_record_ref().await? else {
        return Ok(None);
    };
    let msg = record.try_get::<T>()?;

    Ok(Some((record, msg)))
}

/// Resolves the available end of the dataset that rejected `range_params`.
///
/// Prefers the `available_end` from the error payload and falls back to the schema's end
/// (or the dataset's end) from the dataset range.
async fn available_end(
    client: &mut databento::HistoricalClient,
    range_params: &GetRangeParams,
    api_err: &ApiError,
) -> Option<OffsetDateTime> {
    if let Some(end) = payload_available_end(api_err) {
        return Some(end);
    }

    match client
        .metadata()
        .get_dataset_range(&range_params.dataset)
        .await
    {
        Ok(dataset_range) => Some(
            dataset_range
                .range_by_schema
                .get(&range_params.schema)
                .map_or(dataset_range.end, |range| range.end),
        ),
        Err(e) => {
            log::warn!(
                "Failed to get dataset range for {}: {e}",
                range_params.dataset
            );
            None
        }
    }
}

/// The `available_end` of a Databento API error's payload, when it names one.
fn payload_available_end(api_err: &ApiError) -> Option<OffsetDateTime> {
    api_err
        .payload
        .as_deref()
        .and_then(|payload| payload.get("available_end"))
        .and_then(serde_json::Value::as_str)
        .and_then(parse_available_end)
}

fn offset_date_time_to_unix_nanos(value: OffsetDateTime) -> anyhow::Result<UnixNanos> {
    Ok(UnixNanos::from(u64::try_from(
        value.unix_timestamp_nanos(),
    )?))
}

/// Parses an `available_end` timestamp from a Databento API error payload.
///
/// Accepts RFC 3339 and ISO 8601 timestamps, including Databento's space-separated form
/// (`2026-11-25 10:00:00+00:00`). A timestamp without an offset is taken as UTC.
fn parse_available_end(value: &str) -> Option<OffsetDateTime> {
    let normalized = value.trim().replacen(' ', "T", 1);

    OffsetDateTime::parse(&normalized, &Rfc3339)
        .or_else(|_| OffsetDateTime::parse(&normalized, &Iso8601::DEFAULT))
        .or_else(|_| {
            PrimitiveDateTime::parse(&normalized, &Iso8601::DEFAULT).map(|dt| dt.assume_utc())
        })
        .ok()
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        ffi::c_char, io::ErrorKind, net::TcpListener as StdTcpListener, process::Command,
        time::Duration,
    };

    use databento::dbn::{
        MappingInterval, SymbolMapping,
        decode::DecodeRecord,
        encode::{DbnEncodable, EncodeRecord},
    };
    use nautilus_core::time::get_atomic_clock_realtime;
    use nautilus_model::types::{Price, Quantity};
    use rstest::{fixture, rstest};
    use time::macros::{date, datetime};
    use tokio::{
        io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;

    const REDIRECT_TEST_ORIGIN: &str = "NAUTILUS_TEST_DATABENTO_HISTORICAL_ORIGIN";

    fn test_api_key() -> String {
        "test-000000000000000000000000000".to_string()
    }

    fn publishers_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("publishers.json")
    }

    fn mbo_record(action: c_char, flags: u8, sequence: u32) -> dbn::MboMsg {
        let ts_event = 1_609_160_400_000_000_000;
        dbn::MboMsg {
            hd: dbn::RecordHeader::new::<dbn::MboMsg>(dbn::rtype::MBO, 1, 1, ts_event),
            order_id: u64::from(sequence),
            price: 4_800_250_000_000,
            size: 2,
            flags: dbn::FlagSet::new(flags),
            channel_id: 1,
            action,
            side: b'A' as c_char,
            ts_recv: ts_event,
            ts_in_delta: 0,
            sequence,
        }
    }

    // A trade whose exchange time (`hd.ts_event`) is 3 ms before its capture time (`ts_recv`)
    fn trade_record(ts_recv: u64, sequence: u32) -> dbn::TradeMsg {
        dbn::TradeMsg {
            hd: dbn::RecordHeader::new::<dbn::TradeMsg>(
                dbn::rtype::MBP_0,
                1,
                1,
                ts_recv - 3_000_000,
            ),
            price: 4_800_250_000_000,
            size: 2,
            action: 'T' as c_char,
            side: 'A' as c_char,
            flags: dbn::FlagSet::empty(),
            depth: 0,
            ts_recv,
            ts_in_delta: 0,
            sequence,
        }
    }

    // A trade-sampled top of book: a trade and the quote before it, its header's `ts_event` (the
    // exchange's time) 3 ms before its `ts_recv`
    pub(crate) fn tbbo_record(ts_recv: u64, sequence: u32) -> dbn::TbboMsg {
        dbn::TbboMsg {
            hd: dbn::RecordHeader::new::<dbn::TbboMsg>(
                dbn::rtype::MBP_1,
                1,
                1,
                ts_recv - 3_000_000,
            ),
            price: 4_800_250_000_000,
            size: 2,
            action: 'T' as c_char,
            side: 'A' as c_char,
            flags: dbn::FlagSet::empty(),
            depth: 0,
            ts_recv,
            ts_in_delta: 0,
            sequence,
            levels: [dbn::BidAskPair {
                bid_px: 4_800_000_000_000,
                ask_px: 4_800_250_000_000,
                bid_sz: 3,
                ask_sz: 4,
                bid_ct: 1,
                ask_ct: 1,
            }],
        }
    }

    fn encode_trades_response(records: &[dbn::TradeMsg]) -> Vec<u8> {
        encode_response(dbn::Schema::Trades, records)
    }

    fn encode_mbo_response(records: &[dbn::MboMsg]) -> Vec<u8> {
        encode_response(dbn::Schema::Mbo, records)
    }

    pub(crate) fn encode_response<R: dbn::encode::DbnEncodable>(
        schema: dbn::Schema,
        records: &[R],
    ) -> Vec<u8> {
        let metadata = dbn::Metadata::builder()
            .dataset("GLBX.MDP3")
            .schema(Some(schema))
            .start(1_609_160_400_000_000_000)
            .stype_in(Some(dbn::SType::RawSymbol))
            .stype_out(dbn::SType::InstrumentId)
            .symbols(vec!["ESM4".to_string()])
            .mappings(vec![SymbolMapping {
                raw_symbol: "ESM4".to_string(),
                intervals: vec![MappingInterval {
                    start_date: date!(2020 - 12 - 28),
                    end_date: date!(2020 - 12 - 29),
                    symbol: "1".to_string(),
                }],
            }])
            .build();
        encode_response(&metadata, records)
    }

    fn encode_response<T: DbnEncodable>(metadata: &dbn::Metadata, records: &[T]) -> Vec<u8> {
        let mut body = Vec::new();
        {
            let mut encoder = dbn::encode::dbn::Encoder::with_zstd(&mut body, metadata).unwrap();
            encoder.encode_records(records).unwrap();
            encoder.flush().unwrap();
        }
        body
    }

    pub(crate) struct MockResponse {
        status: &'static str,
        content_type: &'static str,
        body: Vec<u8>,
    }

    impl MockResponse {
        pub(crate) fn dbn(body: Vec<u8>) -> Self {
            Self {
                status: "200 OK",
                content_type: "application/octet-stream",
                body,
            }
        }

        fn json(status: &'static str, body: &serde_json::Value) -> Self {
            Self {
                status,
                content_type: "application/json",
                body: body.to_string().into_bytes(),
            }
        }
    }

    async fn serve_response(listener: TcpListener, body: Vec<u8>) {
        serve_responses(listener, vec![MockResponse::dbn(body)]).await;
    }

    /// Answers one connection per scripted response, in order, then closes the listener.
    ///
    /// Returns each request's head and body so tests can assert what was sent.
    pub(crate) async fn serve_responses(
        listener: TcpListener,
        responses: Vec<MockResponse>,
    ) -> Vec<String> {
        let mut requests = Vec::new();

        for response in responses {
            let (mut stream, _) = listener.accept().await.unwrap();
            requests.push(read_request(&mut stream).await);

            let headers = format!(
                "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                response.status,
                response.content_type,
                response.body.len(),
            );
            stream.write_all(headers.as_bytes()).await.unwrap();
            stream.write_all(&response.body).await.unwrap();
            stream.shutdown().await.unwrap();
        }

        requests
    }

    async fn read_request(stream: &mut tokio::net::TcpStream) -> String {
        let mut request = Vec::new();
        let mut buffer = [0_u8; 1024];
        let mut expected_len = None;

        loop {
            if expected_len.is_none()
                && let Some(head_end) = request.windows(4).position(|window| window == b"\r\n\r\n")
            {
                let head = String::from_utf8_lossy(&request[..head_end]).to_lowercase();
                let body_len = head
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length:"))
                    .map_or(0, |len| len.trim().parse::<usize>().unwrap());
                expected_len = Some(head_end + 4 + body_len);
            }

            if expected_len.is_some_and(|len| request.len() >= len) {
                break;
            }

            let read = stream.read(&mut buffer).await.unwrap();
            if read == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..read]);
        }

        String::from_utf8_lossy(&request).into_owned()
    }

    fn mock_client(listener: &TcpListener) -> DatabentoHistoricalClient {
        DatabentoHistoricalClient::new_with_base_url(
            Credential::new(test_api_key()),
            publishers_path(),
            get_atomic_clock_realtime(),
            false,
            &format!("http://{}/", listener.local_addr().unwrap()),
        )
        .unwrap()
    }

    fn unix_nanos(date_time: OffsetDateTime) -> UnixNanos {
        UnixNanos::from(u64::try_from(date_time.unix_timestamp_nanos()).unwrap())
    }

    fn intraday_deltas_params() -> RangeQueryParams {
        RangeQueryParams {
            dataset: "GLBX.MDP3".to_string(),
            symbols: vec!["ESM4".to_string()],
            start: unix_nanos(datetime!(2026-11-25 09:00:00 UTC)),
            end: Some(unix_nanos(datetime!(2026-11-25 10:02:42.438655057 UTC))),
            limit: None,
            price_precision: Some(2),
        }
    }

    pub(crate) fn api_error(case: &str, payload: &serde_json::Value) -> MockResponse {
        MockResponse::json(
            "422 Unprocessable Entity",
            &serde_json::json!({
                "detail": {
                    "case": case,
                    "message": "The dataset GLBX.MDP3 has data available up to '2026-11-25 10:00:00+00:00'.",
                    "status_code": 422,
                    "docs": "https://databento.com/docs/api-reference-historical/basics/datasets",
                    "payload": payload,
                }
            }),
        )
    }

    fn end_form_field(date_time: OffsetDateTime) -> String {
        format!("end={}", date_time.unix_timestamp_nanos())
    }

    fn two_deltas_body() -> Vec<u8> {
        encode_mbo_response(&[
            mbo_record('C' as c_char, 0, 1),
            mbo_record('N' as c_char, dbn::flags::LAST, 2),
            mbo_record('C' as c_char, 0, 3),
        ])
    }

    #[fixture]
    fn historical_client() -> DatabentoHistoricalClient {
        DatabentoHistoricalClient::new(
            Credential::new(test_api_key()),
            publishers_path(),
            get_atomic_clock_realtime(),
            false,
        )
        .unwrap()
    }

    #[rstest]
    fn test_new_with_base_url_rejects_invalid_url() {
        let err = DatabentoHistoricalClient::new_with_base_url(
            Credential::new(test_api_key()),
            publishers_path(),
            get_atomic_clock_realtime(),
            false,
            "://invalid",
        )
        .expect_err("expected invalid base URL to fail");
        let err_msg = format!("{err}");

        assert!(
            err_msg.contains("Failed to parse Databento Historical API base URL"),
            "unexpected error message: {err_msg}",
        );
    }

    #[rstest]
    #[case("302 Found")]
    #[case("307 Temporary Redirect")]
    #[tokio::test]
    async fn test_custom_historical_rejects_redirect(#[case] status: &str) {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let location = format!("http://{}/", origin.local_addr().unwrap());
        let destination = redirect_destination();
        let mut child = redirect_client_command();
        child.env(REDIRECT_TEST_ORIGIN, location);

        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(
                async {
                    let (stream, _) = origin.accept().await.unwrap();
                    serve_redirect(stream, status, &destination).await;
                },
                run_redirect_client(child),
            );
        })
        .await
        .unwrap();

        assert_eq!(
            destination.accept().unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
    }

    // The Linux certificate verifier can load isolated roots from SSL_CERT_FILE
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_default_historical_rejects_redirect() {
        let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let destination = redirect_destination();
        let gateway = "hist.databento.com";
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec![gateway.to_string()]).unwrap();
        let roots = tempfile::NamedTempFile::new().unwrap();
        fs::write(roots.path(), cert.pem()).unwrap();
        let identity = rustls::pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der());
        let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.der().clone()], identity.into())
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls));

        let mut child = redirect_client_command();
        child
            .env(REDIRECT_TEST_ORIGIN, "")
            .env(
                "HTTPS_PROXY",
                format!("http://{}", proxy.local_addr().unwrap()),
            )
            .env("SSL_CERT_FILE", roots.path())
            .env_remove("SSL_CERT_DIR");

        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(run_redirect_client(child), async {
                let (mut stream, _) = proxy.accept().await.unwrap();
                let request = read_headers(&mut stream).await;
                assert!(request.starts_with(&format!("CONNECT {gateway}:443 HTTP/1.1\r\n")));
                stream
                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .await
                    .unwrap();
                let stream = acceptor.accept(stream).await.unwrap();
                serve_redirect(stream, "302 Found", &destination).await;
            },);
        })
        .await
        .unwrap();

        assert_eq!(
            destination.accept().unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
    }

    #[ignore = "runs only in the Historical redirect test subprocess"]
    #[tokio::test]
    async fn historical_redirect_client() {
        let Ok(base_url) = std::env::var(REDIRECT_TEST_ORIGIN) else {
            return;
        };

        let client = if base_url.is_empty() {
            assert!(
                std::env::var("HTTPS_PROXY")
                    .is_ok_and(|proxy| proxy.starts_with("http://127.0.0.1:"))
            );
            historical_client()
        } else {
            DatabentoHistoricalClient::new_with_base_url(
                Credential::new(test_api_key()),
                publishers_path(),
                get_atomic_clock_realtime(),
                false,
                &base_url,
            )
            .unwrap()
        };

        assert_redirect_error(&client).await;
    }

    fn redirect_client_command() -> Command {
        let mut child = Command::new(std::env::current_exe().unwrap());

        // Reqwest disables environment proxies under CGI
        child
            .args([
                "--exact",
                "historical::tests::historical_redirect_client",
                "--ignored",
            ])
            .env_remove("REQUEST_METHOD")
            .env_remove("ALL_PROXY")
            .env_remove("all_proxy")
            .env_remove("HTTP_PROXY")
            .env_remove("http_proxy")
            .env_remove("HTTPS_PROXY")
            .env_remove("https_proxy")
            .env_remove("no_proxy")
            .env("NO_PROXY", "127.0.0.1");
        child
    }

    async fn run_redirect_client(mut child: Command) {
        let output = tokio::task::spawn_blocking(move || child.output().unwrap())
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    }

    fn redirect_destination() -> StdTcpListener {
        let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    }

    async fn assert_redirect_error(client: &DatabentoHistoricalClient) {
        let error = tokio::time::timeout(
            Duration::from_secs(5),
            client.get_dataset_range("GLBX.MDP3"),
        )
        .await
        .expect("Historical request timed out")
        .expect_err("Historical request accepted a redirect");
        assert!(
            error
                .to_string()
                .contains("Databento Historical API redirects are disabled"),
            "{error}",
        );
    }

    async fn serve_redirect(
        mut stream: impl AsyncRead + AsyncWrite + Unpin,
        status: &str,
        destination: &StdTcpListener,
    ) {
        let request = read_headers(&mut stream).await;
        assert!(
            request
                .starts_with("GET /v0/metadata.get_dataset_range?dataset=GLBX.MDP3 HTTP/1.1\r\n")
        );
        assert!(
            request
                .to_ascii_lowercase()
                .contains("\r\nauthorization: basic ")
        );
        let user_agent = request
            .lines()
            .filter_map(|line| line.split_once(": "))
            .find_map(|(name, value)| name.eq_ignore_ascii_case("user-agent").then_some(value))
            .expect("Historical request includes a user-agent");
        assert!(user_agent.starts_with("Databento/"));
        assert!(user_agent.ends_with(NAUTILUS_USER_AGENT));
        let response = format!(
            "HTTP/1.1 {status}\r\nLocation: http://{}/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            destination.local_addr().unwrap(),
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        stream.shutdown().await.unwrap();
    }

    async fn read_headers(stream: &mut (impl AsyncRead + Unpin)) -> String {
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n") {
            bytes.push(stream.read_u8().await.unwrap());
        }

        String::from_utf8(bytes).unwrap()
    }

    #[rstest]
    #[tokio::test]
    async fn test_get_range_order_book_deltas_preserves_boundaries_and_drains_end() {
        let last = dbn::flags::LAST;
        let body = encode_mbo_response(&[
            mbo_record(b'C' as c_char, 0, 1),
            mbo_record(b'N' as c_char, last, 2),
            mbo_record(b'C' as c_char, 0, 3),
        ]);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(serve_response(listener, body));
        let client = DatabentoHistoricalClient::new_with_base_url(
            Credential::new(test_api_key()),
            publishers_path(),
            get_atomic_clock_realtime(),
            false,
            &base_url,
        )
        .unwrap();

        let deltas = client
            .get_range_order_book_deltas(RangeQueryParams {
                dataset: "GLBX.MDP3".to_string(),
                symbols: vec!["ESM4".to_string()],
                start: 1_609_160_000_000_000_000.into(),
                end: Some(1_609_161_000_000_000_000.into()),
                limit: None,
                price_precision: Some(2),
            })
            .await
            .unwrap();
        server.await.unwrap();

        assert_eq!(deltas.len(), 2);
        assert_eq!(deltas[0].instrument_id, InstrumentId::from("ESM24.GLBX"));
        assert_eq!(deltas[0].order.order_id, 1);
        assert_eq!(deltas[0].flags, last);
        assert_eq!(deltas[0].sequence, 1);
        assert_eq!(deltas[1].instrument_id, InstrumentId::from("ESM24.GLBX"));
        assert_eq!(deltas[1].order.order_id, 3);
        assert_eq!(deltas[1].flags, 0);
        assert_eq!(deltas[1].sequence, 3);
    }

    async fn request_debug(schema: dbn::Schema, metadata: &dbn::Metadata, body: Vec<u8>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(serve_response(listener, body));
        let client = DatabentoHistoricalClient::new_with_base_url(
            Credential::new(test_api_key()),
            publishers_path(),
            get_atomic_clock_realtime(),
            false,
            &base_url,
        )
        .unwrap();
        let params = RangeQueryParams {
            dataset: metadata.dataset.clone(),
            symbols: vec!["ESM4".to_string()],
            start: 1_609_160_000_000_000_000.into(),
            end: Some(1_609_161_000_000_000_000.into()),
            limit: None,
            price_precision: Some(2),
        };

        let (count, output) = match schema {
            dbn::Schema::Definition => debug(client.get_range_instruments(params).await),
            dbn::Schema::Mbo => debug(client.get_range_order_book_deltas(params).await),
            dbn::Schema::Mbp10 => debug(client.get_range_order_book_depth(params, None).await),
            dbn::Schema::Mbp1 => debug(client.get_range_quotes(params, None).await),
            dbn::Schema::Trades => debug(client.get_range_trades(params, None).await),
            dbn::Schema::Ohlcv1S => debug(
                client
                    .get_range_bars(params, BarAggregation::Second, true)
                    .await,
            ),
            dbn::Schema::Imbalance => debug(client.get_range_imbalance(params).await),
            dbn::Schema::Statistics => debug(client.get_range_statistics(params).await),
            dbn::Schema::Status => debug(client.get_range_status(params).await),
            _ => unreachable!("no request for {schema}"),
        };
        server.await.unwrap();
        assert!(count > 0);
        output
    }

    fn debug<T: Debug>(result: anyhow::Result<Vec<T>>) -> (usize, String) {
        let records = result.unwrap();
        (records.len(), format!("{records:?}"))
    }

    #[rstest]
    #[case(
        dbn::InstrumentDefMsg::default(),
        "definition.option",
        dbn::Schema::Definition
    )]
    #[case(dbn::MboMsg::default(), "mbo", dbn::Schema::Mbo)]
    #[case(dbn::Mbp10Msg::default(), "mbp-10", dbn::Schema::Mbp10)]
    #[case(dbn::Mbp1Msg::default(), "mbp-1", dbn::Schema::Mbp1)]
    #[case(dbn::TradeMsg::default(), "trades", dbn::Schema::Trades)]
    #[case(
        dbn::OhlcvMsg::default_for_schema(dbn::Schema::Ohlcv1S),
        "ohlcv-1s",
        dbn::Schema::Ohlcv1S
    )]
    #[case(dbn::ImbalanceMsg::default(), "imbalance", dbn::Schema::Imbalance)]
    #[case(dbn::StatMsg::default(), "statistics", dbn::Schema::Statistics)]
    #[case(dbn::StatusMsg::default(), "status", dbn::Schema::Status)]
    #[tokio::test]
    async fn test_historical_records_with_ts_out<T>(
        #[case] _record: T,
        #[case] fixture: &str,
        #[case] schema: dbn::Schema,
    ) where
        T: DbnEncodable + dbn::v3::HasRType + dbn::RecordMut + Clone,
        dbn::WithTsOut<T>: DbnEncodable,
    {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join(format!("test_data/test_data.{fixture}.dbn.zst"));
        let decoder = dbn::decode::dbn::Decoder::from_zstd_file(path).unwrap();
        let mut metadata = decoder.metadata().clone();
        let records = decoder.decode_records::<T>().unwrap();
        let raw_symbol = if schema == dbn::Schema::Definition {
            "ESU6 C9600"
        } else {
            "ESM4"
        };
        metadata.mappings = records
            .iter()
            .map(|record| dbn::Record::instrument_id(record))
            .collect::<AHashSet<_>>()
            .into_iter()
            .map(|instrument_id| SymbolMapping {
                raw_symbol: raw_symbol.to_string(),
                intervals: vec![MappingInterval {
                    start_date: date!(2020 - 01 - 01),
                    end_date: date!(2030 - 01 - 01),
                    symbol: instrument_id.to_string(),
                }],
            })
            .collect();

        let original = encode_response(&metadata, &records);
        metadata.ts_out = true;
        let records: Vec<_> = records
            .into_iter()
            .map(|record| dbn::WithTsOut::new(record, 1_609_160_400_000_000_001))
            .collect();
        let replay = encode_response(&metadata, &records);

        let actual = request_debug(schema, &metadata, replay).await;
        let expected = request_debug(schema, &metadata, original).await;

        assert_eq!(actual, expected);
    }

    #[rstest]
    #[tokio::test]
    async fn test_get_range_trades_rejects_record_type_mismatch() {
        let body = encode_mbo_response(&[mbo_record(b'C' as c_char, 0, 1)]);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(serve_response(listener, body));
        let client = DatabentoHistoricalClient::new_with_base_url(
            Credential::new(test_api_key()),
            publishers_path(),
            get_atomic_clock_realtime(),
            false,
            &base_url,
        )
        .unwrap();

        let error = client
            .get_range_trades(
                RangeQueryParams {
                    dataset: "GLBX.MDP3".to_string(),
                    symbols: vec!["ESM4".to_string()],
                    start: 1_609_160_000_000_000_000.into(),
                    end: Some(1_609_161_000_000_000_000.into()),
                    limit: None,
                    price_precision: Some(2),
                },
                None,
            )
            .await
            .unwrap_err();
        server.await.unwrap();

        assert!(error.to_string().contains("incorrect rtype"), "{error}");
    }

    #[rstest]
    fn test_definition_precision_batch_merges_and_last_symbol_wins(
        historical_client: DatabentoHistoricalClient,
    ) {
        let mut first = nautilus_model::instruments::stubs::crypto_perpetual_ethusdt();
        first.id = "FIRST.GLBX".into();
        first.price_precision = 3;
        let mut second = first.clone();
        second.id = "SECOND.GLBX".into();
        second.price_precision = 5;
        let mut latest = first.clone();
        latest.id = "FIRST.XNAS".into();
        latest.price_precision = 7;
        historical_client.set_price_precision("RETAINED".into(), 9);
        historical_client.set_price_precision("FIRST".into(), 1);

        historical_client.cache_price_precisions(&[
            InstrumentAny::CryptoPerpetual(first),
            InstrumentAny::CryptoPerpetual(second),
            InstrumentAny::CryptoPerpetual(latest),
        ]);

        assert_eq!(historical_client.price_precisions.len(), 3);

        for (symbol, precision) in [("RETAINED", 9), ("FIRST", 7), ("SECOND", 5)] {
            assert_eq!(
                historical_client
                    .resolve_price_precision(&InstrumentId::new(symbol.into(), "GLBX".into()), None)
                    .unwrap(),
                precision
            );
        }
    }

    #[rstest]
    fn test_set_price_precision_inserts_into_cache(historical_client: DatabentoHistoricalClient) {
        let symbol = Symbol::from("ESM4");

        assert_eq!(historical_client.price_precision(symbol), None);

        historical_client.set_price_precision(symbol, 2);

        assert_eq!(historical_client.price_precision(symbol), Some(2));
    }

    #[rstest]
    fn test_resolve_price_precision_explicit_arg(historical_client: DatabentoHistoricalClient) {
        let instrument_id = InstrumentId::from("ESM4.GLBX");
        // Seed a deliberately wrong cache value so we know the explicit arg wins
        historical_client.set_price_precision(Symbol::from("ESM4"), 9);

        let precision = historical_client
            .resolve_price_precision(&instrument_id, Some(2))
            .unwrap();
        assert_eq!(precision, 2);
    }

    #[rstest]
    fn test_resolve_price_precision_cache_hit(historical_client: DatabentoHistoricalClient) {
        let instrument_id = InstrumentId::from("ESM4.GLBX");
        historical_client.set_price_precision(Symbol::from("ESM4"), 2);

        let precision = historical_client
            .resolve_price_precision(&instrument_id, None)
            .unwrap();
        assert_eq!(precision, 2);
    }

    #[rstest]
    fn test_resolve_price_precision_cache_miss_errors(
        historical_client: DatabentoHistoricalClient,
    ) {
        let instrument_id = InstrumentId::from("ESM4.GLBX");

        let err = historical_client
            .resolve_price_precision(&instrument_id, None)
            .expect_err("expected cache-miss error");
        let err_msg = format!("{err}");
        assert!(
            err_msg.contains("Could not resolve `price_precision`"),
            "unexpected error message: {err_msg}",
        );
        assert!(
            err_msg.contains("ESM4.GLBX"),
            "error should name the instrument: {err_msg}",
        );
    }

    #[rstest]
    #[case(1_000)]
    #[case(10_000)]
    #[tokio::test]
    async fn test_historical_definition_batch_preserves_all_symbols(#[case] count: u32) {
        let path = publishers_path()
            .parent()
            .unwrap()
            .join("test_data/test_data.definition.futures_contract.dbn.zst");
        let mut decoder = dbn::decode::dbn::Decoder::from_zstd_file(path).unwrap();
        let mut definition = decoder
            .decode_record::<dbn::InstrumentDefMsg>()
            .unwrap()
            .unwrap()
            .clone();
        definition.ts_recv = "2026-01-01T00:00:00Z"
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_nanosecond() as u64;
        definition.maturity_year = 2026;
        let mut definitions = Vec::new();
        let mut mappings = Vec::new();

        for id in 1..=count {
            let raw = format!("T{id}U6");
            definition.hd.instrument_id = id;
            definition.raw_symbol.fill(0);

            for (target, byte) in definition.raw_symbol.iter_mut().zip(raw.bytes()) {
                *target = byte as c_char;
            }

            definitions.push(definition.clone());
            mappings.push(SymbolMapping {
                raw_symbol: raw,
                intervals: vec![MappingInterval {
                    start_date: date!(2026 - 01 - 01),
                    end_date: date!(2026 - 01 - 02),
                    symbol: id.to_string(),
                }],
            });
        }

        let mut replacement = definitions[0].clone();
        replacement.maturity_year = 2036;
        definitions.push(replacement);
        let mut missing_multiplier = definitions[0].clone();
        missing_multiplier.unit_of_measure_qty = dbn::UNDEF_PRICE;
        definitions.insert(1, missing_multiplier);

        let metadata = dbn::Metadata::builder()
            .dataset("GLBX.MDP3")
            .schema(Some(dbn::Schema::Definition))
            .start(definition.ts_recv)
            .stype_in(Some(dbn::SType::Parent))
            .stype_out(dbn::SType::InstrumentId)
            .mappings(mappings)
            .build();
        let mut body = Vec::new();
        {
            let mut encoder = dbn::encode::dbn::Encoder::with_zstd(&mut body, &metadata).unwrap();
            encoder.encode_records(&definitions).unwrap();
            encoder.flush().unwrap();
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/", listener.local_addr().unwrap());

        let server = tokio::spawn(serve_response(listener, body));
        let client = DatabentoHistoricalClient::new_with_base_url(
            Credential::new(test_api_key()),
            publishers_path(),
            get_atomic_clock_realtime(),
            false,
            &base_url,
        )
        .unwrap();
        let publisher = definition.hd.publisher_id;
        let old_key = (publisher, 1, date!(2025 - 12 - 31));
        client
            .futures_symbols
            .insert(old_key, Symbol::from("T1U16"));
        let started = std::time::Instant::now();

        let instruments = client
            .get_range_instruments(RangeQueryParams {
                dataset: "GLBX.MDP3".to_string(),
                symbols: vec!["T.FUT".to_string()],
                start: definition.ts_recv.into(),
                end: Some((definition.ts_recv + 1).into()),
                limit: None,
                price_precision: None,
            })
            .await
            .unwrap();

        let elapsed = started.elapsed();
        server.await.unwrap();
        let symbols = client.futures_symbols.load();
        let mut expected = AHashMap::new();
        expected.insert(old_key, Symbol::from("T1U16"));

        for id in 1..=count {
            let symbol = Symbol::from(format!("T{id}U26").as_str());
            expected.insert((publisher, id, date!(2026 - 01 - 01)), symbol);
            assert_eq!(
                instruments[(id - 1) as usize].id(),
                InstrumentId::new(symbol, Venue::GLBX())
            );
            assert_eq!(
                instruments[(id - 1) as usize].raw_symbol(),
                Symbol::from(format!("T{id}U6").as_str())
            );
        }

        expected.insert((publisher, 1, date!(2026 - 01 - 01)), Symbol::from("T1U36"));
        assert_eq!(instruments.len(), count as usize + 1);
        assert_eq!(
            instruments.last().unwrap().id(),
            InstrumentId::from("T1U36.GLBX")
        );
        assert_eq!(symbols.as_ref(), &expected);
        eprintln!("Decoded {count} definitions plus replacement in {elapsed:?}");
    }

    #[tokio::test]
    async fn test_historical_records_use_definition_year_for_the_same_date() {
        let path = publishers_path()
            .parent()
            .unwrap()
            .join("test_data/test_data.definition.futures_contract.dbn.zst");
        let mut decoder = dbn::decode::dbn::Decoder::from_zstd_file(path).unwrap();
        let mut definition = decoder
            .decode_record::<dbn::InstrumentDefMsg>()
            .unwrap()
            .unwrap()
            .clone();
        definition.ts_recv = "2028-01-01T00:00:00Z"
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_nanosecond() as u64;
        let metadata = dbn::Metadata::builder()
            .dataset("GLBX.MDP3")
            .schema(Some(dbn::Schema::Definition))
            .start(definition.ts_recv)
            .stype_in(Some(dbn::SType::RawSymbol))
            .stype_out(dbn::SType::InstrumentId)
            .mappings(vec![SymbolMapping {
                raw_symbol: "ESU6".to_string(),
                intervals: vec![MappingInterval {
                    start_date: date!(2028 - 01 - 01),
                    end_date: date!(2028 - 01 - 02),
                    symbol: definition.hd.instrument_id.to_string(),
                }],
            }])
            .build();
        let mut body = Vec::new();
        {
            let mut encoder = dbn::encode::dbn::Encoder::with_zstd(&mut body, &metadata).unwrap();
            encoder.encode_record(&definition).unwrap();
            encoder.flush().unwrap();
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/", listener.local_addr().unwrap());

        let server = tokio::spawn(serve_response(listener, body));
        let client = DatabentoHistoricalClient::new_with_base_url(
            Credential::new(test_api_key()),
            publishers_path(),
            get_atomic_clock_realtime(),
            false,
            &base_url,
        )
        .unwrap();

        let instruments = client
            .get_range_instruments(RangeQueryParams {
                dataset: "GLBX.MDP3".to_string(),
                symbols: vec!["ESU26".to_string()],
                start: definition.ts_recv.into(),
                end: Some((definition.ts_recv + 1).into()),
                limit: Some(1),
                price_precision: None,
            })
            .await
            .unwrap();

        server.await.unwrap();
        let mut record = dbn::BboMsg::default_for_schema(dbn::Schema::Bbo1S);
        record.hd.publisher_id = definition.hd.publisher_id;
        record.hd.instrument_id = definition.hd.instrument_id;
        record.ts_recv = definition.ts_recv;
        let id = client
            .instrument_id(
                &dbn::RecordRef::from(&record),
                &mut MetadataCache::new(metadata),
                &AHashSet::from_iter([Symbol::from("ESU36")]),
            )
            .unwrap();
        assert_eq!(instruments.len(), 1);
        assert_eq!(instruments[0].id(), InstrumentId::from("ESU26.GLBX"));
        assert_eq!(instruments[0].raw_symbol(), Symbol::from("ESU6"));
        assert_eq!(id, InstrumentId::from("ESU26.GLBX"));
    }

    #[rstest]
    #[case(None, "SR3Z26.XCME", true)]
    #[case(Some("SR3Z36.XNYM"), "SR3Z26.XCME", true)]
    #[case(Some("SR3Z26.XNYM"), "SR3Z36.XCME", true)]
    #[case(Some("SR3Z36.XNYM"), "SR3Z26.GLBX", false)]
    #[tokio::test]
    async fn test_requested_post_year_quotes_use_cached_precision_without_definitions(
        #[case] previous: Option<&str>,
        #[case] requested: &str,
        #[case] register_venue: bool,
    ) {
        let ts = "2027-02-01T00:00:00Z"
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_nanosecond() as u64;
        let mut msg = dbn::BboMsg::default_for_schema(dbn::Schema::Bbo1S);
        msg.hd.publisher_id = 1;
        msg.hd.instrument_id = 42;
        msg.hd.ts_event = ts - 1;
        msg.ts_recv = ts;
        msg.levels[0].bid_px = 95_125_000_000;
        msg.levels[0].ask_px = 95_250_000_000;
        msg.levels[0].bid_sz = 7;
        msg.levels[0].ask_sz = 11;
        let metadata = dbn::Metadata::builder()
            .dataset("GLBX.MDP3")
            .schema(Some(dbn::Schema::Bbo1S))
            .start(ts)
            .stype_in(Some(dbn::SType::RawSymbol))
            .stype_out(dbn::SType::InstrumentId)
            .mappings(vec![SymbolMapping {
                raw_symbol: "SR3Z6".to_string(),
                intervals: vec![MappingInterval {
                    start_date: date!(2027 - 02 - 01),
                    end_date: date!(2027 - 02 - 02),
                    symbol: "42".to_string(),
                }],
            }])
            .build();
        let mut body = Vec::new();
        {
            let mut encoder = dbn::encode::dbn::Encoder::with_zstd(&mut body, &metadata).unwrap();
            encoder.encode_record(&msg).unwrap();
            encoder.flush().unwrap();
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/", listener.local_addr().unwrap());

        let server = tokio::spawn(serve_response(listener, body));
        let client = DatabentoHistoricalClient::new_with_base_url(
            Credential::new(test_api_key()),
            publishers_path(),
            get_atomic_clock_realtime(),
            false,
            &base_url,
        )
        .unwrap();

        if let Some(previous) = previous {
            let previous = InstrumentId::from(previous);
            client.prepare_symbols_from_instrument_ids(&[previous]);
            client.set_price_precision(previous.symbol, 3);
        }

        let id = InstrumentId::from(requested);
        let symbols = if register_venue {
            client.prepare_symbols_from_instrument_ids(&[id])
        } else {
            vec![id.symbol.to_string()]
        };

        client.set_price_precision(id.symbol, 3);

        let quotes = client
            .get_range_quotes(
                RangeQueryParams {
                    dataset: "GLBX.MDP3".to_string(),
                    symbols,
                    start: ts.into(),
                    end: Some((ts + 1).into()),
                    limit: Some(1),
                    price_precision: None,
                },
                Some("bbo-1s".to_string()),
            )
            .await
            .unwrap();

        server.await.unwrap();

        assert_eq!(
            quotes,
            vec![QuoteTick::new(
                id,
                Price::from("95.125"),
                Price::from("95.250"),
                Quantity::from(7),
                Quantity::from(11),
                ts.into(),
                ts.into(),
            )]
        );
    }

    #[rstest]
    #[case("2026-11-25T10:00:00Z")]
    #[case("2026-11-25 10:00:00+00:00")]
    #[tokio::test]
    async fn test_get_range_end_after_available_end_retries_once_with_payload_end(
        #[case] available_end: &str,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = mock_client(&listener);
        let server = tokio::spawn(serve_responses(
            listener,
            vec![
                api_error(
                    "data_end_after_available_end",
                    &serde_json::json!({ "dataset": "GLBX.MDP3", "available_end": available_end }),
                ),
                MockResponse::dbn(two_deltas_body()),
            ],
        ));

        let deltas = client
            .get_range_order_book_deltas(intraday_deltas_params())
            .await
            .unwrap();
        let requests = server.await.unwrap();

        assert_eq!(deltas.len(), 2);
        assert_eq!(requests.len(), 2);
        assert!(requests[0].contains(&end_form_field(
            datetime!(2026-11-25 10:02:42.438655057 UTC)
        )));
        assert!(requests[1].starts_with("POST /v0/timeseries.get_range"));
        assert!(requests[1].contains(&end_form_field(datetime!(2026-11-25 10:00:00 UTC))));
    }

    #[rstest]
    #[case(true, datetime!(2026-11-25 09:58:00 UTC))]
    #[case(false, datetime!(2026-11-25 10:00:00 UTC))]
    #[tokio::test]
    async fn test_get_range_end_after_available_end_falls_back_to_dataset_range(
        #[case] schema_listed: bool,
        #[case] expected_end: OffsetDateTime,
    ) {
        let schema = if schema_listed { "mbo" } else { "ohlcv-1m" };
        let dataset_range = serde_json::json!({
            "start": "2017-05-21T00:00:00.000000000Z",
            "end": "2026-11-25T10:00:00.000000000Z",
            "schema": {
                schema: {
                    "start": "2017-05-21T00:00:00.000000000Z",
                    "end": "2026-11-25T09:58:00.000000000Z",
                },
            },
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = mock_client(&listener);
        let server = tokio::spawn(serve_responses(
            listener,
            vec![
                api_error(
                    "data_end_after_available_end",
                    &serde_json::json!({ "dataset": "GLBX.MDP3" }),
                ),
                MockResponse::json("200 OK", &dataset_range),
                MockResponse::dbn(two_deltas_body()),
            ],
        ));

        let deltas = client
            .get_range_order_book_deltas(intraday_deltas_params())
            .await
            .unwrap();
        let requests = server.await.unwrap();

        assert_eq!(deltas.len(), 2);
        assert_eq!(requests.len(), 3);
        assert!(requests[1].starts_with("GET /v0/metadata.get_dataset_range?dataset=GLBX.MDP3"));
        assert!(requests[2].starts_with("POST /v0/timeseries.get_range"));
        assert!(requests[2].contains(&end_form_field(expected_end)));
    }

    #[rstest]
    #[case(api_error(
        "data_end_after_available_end",
        &serde_json::json!({ "available_end": "2026-11-25T09:00:00Z" }),
    ))]
    #[case(api_error(
        "data_end_after_available_end",
        &serde_json::json!({ "available_end": "2026-11-25 08:59:59+00:00" }),
    ))]
    #[case(api_error(
        "data_start_after_available_end",
        &serde_json::json!({ "available_end": "2026-11-25T08:59:59Z" }),
    ))]
    #[tokio::test]
    async fn test_get_range_without_available_data_returns_empty_without_retry(
        #[case] response: MockResponse,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = mock_client(&listener);
        let server = tokio::spawn(serve_responses(listener, vec![response]));

        let deltas = client
            .get_range_order_book_deltas(intraday_deltas_params())
            .await
            .unwrap();
        let requests = server.await.unwrap();

        assert!(deltas.is_empty());
        assert_eq!(requests.len(), 1);
    }

    #[rstest]
    #[case(
        api_error("data_start_before_available_start", &serde_json::json!({})),
        "(case: data_start_before_available_start)",
    )]
    #[case(
        api_error(
            "data_end_after_available_end",
            &serde_json::json!({ "available_end": "2026-11-25T10:02:42.438655057Z" }),
        ),
        "(case: data_end_after_available_end)",
    )]
    #[case(
        MockResponse::json(
            "500 Internal Server Error",
            &serde_json::json!({ "detail": "Internal server error" }),
        ),
        "500 Internal Server Error Internal server error",
    )]
    #[tokio::test]
    async fn test_get_range_other_errors_propagate_without_retry(
        #[case] response: MockResponse,
        #[case] expected: &str,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = mock_client(&listener);
        let server = tokio::spawn(serve_responses(listener, vec![response]));

        let err = client
            .get_range_order_book_deltas(intraday_deltas_params())
            .await
            .expect_err("expected the API error to propagate");
        let requests = server.await.unwrap();
        let err_msg = format!("{err}");

        assert_eq!(requests.len(), 1);
        assert!(
            err_msg.starts_with("Failed to get range: API error: "),
            "unexpected error message: {err_msg}",
        );
        assert!(
            err_msg.contains(expected),
            "unexpected error message: {err_msg}"
        );
    }

    /// A trades range clamped to the available end reports it, and the exchange time of the last
    /// trade decoded (its record header's `ts_event`); one not clamped reports no available end.
    /// The trades are the same either way, each stamped with its record's `ts_recv`.
    #[rstest]
    #[case::clamped(true)]
    #[case::not_clamped(false)]
    #[tokio::test]
    async fn test_get_range_trades_range_reports_where_it_ended(#[case] clamped: bool) {
        let first_recv = 1_609_160_400_000_000_000;
        let last_recv = first_recv + 1_000_000_000;
        let body =
            encode_trades_response(&[trade_record(first_recv, 1), trade_record(last_recv, 2)]);
        let mut responses = vec![MockResponse::dbn(body)];
        if clamped {
            responses.insert(
                0,
                api_error(
                    "data_end_after_available_end",
                    &serde_json::json!({ "available_end": "2026-11-25T10:00:00Z" }),
                ),
            );
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = mock_client(&listener);
        let server = tokio::spawn(serve_responses(listener, responses));

        let range = client
            .get_range_trades_range(intraday_deltas_params(), None)
            .await
            .unwrap();
        let requests = server.await.unwrap();

        assert_eq!(requests.len(), if clamped { 2 } else { 1 });
        assert_eq!(
            range.available_end,
            clamped.then(|| unix_nanos(datetime!(2026-11-25 10:00:00 UTC))),
        );
        assert_eq!(
            range.last_trade_exchange_ts,
            Some(UnixNanos::from(last_recv - 3_000_000)),
        );
        let stamps: Vec<_> = range
            .trades
            .iter()
            .map(|trade| (trade.ts_event.as_u64(), trade.ts_init.as_u64()))
            .collect();
        assert_eq!(stamps, [(first_recv, first_recv), (last_recv, last_recv)]);
    }

    /// The trades and the quotes of a `tbbo` range are stamped with each record's `ts_recv` as
    /// their `ts_event` by default, and with its header's `ts_event` (the exchange's time) when
    /// asked for the exchange's time; their `ts_init` is the record's `ts_recv` either way, and
    /// the last trade's exchange time is reported either way.
    #[rstest]
    #[case::receive(TsEventSource::Receive)]
    #[case::exchange(TsEventSource::Exchange)]
    #[tokio::test]
    async fn test_get_range_stamped_sets_ts_event_from_the_source_asked(
        #[case] ts_event_source: TsEventSource,
    ) {
        let ts_recv = 1_609_160_400_000_000_000;
        let exchange_ts = ts_recv - 3_000_000;
        let body = || encode_response(dbn::Schema::Tbbo, &[tbbo_record(ts_recv, 1)]);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = mock_client(&listener);
        let server = tokio::spawn(serve_responses(
            listener,
            vec![MockResponse::dbn(body()), MockResponse::dbn(body())],
        ));

        let trades = client
            .get_range_trades_range_stamped(
                intraday_deltas_params(),
                Some("tbbo".to_string()),
                ts_event_source,
            )
            .await
            .unwrap();
        let quotes = client
            .get_range_quotes_stamped(
                intraday_deltas_params(),
                Some("tbbo".to_string()),
                ts_event_source,
            )
            .await
            .unwrap();
        server.await.unwrap();

        let ts_event = match ts_event_source {
            TsEventSource::Receive => ts_recv,
            TsEventSource::Exchange => exchange_ts,
        };
        let trade_stamps: Vec<_> = trades
            .trades
            .iter()
            .map(|trade| (trade.ts_event.as_u64(), trade.ts_init.as_u64()))
            .collect();
        let quote_stamps: Vec<_> = quotes
            .iter()
            .map(|quote| (quote.ts_event.as_u64(), quote.ts_init.as_u64()))
            .collect();
        assert_eq!(trade_stamps, [(ts_event, ts_recv)]);
        assert_eq!(quote_stamps, [(ts_event, ts_recv)]);
        assert_eq!(
            trades.last_trade_exchange_ts,
            Some(UnixNanos::from(exchange_ts))
        );
    }

    #[rstest]
    #[tokio::test]
    async fn test_get_range_clamped_retry_error_propagates() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = mock_client(&listener);
        let server = tokio::spawn(serve_responses(
            listener,
            vec![
                api_error(
                    "data_end_after_available_end",
                    &serde_json::json!({ "available_end": "2026-11-25T10:00:00Z" }),
                ),
                api_error(
                    "data_end_after_available_end",
                    &serde_json::json!({ "available_end": "2026-11-25T09:59:00Z" }),
                ),
            ],
        ));

        let err = client
            .get_range_order_book_deltas(intraday_deltas_params())
            .await
            .expect_err("expected the retry error to propagate");
        let requests = server.await.unwrap();
        let err_msg = format!("{err}");

        assert_eq!(requests.len(), 2);
        assert!(
            err_msg.starts_with(
                "Failed to get range after clamping end to 2026-11-25 10:00:00.0 +00:00:00: "
            ),
            "unexpected error message: {err_msg}",
        );
        assert!(
            err_msg.contains("(case: data_end_after_available_end)"),
            "unexpected error message: {err_msg}",
        );
    }

    #[rstest]
    #[case("2026-11-25T10:00:00Z", Some(datetime!(2026-11-25 10:00:00 UTC)))]
    #[case("2026-11-25T10:00:00+00:00", Some(datetime!(2026-11-25 10:00:00 UTC)))]
    #[case("2026-11-25 10:00:00+00:00", Some(datetime!(2026-11-25 10:00:00 UTC)))]
    #[case(
        "2026-11-25 10:00:00.123456789+00:00",
        Some(datetime!(2026-11-25 10:00:00.123456789 UTC))
    )]
    #[case(
        "2026-11-25T10:00:00.000000000Z",
        Some(datetime!(2026-11-25 10:00:00 UTC))
    )]
    #[case(
        "2026-11-25T05:00:00.5-05:00",
        Some(datetime!(2026-11-25 10:00:00.5 UTC))
    )]
    #[case("2026-11-25 10:00:00", Some(datetime!(2026-11-25 10:00:00 UTC)))]
    #[case("not a timestamp", None)]
    fn test_parse_available_end(#[case] value: &str, #[case] expected: Option<OffsetDateTime>) {
        assert_eq!(parse_available_end(value), expected);
    }
}
