//! Moscow Exchange (MOEX) market data provider.
//!
//! Covers shares, depositary receipts, exchange-traded funds, mutual funds and
//! bonds (OFZ and corporate) on the MOEX stock market (MIC `MISX`) via the
//! public ISS API (<https://iss.moex.com/iss/reference/>). No API key required;
//! current prices on the free tier are delayed by about 15 minutes, end-of-day
//! history is complete.
//!
//! Bond quotes on MOEX are quoted as a percentage of face value (`FACEVALUE`);
//! this provider converts them into clean currency prices per bond
//! (`price_pct * face_value / 100`, without accrued interest).
//!
//! ISS answers every endpoint with named tables (`{"history": {"columns": [..],
//! "data": [[..], ..]}}`), pages history 100 rows at a time and lists one row
//! per trading board. Only the regular order-book boards carry the price a
//! holder cares about; odd-lot (`SMAL`), block-trade (`EQDP`), central
//! counterparty (`EQCC`) and settlement (`SPEQ`) boards are ignored.
//!
//! Search retains exact inactive SECID/ISIN matches so historical imports can
//! resolve delisted listings. Provider-level split/consolidation lookup uses the
//! public `statistics/engines/stock/splits/{SECID}` feed (after / before).
//! Automatic split-to-activity synchronization is disabled in the app for all
//! providers; users must record split activities themselves.
//! Profiles include listing currency and optional market capitalization. ISS
//! does not supply issuer domicile, sector or industry in these responses;
//! those fields remain unknown rather than being inferred from the venue.
//! Dividends remain unsupported: the legacy security URL returns security
//! metadata, while the documented CCI dividend feed requires separate access.

use async_trait::async_trait;
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Utc};
use log::debug;
use reqwest::Client;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::time::Duration;
use urlencoding::encode;

use crate::errors::MarketDataError;
use crate::models::{
    AssetProfile, Coverage, InstrumentKind, ProviderId, ProviderInstrument, Quote, QuoteContext,
    SearchResult, SplitEvent,
};
use crate::provider::{MarketDataProvider, ProviderCapabilities, RateLimit};
use crate::registry::{RateLimitConfig, RateLimiter};

const PROVIDER_ID: &str = "MOEX";
const MIC: &str = "MISX";
const BASE_URL: &str = "https://iss.moex.com/iss";
/// Upper bound on history pages per board (100 rows each, ~40 years of
/// trading days) so a malformed cursor cannot loop forever.
const MAX_HISTORY_PAGES: usize = 100;
/// MOEX has observed UTC+3 all year since October 2014.
const MOSCOW_UTC_OFFSET_SECS: i32 = 3 * 3600;
/// End of the main trading session (18:50 Moscow time), used as the timestamp
/// of daily bars so their date is the trading date in every common timezone.
const SESSION_CLOSE: (u32, u32) = (18, 50);

/// Regular order-book boards of the shares market and their trading currency,
/// in preference order. A security trades on one of them at a time, but
/// boards change over its life (a fund can move from `TQTF` to `TQBR`, and
/// before the 2013 move to T+ settlement shares traded on the `EQ*` boards),
/// so history is merged per trading date.
const MAIN_BOARDS: &[(&str, &str)] = &[
    // T+ boards traded today.
    ("TQBR", "RUB"), // shares and depositary receipts
    ("TQTF", "RUB"), // ETFs
    ("TQIF", "RUB"), // mutual fund units
    ("TQTD", "USD"), // ETFs in USD
    ("TQTE", "EUR"), // ETFs in EUR
    ("TQTY", "CNY"), // fund units in CNY
    ("TQFD", "USD"), // fund units in USD
    ("TQFE", "EUR"), // fund units in EUR
    ("TQTH", "HKD"), // fund units in HKD
    // Retired T+ boards: listing tiers merged into TQBR, high-risk shares.
    ("TQBS", "RUB"), // A2 tier
    ("TQNL", "RUB"), // B tier
    ("TQLV", "RUB"), // V tier and depositary receipts
    ("TQNE", "RUB"), // unlisted shares
    ("TQDE", "RUB"), // D shares
    ("TQLI", "RUB"), // I shares
    ("TQBE", "EUR"), // shares in EUR
    ("TQPI", "RUB"), // high-risk shares
    ("TQPD", "USD"), // high-risk shares in USD
    ("TQPE", "EUR"), // high-risk shares in EUR
    ("TQPY", "CNY"), // high-risk shares in CNY
    ("TQPH", "HKD"), // high-risk shares in HKD
    // Retired T0 boards, the main market until 2013.
    ("EQBR", "RUB"), // A1 tier
    ("EQBS", "RUB"), // A2 tier
    ("EQNL", "RUB"), // B tier
    ("EQLV", "RUB"), // V tier and depositary receipts
    ("EQNE", "RUB"), // unlisted shares
    ("EQDE", "RUB"), // D shares
    ("EQLI", "RUB"), // I shares
    ("EQTD", "USD"), // ETFs in USD
    ("EQTU", "EUR"), // ETFs in EUR
];

/// Regular order-book boards of the bonds market (OFZ, corporate, municipal,
/// sovereign) in preference order.
const BOND_BOARDS: &[(&str, &str)] = &[
    // Active T+ boards.
    ("TQOB", "RUB"), // OFZ / government bonds
    ("TQCB", "RUB"), // corporate and municipal bonds
    ("TQOD", "USD"), // bonds in USD
    ("TQOE", "EUR"), // bonds in EUR
    ("TQOY", "CNY"), // bonds in CNY
    ("TQRD", "RUB"), // D bonds in RUB
    ("TQUD", "USD"), // D bonds in USD
    // Retired T+ boards.
    ("TQIR", "RUB"), // high-risk bonds in RUB
    ("TQIU", "USD"), // high-risk bonds in USD
    ("TQIE", "EUR"), // high-risk bonds in EUR
    ("TQIY", "CNY"), // high-risk bonds in CNY
    ("TQED", "EUR"), // D bonds in EUR
    ("TQOS", "RUB"), // A2 bonds
    ("TQNO", "RUB"), // B bonds
    ("TQOV", "RUB"), // V bonds
    ("TQNB", "RUB"), // unlisted bonds
    ("TQUS", "USD"), // unlisted bonds in USD
    // Retired T0 boards.
    ("EQOB", "RUB"),
    ("EQOS", "RUB"),
    ("EQNO", "RUB"),
    ("EQOV", "RUB"),
    ("EQNB", "RUB"),
    ("EQDB", "RUB"),
    ("EQEU", "USD"),
    ("EQEO", "EUR"),
    ("EQYO", "CNY"),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum MarketKind {
    Shares,
    Bonds,
}

impl MarketKind {
    fn iss_market(self) -> &'static str {
        match self {
            Self::Shares => "shares",
            Self::Bonds => "bonds",
        }
    }

    fn boards(self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::Shares => MAIN_BOARDS,
            Self::Bonds => BOND_BOARDS,
        }
    }
}

// ---------------------------------------------------------------------------
// ISS table model
// ---------------------------------------------------------------------------

/// One named ISS table (`iss.meta=off` form).
#[derive(Debug, Default, Deserialize)]
struct IssTable {
    #[serde(default)]
    columns: Vec<String>,
    #[serde(default)]
    data: Vec<Vec<IssCell>>,
}

// Keep number literals local to this provider. serde_json's global
// arbitrary_precision feature changes legacy Decimal deserialization elsewhere.
#[derive(Debug)]
struct IssCell {
    value: Value,
    number_literal: Option<String>,
}

impl<'de> Deserialize<'de> for IssCell {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<serde_json::value::RawValue>::deserialize(deserializer)?;
        let value: Value = serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
        let number_literal = value.is_number().then(|| raw.get().to_string());
        Ok(Self {
            value,
            number_literal,
        })
    }
}

type IssResponse = HashMap<String, IssTable>;

impl IssTable {
    fn rows(&self) -> impl Iterator<Item = IssRow<'_>> {
        self.data.iter().map(move |values| IssRow {
            table: self,
            values,
        })
    }

    fn column(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|column| column.eq_ignore_ascii_case(name))
    }
}

struct IssRow<'a> {
    table: &'a IssTable,
    values: &'a [IssCell],
}

impl<'a> IssRow<'a> {
    fn value(&self, column: &str) -> Option<&'a Value> {
        let index = self.table.column(column)?;
        self.values
            .get(index)
            .map(|cell| &cell.value)
            .filter(|value| !value.is_null())
    }

    fn text(&self, column: &str) -> Option<&'a str> {
        self.value(column)?
            .as_str()
            .map(str::trim)
            .filter(|text| !text.is_empty())
    }

    fn decimal(&self, column: &str) -> Option<Decimal> {
        match self.value(column)? {
            // Parse the JSON literal, not an f64, so 0.7941 stays 0.7941.
            Value::Number(_) => {
                let index = self.table.column(column)?;
                let literal = self.values.get(index)?.number_literal.as_deref()?;
                Decimal::from_str(literal)
                    .or_else(|_| Decimal::from_scientific(literal))
                    .ok()
            }
            Value::String(text) => Decimal::from_str(text.trim()).ok(),
            _ => None,
        }
    }

    fn int(&self, column: &str) -> Option<i64> {
        self.value(column)?.as_i64()
    }

    fn date(&self, column: &str) -> Option<NaiveDate> {
        NaiveDate::parse_from_str(self.text(column)?, "%Y-%m-%d").ok()
    }

    fn board(&self) -> Option<&'a str> {
        self.text("BOARDID")
    }
}

fn table<'a>(response: &'a IssResponse, name: &str) -> Option<&'a IssTable> {
    response.get(name)
}

// ---------------------------------------------------------------------------
// Pure helpers (unit tested)
// ---------------------------------------------------------------------------

/// ISS reports the Russian rouble under its pre-1998 code `SUR`.
fn iss_currency(code: Option<&str>) -> String {
    match code.map(|code| code.trim().to_uppercase()) {
        None => "RUB".to_string(),
        Some(code) if code.is_empty() || code == "SUR" || code == "RUR" => "RUB".to_string(),
        Some(code) => code,
    }
}

fn market_board_rank(market: MarketKind, board: &str) -> Option<usize> {
    market
        .boards()
        .iter()
        .position(|(main, _)| main.eq_ignore_ascii_case(board))
}

fn any_board_currency(board: &str) -> Option<&'static str> {
    market_board_rank(MarketKind::Shares, board)
        .map(|rank| MAIN_BOARDS[rank].1)
        .or_else(|| market_board_rank(MarketKind::Bonds, board).map(|rank| BOND_BOARDS[rank].1))
}

fn row_currency(row: &IssRow<'_>, market: MarketKind) -> String {
    let raw = match market {
        MarketKind::Bonds => row.text("FACEUNIT").or_else(|| row.text("CURRENCYID")),
        MarketKind::Shares => row.text("CURRENCYID"),
    };
    iss_currency(raw)
}

/// Return `Some(None)` for shares, `Some(Some(fv))` for bonds with a positive
/// face value, or `None` when a bond row lacks a usable `FACEVALUE`.
fn bond_face_value(row: &IssRow<'_>, market: MarketKind) -> Option<Option<Decimal>> {
    match market {
        MarketKind::Shares => Some(None),
        MarketKind::Bonds => row
            .decimal("FACEVALUE")
            .filter(|fv| *fv > Decimal::ZERO)
            .map(Some),
    }
}

/// Only Russian OFZ issues on MOEX have `SECID != ISIN` (`SU...` vs `RU...`).
fn is_ru_isin(code: &str) -> bool {
    code.len() == 12
        && code.starts_with("RU")
        && code.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// Convert a MOEX bond percentage quote into clean currency price per bond.
fn bond_clean_price(price_pct: Decimal, face_value: Decimal) -> Option<Decimal> {
    if price_pct <= Decimal::ZERO || face_value <= Decimal::ZERO {
        return None;
    }
    price_pct
        .checked_mul(face_value)?
        .checked_div(Decimal::from(100))
        .map(|d| d.normalize())
}

fn scale_optional_price(price: Option<Decimal>, face_value: Option<Decimal>) -> Option<Decimal> {
    let price = price.filter(|p| *p > Decimal::ZERO)?;
    match face_value {
        Some(fv) => bond_clean_price(price, fv),
        None => Some(price),
    }
}

/// Calendar dates of a history request. Daily bars are stamped 15:50 UTC on
/// their trading date (see `session_close_utc`), so the UTC dates of the range
/// are exactly the trading dates it covers. Converting to Moscow time instead
/// would turn a range ending late in the UTC day into the next trading day.
fn history_dates(start: DateTime<Utc>, end: DateTime<Utc>) -> (NaiveDate, NaiveDate) {
    (start.date_naive(), end.date_naive())
}

/// Rank a board for a quote: boards trading in the hinted currency first,
/// then the market's board order. `None` for boards that are not main boards.
fn board_rank(
    market: MarketKind,
    board: &str,
    currency: &str,
    currency_hint: Option<&str>,
) -> Option<(u8, usize)> {
    let rank = market_board_rank(market, board)?;
    let currency_mismatch = currency_hint.is_some_and(|hint| !hint.eq_ignore_ascii_case(currency));
    Some((u8::from(currency_mismatch), rank))
}

fn moscow() -> FixedOffset {
    FixedOffset::east_opt(MOSCOW_UTC_OFFSET_SECS).expect("valid Moscow offset")
}

fn session_close_utc(date: NaiveDate) -> DateTime<Utc> {
    let close = NaiveTime::from_hms_opt(SESSION_CLOSE.0, SESSION_CLOSE.1, 0).expect("valid time");
    moscow()
        .from_local_datetime(&date.and_time(close))
        .single()
        .expect("fixed offsets are unambiguous")
        .with_timezone(&Utc)
}

fn moscow_datetime_utc(text: &str) -> Option<DateTime<Utc>> {
    let local = NaiveDateTime::parse_from_str(text.trim(), "%Y-%m-%d %H:%M:%S").ok()?;
    moscow()
        .from_local_datetime(&local)
        .single()
        .map(|dt| dt.with_timezone(&Utc))
}

/// Rows of the `boards` table that are main boards of the shares or bonds
/// market, with their rank and market kind.
fn main_market_boards<'a>(
    boards: &'a IssTable,
) -> impl Iterator<Item = (usize, MarketKind, IssRow<'a>)> {
    boards
        .rows()
        .filter(|row| {
            row.text("engine")
                .is_none_or(|engine| engine.eq_ignore_ascii_case("stock"))
        })
        .filter_map(|row| {
            let market = match row.text("market") {
                None => MarketKind::Shares,
                Some(m) if m.eq_ignore_ascii_case("shares") => MarketKind::Shares,
                Some(m) if m.eq_ignore_ascii_case("bonds") => MarketKind::Bonds,
                Some(_) => return None,
            };
            let rank = market_board_rank(market, row.text("boardid")?)?;
            Some((rank, market, row))
        })
}

/// Main boards of the shares or bonds market whose history overlaps `[from, till]`.
fn history_boards(
    boards: &IssTable,
    from: NaiveDate,
    till: NaiveDate,
) -> Vec<(MarketKind, String)> {
    let mut selected: Vec<(usize, MarketKind, String)> = main_market_boards(boards)
        .filter_map(|(rank, market, row)| {
            let board = row.text("boardid")?;
            // Missing bounds mean ISS has no history there yet: skip.
            let history_from = row.date("history_from")?;
            let history_till = row.date("history_till")?;
            (history_from <= till && history_till >= from)
                .then(|| (rank, market, board.to_uppercase()))
        })
        .collect();
    selected.sort();
    selected.dedup_by(|a, b| a.1 == b.1 && a.2 == b.2);
    selected
        .into_iter()
        .map(|(_, market, board)| (market, board))
        .collect()
}

/// Next `start` offset from a `history.cursor` table, if more pages remain.
fn next_history_start(cursor: Option<&IssTable>) -> Option<i64> {
    let row = cursor?.rows().next()?;
    let index = row.int("INDEX")?;
    let total = row.int("TOTAL")?;
    let page_size = row.int("PAGESIZE")?;
    let next = index + page_size;
    (page_size > 0 && next < total).then_some(next)
}

/// Merge history rows into one bar per trading date, picking the best-ranked
/// main board that has a price. `CLOSE` is empty on days without trades;
/// `LEGALCLOSEPRICE` (the official closing price) fills in when present.
fn merge_history_rows<'a>(
    rows: impl Iterator<Item = IssRow<'a>>,
    market: MarketKind,
    currency_hint: Option<&str>,
    merged: &mut BTreeMap<NaiveDate, ((u8, usize), Quote)>,
) {
    for row in rows {
        let (Some(board), Some(date)) = (row.board(), row.date("TRADEDATE")) else {
            continue;
        };
        let Some(face_value) = bond_face_value(&row, market) else {
            continue;
        };
        let raw_close = row
            .decimal("CLOSE")
            .or_else(|| row.decimal("LEGALCLOSEPRICE"));
        let Some(close) = scale_optional_price(raw_close, face_value) else {
            continue;
        };
        let currency = row_currency(&row, market);
        let Some(rank) = board_rank(market, board, &currency, currency_hint) else {
            continue;
        };
        if merged
            .get(&date)
            .is_some_and(|(existing, _)| *existing <= rank)
        {
            continue;
        }
        let quote = Quote {
            timestamp: session_close_utc(date),
            open: scale_optional_price(row.decimal("OPEN"), face_value),
            high: scale_optional_price(row.decimal("HIGH"), face_value),
            low: scale_optional_price(row.decimal("LOW"), face_value),
            close,
            volume: row.decimal("VOLUME"),
            currency,
            source: PROVIDER_ID.to_string(),
        };
        merged.insert(date, (rank, quote));
    }
}

/// Build the latest quote from the `securities` and `marketdata` tables of
/// `engines/stock/markets/{shares|bonds}/securities/{SECID}`.
///
/// Uses the last trade (`LAST`), then the current official price
/// (`LCURRENTPRICE`), and before the first trade of the day the previous
/// close (`PREVPRICE`) stamped with its own date. For bonds, percentage quotes
/// are converted into clean currency prices using `FACEVALUE`.
fn latest_quote_from_tables(
    securities: &IssTable,
    marketdata: &IssTable,
    market: MarketKind,
    currency_hint: Option<&str>,
) -> Option<Quote> {
    let board_info: HashMap<String, IssRow<'_>> = securities
        .rows()
        .filter_map(|row| Some((row.board()?.to_uppercase(), row)))
        .collect();

    let mut best: Option<((u8, usize), Quote)> = None;
    for row in marketdata.rows() {
        let Some(board) = row.board() else {
            continue;
        };
        let Some(security) = board_info.get(&board.to_uppercase()) else {
            continue;
        };
        let currency = row_currency(security, market);
        let Some(rank) = board_rank(market, board, &currency, currency_hint) else {
            continue;
        };
        let Some(face_value) = bond_face_value(security, market) else {
            continue;
        };

        let raw_live = row.decimal("LAST").or_else(|| row.decimal("LCURRENTPRICE"));
        let quote = match scale_optional_price(raw_live, face_value) {
            Some(close) => Quote {
                timestamp: row
                    .text("SYSTIME")
                    .and_then(moscow_datetime_utc)
                    .unwrap_or_else(Utc::now),
                open: scale_optional_price(row.decimal("OPEN"), face_value),
                high: scale_optional_price(row.decimal("HIGH"), face_value),
                low: scale_optional_price(row.decimal("LOW"), face_value),
                close,
                volume: row.decimal("VOLTODAY"),
                currency,
                source: PROVIDER_ID.to_string(),
            },
            None => {
                let Some(close) = scale_optional_price(security.decimal("PREVPRICE"), face_value)
                else {
                    continue;
                };
                let Some(date) = security.date("PREVDATE") else {
                    continue;
                };
                Quote {
                    timestamp: session_close_utc(date),
                    open: None,
                    high: None,
                    low: None,
                    close,
                    volume: None,
                    currency,
                    source: PROVIDER_ID.to_string(),
                }
            }
        };

        if best.as_ref().is_none_or(|(existing, _)| rank < *existing) {
            best = Some((rank, quote));
        }
    }
    best.map(|(_, quote)| quote)
}

/// Map an ISS security `type` to Wealthfolio's search asset types.
fn asset_type_for(iss_type: &str) -> &'static str {
    if iss_type.ends_with("_bond") || iss_type == "bond" {
        return "BOND";
    }
    match iss_type {
        "exchange_ppif" | "etf_ppif" => "ETF",
        "public_ppif" | "interval_ppif" | "private_ppif" | "stock_mortgage" => "MUTUALFUND",
        _ => "EQUITY",
    }
}

fn search_results_from_table(securities: &IssTable, query: &str) -> Vec<SearchResult> {
    securities
        .rows()
        .filter(|row| {
            row.int("is_traded") == Some(1)
                || row
                    .text("secid")
                    .is_some_and(|secid| secid.eq_ignore_ascii_case(query.trim()))
                || row
                    .text("isin")
                    .is_some_and(|isin| isin.eq_ignore_ascii_case(query.trim()))
        })
        .filter_map(|row| {
            let board = row.text("primary_boardid")?;
            let currency = any_board_currency(board)?;
            let secid = row.text("secid")?;
            let name = row
                .text("name")
                .or_else(|| row.text("shortname"))
                .unwrap_or(secid);
            let asset_type = asset_type_for(row.text("type").unwrap_or_default());
            Some(
                SearchResult::new(secid.to_string(), name.to_string(), "MOEX", asset_type)
                    .with_exchange_mic(MIC)
                    .with_exchange_name("Moscow Exchange")
                    .with_currency(currency)
                    .with_data_source(PROVIDER_ID),
            )
        })
        .collect()
}

/// Resolve an ISIN or SECID query from a bond `securities` table into its SECID.
fn extract_matching_bond_secid(securities: &IssTable, query: &str) -> Option<String> {
    let needle = query.trim();
    securities
        .rows()
        .filter(|row| {
            row.text("isin")
                .is_some_and(|isin| isin.eq_ignore_ascii_case(needle))
                || row
                    .text("secid")
                    .is_some_and(|secid| secid.eq_ignore_ascii_case(needle))
        })
        .filter_map(|row| {
            let secid = normalize_secid(row.text("secid")?).ok()?;
            let board_rank = row
                .text("primary_boardid")
                .and_then(|board| market_board_rank(MarketKind::Bonds, board))
                .unwrap_or(usize::MAX);
            let traded_rank = u8::from(row.int("is_traded") != Some(1));
            Some(((traded_rank, board_rank), secid))
        })
        .min_by_key(|(rank, _)| *rank)
        .map(|(_, secid)| secid)
}

fn split_events(
    splits: &IssTable,
    secid: &str,
    from: NaiveDate,
    till: NaiveDate,
) -> Vec<SplitEvent> {
    let mut events = BTreeMap::new();
    for row in splits.rows() {
        if !row
            .text("secid")
            .is_some_and(|symbol| symbol.eq_ignore_ascii_case(secid))
        {
            continue;
        }
        let (Some(date), Some(before), Some(after)) = (
            row.date("tradedate"),
            row.decimal("before"),
            row.decimal("after"),
        ) else {
            continue;
        };
        if date < from || date > till || before <= Decimal::ZERO || after <= Decimal::ZERO {
            continue;
        }
        if let Some(ratio) = after
            .checked_div(before)
            .filter(|ratio| *ratio > Decimal::ZERO)
        {
            events.insert(date, SplitEvent { date, ratio });
        }
    }
    events.into_values().collect()
}

fn profile_from_description(description: &IssTable) -> Option<AssetProfile> {
    let fields: HashMap<String, &str> = description
        .rows()
        .filter_map(|row| Some((row.text("name")?.to_uppercase(), row.text("value")?)))
        .collect();
    let name = fields.get("NAME").or_else(|| fields.get("SHORTNAME"))?;

    let mut profile = AssetProfile {
        source: Some(PROVIDER_ID.to_string()),
        name: Some((*name).to_string()),
        quote_type: fields
            .get("TYPE")
            .map(|iss_type| asset_type_for(iss_type).to_string()),
        exchange: Some("MOEX".to_string()),
        ..Default::default()
    };
    if let Some(isin) = fields.get("ISIN") {
        profile = profile.isin(*isin);
    }
    if profile.quote_type.as_deref() == Some("BOND") {
        if let Some(faceunit) = fields.get("FACEUNIT") {
            profile.currency = Some(iss_currency(Some(*faceunit)));
        }
    }
    Some(profile)
}

/// ISS security codes are upper-case ASCII letters, digits and a few
/// separators. Rejecting anything else keeps user input out of the URL path.
fn normalize_secid(symbol: &str) -> Result<String, MarketDataError> {
    let secid = symbol.trim().to_uppercase();
    let valid = !secid.is_empty()
        && secid.len() <= 51
        && secid
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    if valid {
        Ok(secid)
    } else {
        Err(MarketDataError::SymbolNotFound(symbol.to_string()))
    }
}

fn secid_and_market_from_instrument(
    instrument: &ProviderInstrument,
) -> Result<(String, MarketKind), MarketDataError> {
    match instrument {
        ProviderInstrument::EquitySymbol { symbol } => {
            Ok((normalize_secid(symbol)?, MarketKind::Shares))
        }
        ProviderInstrument::BondIsin { isin } => Ok((normalize_secid(isin)?, MarketKind::Bonds)),
        other => Err(MarketDataError::UnsupportedAssetType(format!(
            "{:?}",
            other
        ))),
    }
}

fn currency_hint(context: &QuoteContext) -> Option<String> {
    context
        .currency_hint
        .as_ref()
        .map(|currency| currency.to_uppercase())
}

// ---------------------------------------------------------------------------
// Provider
// ---------------------------------------------------------------------------

pub struct MoexProvider {
    client: Client,
    request_limiter: RateLimiter,
}

impl Default for MoexProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl MoexProvider {
    pub fn new() -> Self {
        let client = crate::provider::http_client_builder()
            .build()
            .unwrap_or_else(|_| wealthfolio_http::client());
        let request_limiter = RateLimiter::new();
        let provider_id: ProviderId = Cow::Borrowed(PROVIDER_ID);
        // History pagination issues several requests per sync; meter each one.
        request_limiter.configure(
            &provider_id,
            RateLimitConfig {
                requests_per_minute: 120,
                burst_capacity: 4.0,
            },
        );
        Self {
            client,
            request_limiter,
        }
    }

    async fn get_json(&self, path_and_query: &str) -> Result<IssResponse, MarketDataError> {
        let provider_id: ProviderId = Cow::Borrowed(PROVIDER_ID);
        self.request_limiter.acquire(&provider_id).await;
        let url = format!("{}/{}", BASE_URL, path_and_query);
        debug!("MOEX GET {}", url);
        let response = self.client.get(&url).send().await.map_err(|e| {
            if e.is_timeout() {
                MarketDataError::Timeout {
                    provider: PROVIDER_ID.to_string(),
                }
            } else {
                MarketDataError::ProviderError {
                    provider: PROVIDER_ID.to_string(),
                    message: format!("HTTP request failed: {}", e),
                }
            }
        })?;
        if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return Err(MarketDataError::RateLimited {
                provider: PROVIDER_ID.to_string(),
            });
        }
        if !response.status().is_success() {
            return Err(MarketDataError::ProviderError {
                provider: PROVIDER_ID.to_string(),
                message: format!("HTTP {}", response.status()),
            });
        }
        response.json::<IssResponse>().await.map_err(|error| {
            if error.is_timeout() {
                MarketDataError::Timeout {
                    provider: PROVIDER_ID.to_string(),
                }
            } else {
                MarketDataError::ProviderError {
                    provider: PROVIDER_ID.to_string(),
                    message: format!("JSON parse error: {}", error),
                }
            }
        })
    }

    async fn resolve_bond_secid(&self, query: &str) -> Result<Option<String>, MarketDataError> {
        let response = self
            .get_json(&format!(
                "securities.json?iss.meta=off&q={}&engine=stock&market=bonds&limit=10\
                 &securities.columns=secid,isin,is_traded,primary_boardid",
                encode(query)
            ))
            .await?;
        Ok(table(&response, "securities")
            .and_then(|securities| extract_matching_bond_secid(securities, query)))
    }

    async fn fetch_latest_quote_on_market(
        &self,
        secid: &str,
        market: MarketKind,
        currency_hint: Option<&str>,
    ) -> Result<(Option<Quote>, bool), MarketDataError> {
        let sec_cols = match market {
            MarketKind::Shares => "SECID,BOARDID,PREVPRICE,PREVDATE,CURRENCYID",
            MarketKind::Bonds => "SECID,BOARDID,PREVPRICE,PREVDATE,CURRENCYID,FACEVALUE,FACEUNIT",
        };
        let response = self
            .get_json(&format!(
                "engines/stock/markets/{}/securities/{}.json?iss.meta=off\
                 &iss.only=securities,marketdata\
                 &securities.columns={}\
                 &marketdata.columns=SECID,BOARDID,LAST,LCURRENTPRICE,OPEN,HIGH,LOW,VOLTODAY,SYSTIME",
                market.iss_market(),
                encode(secid),
                sec_cols
            ))
            .await?;
        let empty = IssTable::default();
        let securities = table(&response, "securities").unwrap_or(&empty);
        let marketdata = table(&response, "marketdata").unwrap_or(&empty);
        let found = !securities.data.is_empty();
        Ok((
            latest_quote_from_tables(securities, marketdata, market, currency_hint),
            found,
        ))
    }
}

#[async_trait]
impl MarketDataProvider for MoexProvider {
    fn id(&self) -> &'static str {
        PROVIDER_ID
    }

    fn priority(&self) -> u8 {
        14
    }

    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            instrument_kinds: &[InstrumentKind::Equity, InstrumentKind::Bond],
            coverage: Coverage::moex(),
            supports_latest: true,
            supports_historical: true,
            supports_search: true,
            supports_profile: true,
            supports_dividends: false,
        }
    }

    fn rate_limit(&self) -> RateLimit {
        RateLimit {
            requests_per_minute: 60,
            max_concurrency: 2,
            min_delay: Duration::from_millis(250),
        }
    }

    async fn get_latest_quote(
        &self,
        context: &QuoteContext,
        instrument: ProviderInstrument,
    ) -> Result<Quote, MarketDataError> {
        let (secid, primary_market) = secid_and_market_from_instrument(&instrument)?;
        let hint = currency_hint(context);
        let (quote, mut found) = self
            .fetch_latest_quote_on_market(&secid, primary_market, hint.as_deref())
            .await?;
        if let Some(quote) = quote {
            return Ok(quote);
        }
        if !found && primary_market == MarketKind::Shares {
            let (bond_quote, bond_found) = self
                .fetch_latest_quote_on_market(&secid, MarketKind::Bonds, hint.as_deref())
                .await?;
            if let Some(quote) = bond_quote {
                return Ok(quote);
            }
            found = bond_found;
        }
        if !found && is_ru_isin(&secid) {
            if let Some(resolved) = self
                .resolve_bond_secid(&secid)
                .await?
                .filter(|resolved| resolved != &secid)
            {
                if let (Some(quote), _) = self
                    .fetch_latest_quote_on_market(&resolved, MarketKind::Bonds, hint.as_deref())
                    .await?
                {
                    return Ok(quote);
                }
            }
        }
        Err(MarketDataError::SymbolNotFound(format!(
            "{}@{}",
            secid, MIC
        )))
    }

    async fn get_historical_quotes(
        &self,
        context: &QuoteContext,
        instrument: ProviderInstrument,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<Quote>, MarketDataError> {
        let (mut secid, _) = secid_and_market_from_instrument(&instrument)?;
        let (from, till) = history_dates(start, end);
        if from > till {
            return Ok(Vec::new());
        }

        let boards_url = |id: &str| {
            format!(
                "securities/{}.json?iss.meta=off&iss.only=boards\
                 &boards.columns=boardid,market,engine,history_from,history_till",
                encode(id)
            )
        };
        let mut boards_response = self.get_json(&boards_url(&secid)).await?;
        let empty = IssTable::default();
        if main_market_boards(table(&boards_response, "boards").unwrap_or(&empty))
            .next()
            .is_none()
            && is_ru_isin(&secid)
        {
            if let Some(resolved) = self
                .resolve_bond_secid(&secid)
                .await?
                .filter(|resolved| resolved != &secid)
            {
                secid = resolved;
                boards_response = self.get_json(&boards_url(&secid)).await?;
            }
        }
        let board_table = table(&boards_response, "boards").unwrap_or(&empty);
        let boards = history_boards(board_table, from, till);
        if boards.is_empty() {
            // A listed security without history in the range (e.g. today's bar
            // before ISS publishes it) is not a missing symbol.
            return Err(if main_market_boards(board_table).next().is_some() {
                MarketDataError::NoDataForRange
            } else {
                MarketDataError::SymbolNotFound(format!("{}@{}", secid, MIC))
            });
        }

        let hint = currency_hint(context);
        let mut merged = BTreeMap::new();
        for (market, board) in boards {
            let cols = match market {
                MarketKind::Shares => {
                    "BOARDID,TRADEDATE,OPEN,HIGH,LOW,CLOSE,LEGALCLOSEPRICE,VOLUME,CURRENCYID"
                }
                MarketKind::Bonds => {
                    "BOARDID,TRADEDATE,OPEN,HIGH,LOW,CLOSE,LEGALCLOSEPRICE,VOLUME,CURRENCYID,FACEVALUE,FACEUNIT"
                }
            };
            let mut start_offset = 0_i64;
            for _ in 0..MAX_HISTORY_PAGES {
                let page = self
                    .get_json(&format!(
                        "history/engines/stock/markets/{}/boards/{}/securities/{}.json\
                         ?iss.meta=off&iss.only=history,history.cursor&from={}&till={}&start={}\
                         &history.columns={}",
                        market.iss_market(),
                        encode(&board),
                        encode(&secid),
                        from.format("%Y-%m-%d"),
                        till.format("%Y-%m-%d"),
                        start_offset,
                        cols
                    ))
                    .await?;
                if let Some(history) = table(&page, "history") {
                    merge_history_rows(history.rows(), market, hint.as_deref(), &mut merged);
                }
                match next_history_start(table(&page, "history.cursor")) {
                    Some(next) => start_offset = next,
                    None => break,
                }
            }
        }

        Ok(merged.into_values().map(|(_, quote)| quote).collect())
    }

    async fn search(&self, query: &str) -> Result<Vec<SearchResult>, MarketDataError> {
        let query = query.trim();
        if query.is_empty() {
            return Ok(Vec::new());
        }
        let response = self
            .get_json(&format!(
                "securities.json?iss.meta=off&q={}&engine=stock&limit=100\
                 &securities.columns=secid,shortname,name,isin,is_traded,type,primary_boardid",
                encode(query)
            ))
            .await?;
        Ok(table(&response, "securities")
            .map(|securities| search_results_from_table(securities, query))
            .unwrap_or_default())
    }

    async fn get_splits(
        &self,
        _context: &QuoteContext,
        instrument: ProviderInstrument,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<SplitEvent>, MarketDataError> {
        let (secid, market) = secid_and_market_from_instrument(&instrument)?;
        if market == MarketKind::Bonds {
            return Ok(Vec::new());
        }
        let response = self
            .get_json(&format!(
                "statistics/engines/stock/splits/{}.json?iss.meta=off&iss.only=splits",
                encode(&secid)
            ))
            .await?;
        Ok(table(&response, "splits")
            .map(|splits| split_events(splits, &secid, start.date_naive(), end.date_naive()))
            .unwrap_or_default())
    }

    async fn get_profile(&self, symbol: &str) -> Result<AssetProfile, MarketDataError> {
        // The registry may pass "MISX:SECID" or a bare SECID/ISIN.
        let bare = symbol
            .split_once(':')
            .map(|(_, secid)| secid)
            .unwrap_or(symbol);
        let mut secid = normalize_secid(bare)?;
        let profile_url = |id: &str| {
            format!(
                "securities/{}.json?iss.meta=off&iss.only=description,boards\
                 &description.columns=name,value&boards.columns=boardid,market,engine,is_primary,currencyid",
                encode(id)
            )
        };
        let mut response = self.get_json(&profile_url(&secid)).await?;
        if table(&response, "description")
            .and_then(profile_from_description)
            .is_none()
            && is_ru_isin(&secid)
        {
            if let Some(resolved) = self
                .resolve_bond_secid(&secid)
                .await?
                .filter(|resolved| resolved != &secid)
            {
                secid = resolved;
                response = self.get_json(&profile_url(&secid)).await?;
            }
        }
        let mut profile = table(&response, "description")
            .and_then(profile_from_description)
            .ok_or_else(|| MarketDataError::SymbolNotFound(format!("{}@{}", secid, MIC)))?;
        if profile.currency.is_none() {
            if let Some(boards) = table(&response, "boards") {
                profile.currency = main_market_boards(boards)
                    .min_by_key(|(rank, _, row)| (row.int("is_primary") != Some(1), *rank))
                    .map(|(_, _, row)| iss_currency(row.text("currencyid")));
            }
        }
        if profile.quote_type.as_deref() != Some("BOND") {
            let market = self.get_json(&format!(
                "engines/stock/markets/shares/securities/{}.json?iss.meta=off&iss.only=marketdata&marketdata.columns=BOARDID,ISSUECAPITALIZATION",
                encode(&secid)
            )).await;
            // Optional enrichment must not discard the security's identity on failure.
            if let Ok(market) = market {
                profile.market_cap = table(&market, "marketdata").and_then(|rows| {
                    rows.rows()
                        .filter_map(|row| {
                            Some((
                                market_board_rank(MarketKind::Shares, row.board()?)?,
                                row.decimal("ISSUECAPITALIZATION")?,
                            ))
                        })
                        .filter(|(_, value)| *value > Decimal::ZERO)
                        .min_by_key(|(rank, _)| *rank)
                        .and_then(|(_, value)| value.to_f64())
                });
            }
        }
        Ok(profile)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::InstrumentId;
    use std::sync::Arc;

    fn parse(json: &str) -> IssResponse {
        serde_json::from_str(json).expect("fixture parses")
    }

    fn context(currency: Option<&str>) -> QuoteContext {
        QuoteContext {
            instrument: InstrumentId::Equity {
                ticker: Arc::from("AFLT"),
                mic: Some(Cow::Borrowed(MIC)),
            },
            identifiers: Default::default(),
            overrides: None,
            currency_hint: currency.map(|c| Cow::Owned(c.to_string())),
            preferred_provider: None,
            bond_metadata: None,
            custom_provider_code: None,
        }
    }

    // Trimmed real ISS response for AFLT, 2020-02-25/26: TQBR plus the
    // odd-lot (SMAL) and settlement (SPEQ) boards that must be ignored.
    const HISTORY_ALL_BOARDS: &str = r#"{
        "history": {
            "columns": ["BOARDID","TRADEDATE","OPEN","HIGH","LOW","CLOSE","LEGALCLOSEPRICE","VOLUME","CURRENCYID"],
            "data": [
                ["SMAL","2020-02-25",113.06,113.2,109.82,109.82,null,37,"SUR"],
                ["SPEQ","2020-02-25",null,null,null,null,null,0,"SUR"],
                ["TQBR","2020-02-25",112.5,113.86,109.5,109.8,109.8,17019110,"SUR"],
                ["SMAL","2020-02-26",107,108.24,105.8,108.24,null,6,"SUR"],
                ["TQBR","2020-02-26",109,109,104.58,108.22,108.22,18743020,"SUR"]
            ]
        },
        "history.cursor": {"columns": ["INDEX","TOTAL","PAGESIZE"], "data": [[0,5,100]]}
    }"#;

    #[test]
    fn provider_identity_and_capabilities() {
        let provider = MoexProvider::new();
        assert_eq!(provider.id(), "MOEX");
        let caps = provider.capabilities();
        assert!(caps.supports_latest && caps.supports_historical);
        assert!(caps.supports_search && caps.supports_profile);
        assert!(!caps.supports_dividends);
        assert!(caps.supports_instrument(&context(None).instrument));
        assert!(caps.supports_instrument(&InstrumentId::Bond {
            isin: Arc::from("RU000A103MX5"),
        }));
        let xpar = InstrumentId::Equity {
            ticker: Arc::from("AFLT"),
            mic: Some(Cow::Borrowed("XPAR")),
        };
        assert!(!caps.supports_instrument(&xpar));
    }

    #[test]
    fn history_keeps_only_main_board_and_maps_sur_to_rub() {
        let response = parse(HISTORY_ALL_BOARDS);
        let mut merged = BTreeMap::new();
        merge_history_rows(
            response["history"].rows(),
            MarketKind::Shares,
            Some("RUB"),
            &mut merged,
        );
        let quotes: Vec<Quote> = merged.into_values().map(|(_, q)| q).collect();

        assert_eq!(quotes.len(), 2);
        assert_eq!(quotes[0].close, Decimal::from_str("109.8").unwrap());
        assert_eq!(quotes[1].close, Decimal::from_str("108.22").unwrap());
        assert_eq!(quotes[1].low, Some(Decimal::from_str("104.58").unwrap()));
        assert_eq!(quotes[1].volume, Some(Decimal::from(18_743_020)));
        assert!(quotes
            .iter()
            .all(|q| q.currency == "RUB" && q.source == "MOEX"));
        // 18:50 Moscow = 15:50 UTC on the trading date.
        assert_eq!(
            quotes[0].timestamp,
            Utc.with_ymd_and_hms(2020, 2, 25, 15, 50, 0).unwrap()
        );
    }

    #[test]
    fn history_uses_legal_close_when_no_trades() {
        let response = parse(
            r#"{"history": {
                "columns": ["BOARDID","TRADEDATE","CLOSE","LEGALCLOSEPRICE","CURRENCYID"],
                "data": [
                    ["TQBR","2022-03-01",null,251.3,"SUR"],
                    ["TQBR","2022-03-02",null,null,"SUR"]
                ]}}"#,
        );
        let mut merged = BTreeMap::new();
        merge_history_rows(
            response["history"].rows(),
            MarketKind::Shares,
            None,
            &mut merged,
        );
        assert_eq!(merged.len(), 1);
        let (_, quote) = merged.values().next().unwrap();
        assert_eq!(quote.close, Decimal::from_str("251.3").unwrap());
    }

    #[test]
    fn bond_history_converts_percent_of_face_value_to_clean_price() {
        let response = parse(
            r#"{"history": {
                "columns": ["BOARDID","TRADEDATE","OPEN","HIGH","LOW","CLOSE","LEGALCLOSEPRICE","VOLUME","CURRENCYID","FACEVALUE"],
                "data": [
                    ["TQOB","2026-12-25",81.5,82.0,81.0,81.749,81.599,1000,"SUR",1526.35],
                    ["TQOB","2026-12-26",null,null,null,80.43,null,500,"SUR",1000]
                ]}}"#,
        );
        let mut merged = BTreeMap::new();
        merge_history_rows(
            response["history"].rows(),
            MarketKind::Bonds,
            Some("RUB"),
            &mut merged,
        );
        let quotes: Vec<Quote> = merged.into_values().map(|(_, q)| q).collect();
        assert_eq!(quotes.len(), 2);
        assert_eq!(quotes[0].close, Decimal::from_str("1247.7758615").unwrap());
        assert_eq!(quotes[1].close, Decimal::from_str("804.3").unwrap());
        assert_eq!(quotes[1].currency, "RUB");
    }

    #[test]
    fn history_prefers_board_in_hinted_currency() {
        let response = parse(
            r#"{"history": {
                "columns": ["BOARDID","TRADEDATE","CLOSE","CURRENCYID"],
                "data": [
                    ["TQTF","2024-05-02",8.1,"SUR"],
                    ["TQTD","2024-05-02",0.088,"USD"]
                ]}}"#,
        );
        let mut usd = BTreeMap::new();
        merge_history_rows(
            response["history"].rows(),
            MarketKind::Shares,
            Some("USD"),
            &mut usd,
        );
        assert_eq!(usd.values().next().unwrap().1.currency, "USD");

        let mut rub = BTreeMap::new();
        merge_history_rows(
            response["history"].rows(),
            MarketKind::Shares,
            Some("RUB"),
            &mut rub,
        );
        assert_eq!(rub.values().next().unwrap().1.currency, "RUB");
    }

    #[test]
    fn history_cursor_pages_until_total() {
        let first = parse(
            r#"{"history.cursor": {"columns": ["INDEX","TOTAL","PAGESIZE"], "data": [[0,145,100]]}}"#,
        );
        assert_eq!(next_history_start(first.get("history.cursor")), Some(100));
        let last = parse(
            r#"{"history.cursor": {"columns": ["INDEX","TOTAL","PAGESIZE"], "data": [[100,145,100]]}}"#,
        );
        assert_eq!(next_history_start(last.get("history.cursor")), None);
        assert_eq!(next_history_start(None), None);
    }

    #[test]
    fn history_boards_follow_board_moves_and_skip_odd_lots() {
        // TMOS moved from TQTF to TQBR in June 2026.
        let response = parse(
            r#"{"boards": {
                "columns": ["boardid","market","engine","history_from","history_till"],
                "data": [
                    ["TQTF","shares","stock","2020-08-26","2026-06-19"],
                    ["TQBR","shares","stock","2026-06-22","2026-09-23"],
                    ["SMAL","shares","stock","2020-08-26","2026-09-23"],
                    ["TQDP","shares","stock",null,null],
                    ["RPMA","repo","stock","2020-08-26","2026-09-23"]
                ]}}"#,
        );
        let boards = &response["boards"];
        let date = |s: &str| NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap();
        assert_eq!(
            history_boards(boards, date("2026-01-01"), date("2026-09-01")),
            vec![
                (MarketKind::Shares, "TQBR".to_string()),
                (MarketKind::Shares, "TQTF".to_string()),
            ]
        );
        assert_eq!(
            history_boards(boards, date("2021-01-01"), date("2021-12-31")),
            vec![(MarketKind::Shares, "TQTF".to_string())]
        );
        assert!(history_boards(boards, date("2010-01-01"), date("2010-12-31")).is_empty());
    }

    #[test]
    fn history_boards_tell_listed_share_without_range_history() {
        let response = parse(
            r#"{"boards": {
                "columns": ["boardid","market","engine","history_from","history_till"],
                "data": [
                    ["TQBR","shares","stock","2013-03-25","2026-10-29"],
                    ["SMAL","shares","stock","2008-05-22","2026-10-29"]
                ]}}"#,
        );
        let boards = &response["boards"];
        let date = |s: &str| NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap();
        // Today's bar is not in ISS history yet: no boards, but still listed.
        assert!(history_boards(boards, date("2026-10-30"), date("2026-10-30")).is_empty());
        assert!(main_market_boards(boards).next().is_some());

        let response = parse(
            r#"{"boards": {
                "columns": ["boardid","market","engine","history_from","history_till"],
                "data": [["SMAL","shares","stock","2008-05-22","2026-10-29"]]}}"#,
        );
        assert!(main_market_boards(&response["boards"]).next().is_none());
    }

    #[test]
    fn history_boards_include_retired_regular_boards() {
        // HYDR before the 2013 move to T+ settlement, trimmed real ISS boards.
        let response = parse(
            r#"{"boards": {
                "columns": ["boardid","market","engine","history_from","history_till"],
                "data": [
                    ["TQBR","shares","stock","2013-03-25","2026-10-29"],
                    ["EQBR","shares","stock","2008-08-22","2013-08-30"],
                    ["EQNL","shares","stock","2008-06-03","2008-08-21"],
                    ["SMAL","shares","stock","2008-05-22","2026-10-29"],
                    ["EQDP","shares","stock","2011-12-12","2019-03-01"],
                    ["EQCC","shares","stock","2010-02-15","2011-05-27"]
                ]}}"#,
        );
        let boards = &response["boards"];
        let date = |s: &str| NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap();
        assert_eq!(
            history_boards(boards, date("2008-01-01"), date("2010-12-31")),
            vec![
                (MarketKind::Shares, "EQBR".to_string()),
                (MarketKind::Shares, "EQNL".to_string()),
            ]
        );
        // While both boards traded in 2013, the T+ board wins each date.
        assert_eq!(
            history_boards(boards, date("2013-06-01"), date("2013-06-30")),
            vec![
                (MarketKind::Shares, "TQBR".to_string()),
                (MarketKind::Shares, "EQBR".to_string()),
            ]
        );
        let response = parse(
            r#"{"history": {
                "columns": ["BOARDID","TRADEDATE","CLOSE","CURRENCYID"],
                "data": [
                    ["EQBR","2013-06-03",0.98,"SUR"],
                    ["TQBR","2013-06-03",0.97,"SUR"]
                ]}}"#,
        );
        let mut merged = BTreeMap::new();
        merge_history_rows(
            response["history"].rows(),
            MarketKind::Shares,
            Some("RUB"),
            &mut merged,
        );
        assert_eq!(
            merged.values().next().unwrap().1.close,
            Decimal::from_str("0.97").unwrap()
        );
    }

    #[test]
    fn history_dates_stay_on_the_utc_calendar() {
        // A one-day request spanning the whole UTC day is still one trading
        // date, although its end is already the next day in Moscow.
        let start = Utc.with_ymd_and_hms(2026, 10, 27, 0, 0, 0).unwrap();
        let end = Utc.with_ymd_and_hms(2026, 10, 27, 23, 59, 59).unwrap();
        let day = NaiveDate::from_ymd_opt(2026, 10, 27).unwrap();
        assert_eq!(history_dates(start, end), (day, day));
        // The bar of that date falls inside the requested UTC range.
        assert_eq!(session_close_utc(day).date_naive(), day);
    }

    #[test]
    fn latest_quote_prefers_last_trade_on_main_board() {
        let response = parse(
            r#"{
            "securities": {"columns": ["SECID","BOARDID","PREVPRICE","PREVDATE","CURRENCYID"],
                "data": [["AFLT","SMAL",31.83,"2026-09-23","SUR"],["AFLT","TQBR",33.01,"2026-09-23","SUR"]]},
            "marketdata": {"columns": ["SECID","BOARDID","LAST","LCURRENTPRICE","OPEN","HIGH","LOW","VOLTODAY","SYSTIME"],
                "data": [["AFLT","SMAL",31.72,null,31.72,31.72,31.72,1,"2026-09-24 19:16:23"],
                         ["AFLT","TQBR",32.85,32.83,33.01,33.05,32.52,7821500,"2026-09-24 19:27:44"]]}
            }"#,
        );
        let quote = latest_quote_from_tables(
            &response["securities"],
            &response["marketdata"],
            MarketKind::Shares,
            Some("RUB"),
        )
        .unwrap();
        assert_eq!(quote.close, Decimal::from_str("32.85").unwrap());
        assert_eq!(quote.currency, "RUB");
        assert_eq!(quote.volume, Some(Decimal::from(7_821_500)));
        assert_eq!(
            quote.timestamp,
            Utc.with_ymd_and_hms(2026, 9, 24, 16, 27, 44).unwrap()
        );
    }

    #[test]
    fn latest_bond_quote_scales_by_face_value() {
        let response = parse(
            r#"{
            "securities": {"columns": ["SECID","BOARDID","PREVPRICE","PREVDATE","CURRENCYID","FACEVALUE","FACEUNIT"],
                "data": [["SU52004RMFS7","TQOB",82,"2026-12-29","SUR",1527.23,"SUR"]]},
            "marketdata": {"columns": ["SECID","BOARDID","LAST","LCURRENTPRICE","OPEN","HIGH","LOW","VOLTODAY","SYSTIME"],
                "data": [["SU52004RMFS7","TQOB",81.8,81.845,82.202,82.202,81.009,4887,"2026-12-30 23:50:37"]]}
            }"#,
        );
        let quote = latest_quote_from_tables(
            &response["securities"],
            &response["marketdata"],
            MarketKind::Bonds,
            Some("RUB"),
        )
        .unwrap();
        assert_eq!(quote.close, Decimal::from_str("1249.27414").unwrap());
        assert_eq!(quote.open, Some(Decimal::from_str("1255.4136046").unwrap()));
        assert_eq!(quote.low, Some(Decimal::from_str("1237.1937507").unwrap()));
        assert_eq!(quote.currency, "RUB");
    }

    #[test]
    fn foreign_faceunit_bond_on_tqcb_uses_faceunit_currency_in_quote_and_history() {
        let latest = parse(
            r#"{
            "securities": {"columns": ["SECID","BOARDID","PREVPRICE","PREVDATE","CURRENCYID","FACEVALUE","FACEUNIT"],
                "data": [["RU000A105RH2","TQCB",82.0,"2026-12-29","SUR",1000,"USD"]]},
            "marketdata": {"columns": ["SECID","BOARDID","LAST","LCURRENTPRICE","OPEN","HIGH","LOW","VOLTODAY","SYSTIME"],
                "data": [["RU000A105RH2","TQCB",82.1,null,82.0,82.5,81.9,50,"2026-12-30 18:00:00"]]}
            }"#,
        );
        let quote = latest_quote_from_tables(
            &latest["securities"],
            &latest["marketdata"],
            MarketKind::Bonds,
            Some("USD"),
        )
        .unwrap();
        assert_eq!(quote.close, Decimal::from_str("821").unwrap());
        assert_eq!(quote.currency, "USD");

        let hist = parse(
            r#"{"history": {
                "columns": ["BOARDID","TRADEDATE","OPEN","HIGH","LOW","CLOSE","LEGALCLOSEPRICE","VOLUME","CURRENCYID","FACEVALUE","FACEUNIT"],
                "data": [["TQCB","2026-12-29",81.5,82.5,81.0,82.1,null,100,"SUR",1000,"USD"]]}}"#,
        );
        let mut merged = BTreeMap::new();
        merge_history_rows(
            hist["history"].rows(),
            MarketKind::Bonds,
            Some("USD"),
            &mut merged,
        );
        let (_, bar) = merged.values().next().unwrap();
        assert_eq!(bar.close, Decimal::from_str("821").unwrap());
        assert_eq!(bar.open, Some(Decimal::from_str("815").unwrap()));
        assert_eq!(bar.currency, "USD");
    }

    #[test]
    fn bond_quote_falls_back_to_prevprice_and_skips_invalid_face_value() {
        let prev = parse(
            r#"{
            "securities": {"columns": ["SECID","BOARDID","PREVPRICE","PREVDATE","CURRENCYID","FACEVALUE","FACEUNIT"],
                "data": [["SU26254RMFS1","TQOB",80.5,"2026-12-29","SUR",1000,"SUR"]]},
            "marketdata": {"columns": ["SECID","BOARDID","LAST","LCURRENTPRICE","SYSTIME"],
                "data": [["SU26254RMFS1","TQOB",null,null,"2026-12-30 06:50:00"]]}
            }"#,
        );
        let quote = latest_quote_from_tables(
            &prev["securities"],
            &prev["marketdata"],
            MarketKind::Bonds,
            None,
        )
        .unwrap();
        assert_eq!(quote.close, Decimal::from_str("805").unwrap());
        assert_eq!(quote.currency, "RUB");

        let zero_fv = parse(
            r#"{
            "securities": {"columns": ["SECID","BOARDID","PREVPRICE","PREVDATE","CURRENCYID","FACEVALUE","FACEUNIT"],
                "data": [["BAD1","TQCB",90.0,"2026-12-29","SUR",0,"SUR"]]},
            "marketdata": {"columns": ["SECID","BOARDID","LAST","LCURRENTPRICE","SYSTIME"],
                "data": [["BAD1","TQCB",90.0,null,"2026-12-30 12:00:00"]]}
            }"#,
        );
        assert!(latest_quote_from_tables(
            &zero_fv["securities"],
            &zero_fv["marketdata"],
            MarketKind::Bonds,
            None,
        )
        .is_none());

        let invalid_hist = parse(
            r#"{"history": {
                "columns": ["BOARDID","TRADEDATE","CLOSE","CURRENCYID","FACEVALUE","FACEUNIT"],
                "data": [
                    ["TQOB","2026-12-25",80.5,"SUR",0,"SUR"],
                    ["TQOB","2026-12-26",80.5,"SUR",null,"SUR"]
                ]}}"#,
        );
        let mut merged = BTreeMap::new();
        merge_history_rows(
            invalid_hist["history"].rows(),
            MarketKind::Bonds,
            None,
            &mut merged,
        );
        assert!(merged.is_empty());
    }

    #[test]
    fn bond_boards_and_isin_resolution_select_main_traded_issue() {
        let boards = parse(
            r#"{"boards": {
                "columns": ["boardid","market","engine","history_from","history_till"],
                "data": [
                    ["TQOB","bonds","stock","2021-07-01","2026-12-30"],
                    ["AUCT","bonds","stock","2021-07-01","2026-12-30"],
                    ["QBND","bonds","stock","2021-07-01","2026-12-30"]
                ]}}"#,
        );
        let d = |s: &str| NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap();
        assert_eq!(
            history_boards(&boards["boards"], d("2026-01-01"), d("2026-12-30")),
            vec![(MarketKind::Bonds, "TQOB".to_string())]
        );

        let search = parse(
            r#"{"securities": {
                "columns": ["secid","isin","is_traded","primary_boardid"],
                "data": [
                    ["OLD_OFZ","RU000A103MX5",0,"EQOB"],
                    ["SU52004RMFS7","RU000A103MX5",1,"TQOB"]
                ]}}"#,
        );
        assert_eq!(
            extract_matching_bond_secid(&search["securities"], "ru000a103mx5").as_deref(),
            Some("SU52004RMFS7")
        );
        assert!(is_ru_isin("RU000A103MX5"));
        assert!(!is_ru_isin("SU52004RMFS7"));
        assert!(!is_ru_isin("US912810TH14"));
    }

    #[test]
    fn profile_reads_faceunit_for_foreign_currency_bond() {
        let response = parse(
            r#"{"description": {"columns": ["name","value"], "data": [
                ["SECID","RU000A105RH2"],["NAME","Газпром капитал ЗО37"],
                ["ISIN","RU000A105RH2"],["TYPE","corporate_bond"],["FACEUNIT","USD"]]}}"#,
        );
        let profile = profile_from_description(&response["description"]).unwrap();
        assert_eq!(profile.quote_type.as_deref(), Some("BOND"));
        assert_eq!(profile.currency.as_deref(), Some("USD"));
    }

    #[test]
    fn latest_quote_falls_back_to_previous_close_before_first_trade() {
        let response = parse(
            r#"{
            "securities": {"columns": ["SECID","BOARDID","PREVPRICE","PREVDATE","CURRENCYID"],
                "data": [["SBER","TQBR",301.5,"2026-09-23","SUR"]]},
            "marketdata": {"columns": ["SECID","BOARDID","LAST","LCURRENTPRICE","SYSTIME"],
                "data": [["SBER","TQBR",null,null,"2026-09-24 06:50:00"]]}
            }"#,
        );
        let quote = latest_quote_from_tables(
            &response["securities"],
            &response["marketdata"],
            MarketKind::Shares,
            None,
        )
        .unwrap();
        assert_eq!(quote.close, Decimal::from_str("301.5").unwrap());
        assert_eq!(
            quote.timestamp,
            Utc.with_ymd_and_hms(2026, 9, 23, 15, 50, 0).unwrap()
        );
    }

    #[test]
    fn latest_quote_is_none_for_unknown_security() {
        let response = parse(
            r#"{"securities": {"columns": [], "data": []}, "marketdata": {"columns": [], "data": []}}"#,
        );
        assert!(latest_quote_from_tables(
            &response["securities"],
            &response["marketdata"],
            MarketKind::Shares,
            None,
        )
        .is_none());
    }

    #[test]
    fn search_keeps_traded_main_board_listings() {
        let response = parse(
            r#"{"securities": {
                "columns": ["secid","shortname","name","isin","is_traded","type","primary_boardid"],
                "data": [
                    ["AFLT","Аэрофлот","Аэрофлот-росс.авиалин(ПАО)ао","RU0009062285",1,"common_share","TQBR"],
                    ["RU0009062285","Аэрофлот-2","ОАО Аэрофлот (2 в)",null,0,"common_share","EQBS"],
                    ["TMOS","TMOS ETF","БПИФ Т-Капитал Индекс МосБиржи","RU000A101X76",1,"exchange_ppif","TQBR"],
                    ["SU26254RMFS1","ОФЗ 26254","ОФЗ-ПД 26254 03/10/2040","RU000A10D533",1,"ofz_bond","TQOB"]
                ]}}"#,
        );
        let results = search_results_from_table(&response["securities"], "AFLT");
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].symbol, "AFLT");
        assert_eq!(results[0].exchange_mic.as_deref(), Some("MISX"));
        assert_eq!(results[0].asset_type, "EQUITY");
        assert_eq!(results[0].data_source.as_deref(), Some("MOEX"));
        assert_eq!(results[0].currency.as_deref(), Some("RUB"));
        assert_eq!(results[1].asset_type, "ETF");
        assert_eq!(results[2].symbol, "SU26254RMFS1");
        assert_eq!(results[2].asset_type, "BOND");
        assert_eq!(results[2].currency.as_deref(), Some("RUB"));
    }

    #[test]
    fn profile_reads_name_isin_and_type() {
        let response = parse(
            r#"{"description": {"columns": ["name","value"], "data": [
                ["SECID","MAIL"],["NAME","ГДР VK Company Limited ORD SHS"],
                ["ISIN","US5603172082"],["TYPE","depositary_receipt"]]}}"#,
        );
        let profile = profile_from_description(&response["description"]).unwrap();
        assert_eq!(
            profile.name.as_deref(),
            Some("ГДР VK Company Limited ORD SHS")
        );
        assert_eq!(profile.isin.as_deref(), Some("US5603172082"));
        assert_eq!(profile.quote_type.as_deref(), Some("EQUITY"));
        assert_eq!(profile.source.as_deref(), Some("MOEX"));
    }

    #[test]
    fn secid_validation_rejects_path_injection() {
        assert_eq!(normalize_secid(" aflt ").unwrap(), "AFLT");
        assert_eq!(normalize_secid("SBER-001D").unwrap(), "SBER-001D");
        assert!(normalize_secid("").is_err());
        assert!(normalize_secid("../secrets").is_err());
        assert!(normalize_secid("AFLT?x=1").is_err());
    }

    #[test]
    fn currency_codes_map_legacy_rouble() {
        assert_eq!(iss_currency(Some("SUR")), "RUB");
        assert_eq!(iss_currency(Some("RUR")), "RUB");
        assert_eq!(iss_currency(None), "RUB");
        assert_eq!(iss_currency(Some("usd")), "USD");
    }

    #[test]
    fn decimals_keep_the_json_literal() {
        let response = parse(r#"{"t": {"columns": ["P"], "data": [[0.7941]]}}"#);
        let row = response["t"].rows().next().unwrap();
        assert_eq!(row.decimal("P"), Some(Decimal::from_str("0.7941").unwrap()));
    }

    #[test]
    fn search_retains_exact_delisted_symbols_and_isins_without_fuzzy_inactive_results() {
        let response = parse(
            r#"{"securities": {
            "columns": ["secid","name","isin","is_traded","type","primary_boardid"],
            "data": [
                ["MAIL","VK GDR","US5603172082",0,"depositary_receipt","TQBR"],
                ["RU000A0JRSC7","Mail fund","RU000A0JRSC7",0,"public_ppif","TQIF"]
            ]}}"#,
        );
        for query in ["mail", "US5603172082"] {
            let results = search_results_from_table(&response["securities"], query);
            assert_eq!(results.len(), 1);
            assert_eq!(results[0].symbol, "MAIL");
            assert_eq!(results[0].exchange_mic.as_deref(), Some("MISX"));
            assert_eq!(results[0].data_source.as_deref(), Some("MOEX"));
        }
        assert!(search_results_from_table(&response["securities"], "Mail fund").is_empty());
    }

    #[test]
    fn splits_use_after_over_before_and_filter_range_symbol_and_invalid_ratios() {
        let response = parse(
            r#"{"splits": {
            "columns": ["tradedate","secid","before","after"],
            "data": [
                ["2024-07-15","VTBR",5000,1],
                ["2024-07-15","VTBR",5000,1],
                ["2024-07-16","OTHER",1,100],
                ["2024-07-17","VTBR",0,1],
                ["2024-07-18","VTBR",1,-1],
                ["2024-07-19","VTBR",1,10],
                ["2024-07-20","VTBR",1,100]
            ]}}"#,
        );
        let events = split_events(
            &response["splits"],
            "VTBR",
            NaiveDate::from_ymd_opt(2024, 7, 15).unwrap(),
            NaiveDate::from_ymd_opt(2024, 7, 19).unwrap(),
        );
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].ratio, Decimal::new(2, 4));
        assert_eq!(events[1].ratio, Decimal::TEN);
    }

    #[test]
    fn decimals_preserve_precision_beyond_f64() {
        let response =
            parse(r#"{"t":{"columns":["P"],"data":[[0.1000000000000000000000000001]]}}"#);
        assert_eq!(
            response["t"].rows().next().unwrap().decimal("P"),
            Some(Decimal::from_str("0.1000000000000000000000000001").unwrap())
        );
    }
}
