use super::{orders::Ticket, refused};
use crate::{
    error::ApiResult,
    quotes::{number, price},
};
use serde_json::Value;
use std::collections::HashMap;

pub type Rules = HashMap<String, Instrument>;

#[derive(Clone, Copy, Default)]
struct Rate {
    money: f64,
    lots: f64,
}
impl Rate {
    fn present(&self) -> bool {
        self.money > 0. || self.lots > 0.
    }
}

pub struct Instrument {
    pub tick: f64,
    pub multiple: f64,
    pub active: bool,
    pub expires: String,
    pub min: i64,
    pub max: i64,
    base: [Rate; 2],
    rates: [Rate; 2],
}

impl Instrument {
    pub fn decode(row: &Value) -> Option<(String, Self)> {
        let exchange = row["ExchangeID"].as_str()?.trim();
        let instrument = row["InstrumentID"].as_str()?.trim();
        if exchange.is_empty() || instrument.is_empty() || row["ProductClass"] != "1" {
            return None;
        }
        let base = ["LongMarginRatio", "ShortMarginRatio"].map(|k| Rate {
            money: price(number(&row[k])).unwrap_or_default(),
            lots: 0.,
        });
        Some((
            format!("{exchange}.{instrument}"),
            Self {
                tick: price(number(&row["PriceTick"]))?,
                multiple: price(number(&row["VolumeMultiple"]))?,
                active: row["IsTrading"] == 1 || row["IsTrading"] == true,
                expires: row["ExpireDate"].as_str().unwrap_or("").trim().into(),
                min: row["MinLimitOrderVolume"].as_i64().unwrap_or(1).max(1),
                max: row["MaxLimitOrderVolume"]
                    .as_i64()
                    .filter(|v| *v > 0)
                    .unwrap_or(99),
                base,
                rates: base,
            },
        ))
    }

    pub fn apply_rates(&mut self, row: &Value) {
        let relative = row["IsRelative"] == 1 || row["IsRelative"] == true;
        for (i, side) in ["Long", "Short"].iter().enumerate() {
            let Some(mut money) = number(&row[format!("{side}MarginRatioByMoney")]) else {
                continue;
            };
            let Some(lots) = number(&row[format!("{side}MarginRatioByVolume")]) else {
                continue;
            };
            if relative {
                if !self.base[i].present() {
                    continue;
                }
                money += self.base[i].money;
            }
            if money >= 0. && lots >= 0. && (money > 0. || lots > 0.) {
                self.rates[i] = Rate { money, lots };
            }
        }
    }

    pub fn margin(&self, ticket: &Ticket) -> Option<f64> {
        let rate = self.rates[usize::from(ticket.side == "sell")];
        if !rate.present() {
            return None;
        }
        let amount = (ticket.price * self.multiple * rate.money + rate.lots) * ticket.volume as f64;
        let amount = (amount * 100.).ceil() / 100.;
        (amount.is_finite() && amount > 0.).then_some(amount)
    }
}

struct Hold {
    ticket: Ticket,
    margin: f64,
    filled: i64,
    // The first snapshot STARTED after confirmation supersedes this hold.
    // A query already in flight at the time of the callback must not release it.
    confirmed_after: Option<u64>,
}

#[derive(Default)]
pub struct Holds(HashMap<String, Hold>);

impl Holds {
    pub fn reserve(&mut self, key: String, ticket: &Ticket, margin: f64) {
        self.0.insert(
            key,
            Hold {
                ticket: ticket.clone(),
                margin,
                filled: 0,
                confirmed_after: None,
            },
        );
    }

    pub fn order(&mut self, key: &str, status: &str, filled: i64, request: u64) {
        let Some(h) = self.0.get_mut(key) else { return };
        match status {
            "rejected" => {
                self.0.remove(key);
            }
            "canceled" | "partialCanceled" if filled == 0 => {
                self.0.remove(key);
            }
            "pending" | "unknown" => {}
            _ => {
                if filled > h.filled {
                    h.filled = filled;
                    h.confirmed_after = Some(request);
                }
                if matches!(status, "partialCanceled" | "canceled") && filled < h.ticket.volume {
                    h.margin *= filled as f64 / h.ticket.volume as f64;
                    h.ticket.volume = filled;
                }
                h.confirmed_after.get_or_insert(request);
            }
        }
    }

    // Do not mix a fresh broker freeze with the local hold for the same request.
    // Continue to use the previous snapshot until every send of this kind has
    // a broker response. The normal account freshness limit still applies.
    pub fn reconcile(&mut self, opening: bool, request: u64) -> bool {
        if self.0.values().any(|h| {
            (h.ticket.offset == "open") == opening && h.confirmed_after.is_none_or(|r| r >= request)
        }) {
            return false;
        }
        self.0.retain(|_, h| (h.ticket.offset == "open") != opening);
        true
    }

    pub fn margin(&self) -> f64 {
        self.0.values().map(|h| h.margin).sum()
    }

    pub fn check(
        &self,
        ticket: &Ticket,
        positions: &[Value],
        balance: &Value,
        margin: f64,
    ) -> ApiResult<()> {
        if ticket.offset == "open" {
            let Some(available) = number(&balance["Available"]) else {
                return Err(refused("缺少柜台可用资金，请等待同步"));
            };
            if available <= 0. || margin <= 0. || available - self.margin() < margin {
                return Err(refused("可用资金不足以覆盖预计保证金及在途开仓"));
            }
            return Ok(());
        }
        let mut demand = ticket.clone();
        for hold in self.0.values() {
            let h = &hold.ticket;
            if h.exchange == ticket.exchange
                && h.instrument == ticket.instrument
                && h.side == ticket.side
                && h.offset == ticket.offset
            {
                demand.volume = demand.volume.saturating_add(h.volume);
            }
        }
        demand.check_positions(positions)
    }
}
