// SPDX-License-Identifier: MIT

//! Local L2/L3 order book state with per-level FIFO queue tracking across
//! REST, WebSocket (`bookSnapshot` / `bookDelta`), and SBE Market Data
//! (`BookSnapshot (10)` / `BookDelta (11)` / `BookOrders (25)`).

use std::collections::BTreeMap;

use crate::error::{Error, Result};
use crate::rest::{BookLevel, BookSnapshot, LevelOrder};
use crate::sbe::md::{SbeBookLevel, SbeBookOrder, SbeMdMessage};
use crate::types::{Lots, Side, Ticks};
use crate::ws::{ServerMessage, WsBookUpdate};

/// One price level in a [`LocalBook`], holding its aggregate visible quantity
/// and optional FIFO order queue (first to trade first).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct LocalBookLevel {
    /// Aggregate visible quantity in lots at this price level.
    pub qty: Lots,
    /// Resting orders at this price level in FIFO priority order (empty when L3
    /// order data was not requested or has not arrived yet).
    pub orders: Vec<LevelOrder>,
}

/// Queue position of a resting order inside a [`LocalBook`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct OrderQueuePosition {
    /// Book side (`Side::Buy` for bids, `Side::Sell` for asks).
    pub side: Side,
    /// Price level in ticks.
    pub price: Ticks,
    /// Zero-based index in the level's FIFO queue (`0` is front of queue).
    pub queue_index: usize,
    /// Visible quantity of this order in lots.
    pub qty: Lots,
    /// Total visible lots ahead of this order at the same price level.
    pub lots_ahead: Lots,
}

#[derive(Debug, Clone)]
struct PendingSbeOrders {
    inst_seq: u64,
    next_part: u32,
    levels: BTreeMap<(u8, Ticks), Vec<LevelOrder>>,
}

/// Local order book for a single instrument supporting L2 price levels and
/// optional L3 per-level FIFO order queues (ADR 0032).
///
/// Updates can be fed from REST ([`Self::apply_rest_snapshot`]), WebSocket
/// ([`Self::apply_ws_snapshot`], [`Self::apply_ws_delta`],
/// [`Self::apply_ws_message`]), or SBE Market Data
/// ([`Self::apply_sbe_snapshot`], [`Self::apply_sbe_delta`],
/// [`Self::apply_sbe_orders`], [`Self::apply_sbe_message`]).
#[derive(Debug, Clone)]
pub struct LocalBook {
    instrument: u32,
    inst_seq: Option<u64>,
    bids: BTreeMap<Ticks, LocalBookLevel>,
    asks: BTreeMap<Ticks, LocalBookLevel>,
    pending_sbe_orders: Option<PendingSbeOrders>,
}

impl LocalBook {
    /// Creates an empty [`LocalBook`] for `instrument`.
    #[must_use]
    pub const fn new(instrument: u32) -> Self {
        Self {
            instrument,
            inst_seq: None,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            pending_sbe_orders: None,
        }
    }

    /// Returns the numeric instrument identifier tracked by this book.
    #[must_use]
    #[inline]
    pub const fn instrument(&self) -> u32 {
        self.instrument
    }

    /// Returns the last applied instrument sequence number (`instSeq`), if any.
    #[must_use]
    #[inline]
    pub const fn inst_seq(&self) -> Option<u64> {
        self.inst_seq
    }

    /// Returns `true` if both bid and ask sides have no resting levels.
    #[must_use]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    /// Clears all levels, queues, sequence state, and buffered multi-part updates.
    pub fn clear(&mut self) {
        self.inst_seq = None;
        self.bids.clear();
        self.asks.clear();
        self.pending_sbe_orders = None;
    }

    /// Returns the best (highest-priced) bid level, if any.
    #[must_use]
    pub fn best_bid(&self) -> Option<(Ticks, &LocalBookLevel)> {
        self.bids.iter().next_back().map(|(&p, l)| (p, l))
    }

    /// Returns the best (lowest-priced) ask level, if any.
    #[must_use]
    pub fn best_ask(&self) -> Option<(Ticks, &LocalBookLevel)> {
        self.asks.iter().next().map(|(&p, l)| (p, l))
    }

    /// Iterates over bid levels from best (highest price) to worst (lowest price).
    pub fn bids(&self) -> impl Iterator<Item = (Ticks, &LocalBookLevel)> {
        self.bids.iter().rev().map(|(&p, l)| (p, l))
    }

    /// Iterates over ask levels from best (lowest price) to worst (highest price).
    pub fn asks(&self) -> impl Iterator<Item = (Ticks, &LocalBookLevel)> {
        self.asks.iter().map(|(&p, l)| (p, l))
    }

    /// Looks up a single price level by `side` and `price`.
    #[must_use]
    pub fn level(&self, side: Side, price: Ticks) -> Option<&LocalBookLevel> {
        match side {
            Side::Buy => self.bids.get(&price),
            Side::Sell => self.asks.get(&price),
        }
    }

    /// Searches all bid and ask queues for `order_id` and returns its
    /// [`OrderQueuePosition`] (side, price, zero-based queue index, visible qty,
    /// and total visible lots ahead of it).
    #[must_use]
    pub fn find_order(&self, order_id: u64) -> Option<OrderQueuePosition> {
        for (side, levels) in [(Side::Buy, &self.bids), (Side::Sell, &self.asks)] {
            for (&price, level) in levels {
                let mut lots_ahead: u64 = 0;
                for (queue_index, ord) in level.orders.iter().enumerate() {
                    if ord.order_id == order_id {
                        return Some(OrderQueuePosition {
                            side,
                            price,
                            queue_index,
                            qty: ord.qty,
                            lots_ahead: Lots(lots_ahead),
                        });
                    }
                    lots_ahead = lots_ahead.saturating_add(ord.qty.as_u64());
                }
            }
        }
        None
    }

    /// Replaces the entire book state from a REST [`BookSnapshot`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `snapshot.instrument != self.instrument`.
    pub fn apply_rest_snapshot(&mut self, snapshot: &BookSnapshot) -> Result<()> {
        self.check_instrument(snapshot.instrument)?;
        self.bids.clear();
        self.asks.clear();
        self.pending_sbe_orders = None;
        self.inst_seq = Some(snapshot.inst_seq);
        for level in &snapshot.levels {
            self.apply_json_level(level);
        }
        Ok(())
    }

    /// Applies a WebSocket `bookSnapshot` frame (supporting multi-part snapshots).
    ///
    /// When `update.part == 0`, clears previous book state before applying levels.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `update.instrument != self.instrument`.
    pub fn apply_ws_snapshot(&mut self, update: &WsBookUpdate) -> Result<()> {
        self.check_instrument(update.instrument)?;
        if update.part == 0 {
            self.bids.clear();
            self.asks.clear();
            self.pending_sbe_orders = None;
        }
        self.inst_seq = Some(update.inst_seq);
        for level in &update.levels {
            self.apply_json_level(level);
        }
        Ok(())
    }

    /// Applies a WebSocket `bookDelta` frame.
    ///
    /// Each level with `qty == 0` is removed (clearing its queue). Each non-zero
    /// level replaces its quantity and replaces its order queue with `level.orders`
    /// (clearing any previous queue if `level.orders` is `None` or empty).
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `update.instrument != self.instrument`.
    pub fn apply_ws_delta(&mut self, update: &WsBookUpdate) -> Result<()> {
        self.check_instrument(update.instrument)?;
        self.pending_sbe_orders = None;
        self.inst_seq = Some(update.inst_seq);
        for level in &update.levels {
            self.apply_json_level(level);
        }
        Ok(())
    }

    /// Applies a WebSocket [`ServerMessage`] if it is a `BookSnapshot` or
    /// `BookDelta` for this book's instrument.
    ///
    /// Returns `Ok(true)` if the message matched this instrument and was applied,
    /// or `Ok(false)` for unrelated messages or other instruments.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Json`] if a `BookSnapshot` or `BookDelta` frame fails to
    /// deserialize into [`WsBookUpdate`].
    pub fn apply_ws_message(&mut self, msg: &ServerMessage) -> Result<bool> {
        if let Some(res) = msg.as_book_snapshot() {
            let update = res?;
            if update.instrument != self.instrument {
                return Ok(false);
            }
            self.apply_ws_snapshot(&update)?;
            return Ok(true);
        }
        if let Some(res) = msg.as_book_delta() {
            let update = res?;
            if update.instrument != self.instrument {
                return Ok(false);
            }
            self.apply_ws_delta(&update)?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Applies an SBE `BookSnapshot (10)` part.
    ///
    /// When `part == 0`, clears previous book state before applying `levels`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `instrument != self.instrument`, or
    /// [`Error::SbeCodec`] if a level has an invalid side wire value.
    pub fn apply_sbe_snapshot(
        &mut self,
        instrument: u32,
        inst_seq: u64,
        part: u32,
        _last_part: bool,
        levels: &[SbeBookLevel],
    ) -> Result<()> {
        self.check_instrument(instrument)?;
        if part == 0 {
            self.bids.clear();
            self.asks.clear();
            self.pending_sbe_orders = None;
        }
        self.inst_seq = Some(inst_seq);
        for lvl in levels {
            let side = decode_sbe_side(lvl.side)?;
            let map = self.side_map_mut(side);
            if lvl.qty.as_u64() == 0 {
                map.remove(&lvl.price);
            } else {
                map.insert(
                    lvl.price,
                    LocalBookLevel {
                        qty: lvl.qty,
                        orders: Vec::new(),
                    },
                );
            }
        }
        Ok(())
    }

    /// Applies an SBE `BookDelta (11)` part.
    ///
    /// Levels with `qty == 0` are removed (clearing their order queue). Non-zero
    /// levels update their aggregate quantity; a subsequent `BookOrders (25)` for
    /// the same `inst_seq` replaces the per-level queues.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `instrument != self.instrument`, or
    /// [`Error::SbeCodec`] if a level has an invalid side wire value.
    pub fn apply_sbe_delta(
        &mut self,
        instrument: u32,
        inst_seq: u64,
        _part: u32,
        _last_part: bool,
        levels: &[SbeBookLevel],
    ) -> Result<()> {
        self.check_instrument(instrument)?;
        self.inst_seq = Some(inst_seq);
        for lvl in levels {
            let side = decode_sbe_side(lvl.side)?;
            let map = self.side_map_mut(side);
            if lvl.qty.as_u64() == 0 {
                map.remove(&lvl.price);
            } else {
                map.entry(lvl.price)
                    .and_modify(|existing| existing.qty = lvl.qty)
                    .or_insert_with(|| LocalBookLevel {
                        qty: lvl.qty,
                        orders: Vec::new(),
                    });
            }
        }
        Ok(())
    }

    /// Applies an SBE `BookOrders (25)` part, assembling multi-part batches until
    /// `last_part == true` and then replacing each touched level's FIFO queue.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`] if `instrument != self.instrument` or if a
    /// continuation part (`part > 0`) arrives out of sequence, [`Error::SbeCodec`]
    /// if an order carries an invalid side wire value, or [`Error::Overflow`] if
    /// part numbering or lot summation overflows.
    pub fn apply_sbe_orders(
        &mut self,
        instrument: u32,
        inst_seq: u64,
        part: u32,
        last_part: bool,
        orders: &[SbeBookOrder],
    ) -> Result<()> {
        self.check_instrument(instrument)?;
        if part == 0 {
            self.pending_sbe_orders = Some(PendingSbeOrders {
                inst_seq,
                next_part: 0,
                levels: BTreeMap::new(),
            });
        }

        let Some(pending) = self.pending_sbe_orders.as_mut() else {
            return Err(Error::InvalidConfig(format!(
                "unexpected BookOrders continuation part {part} without part 0"
            )));
        };
        if pending.inst_seq != inst_seq || pending.next_part != part {
            return Err(Error::InvalidConfig(format!(
                "out-of-order BookOrders part: expected inst_seq={} part={}, got inst_seq={} part={}",
                pending.inst_seq, pending.next_part, inst_seq, part
            )));
        }

        for ord in orders {
            let _ = decode_sbe_side(ord.side)?;
            pending
                .levels
                .entry((ord.side, ord.price))
                .or_default()
                .push(LevelOrder::new(ord.order_id, ord.qty));
        }

        pending.next_part = part
            .checked_add(1)
            .ok_or(Error::Overflow("sbe BookOrders part index"))?;

        if last_part && let Some(finished) = self.pending_sbe_orders.take() {
            self.inst_seq = Some(finished.inst_seq);
            for ((side_wire, price), queue) in finished.levels {
                let side = decode_sbe_side(side_wire)?;
                let mut sum: u64 = 0;
                for ord in &queue {
                    sum = sum
                        .checked_add(ord.qty.as_u64())
                        .ok_or(Error::Overflow("sbe BookOrders level qty"))?;
                }
                let map = self.side_map_mut(side);
                if queue.is_empty() || sum == 0 {
                    map.remove(&price);
                } else {
                    map.entry(price)
                        .and_modify(|existing| {
                            existing.orders = queue.clone();
                        })
                        .or_insert_with(|| LocalBookLevel {
                            qty: Lots(sum),
                            orders: queue,
                        });
                }
            }
        }
        Ok(())
    }

    /// Applies an SBE Market Data [`SbeMdMessage`] if it is a `BookSnapshot`,
    /// `BookDelta`, or `BookOrders` for this book's instrument.
    ///
    /// Returns `Ok(true)` if the message matched this instrument and was applied,
    /// or `Ok(false)` for unrelated templates or other instruments.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidConfig`], [`Error::SbeCodec`], or [`Error::Overflow`]
    /// if the matched book message is malformed or out of sequence.
    pub fn apply_sbe_message(&mut self, msg: &SbeMdMessage) -> Result<bool> {
        match msg {
            SbeMdMessage::BookSnapshot {
                instrument,
                inst_seq,
                part,
                last_part,
                levels,
                ..
            } => {
                if *instrument != self.instrument {
                    return Ok(false);
                }
                self.apply_sbe_snapshot(*instrument, *inst_seq, *part, *last_part, levels)?;
                Ok(true)
            }
            SbeMdMessage::BookDelta {
                instrument,
                inst_seq,
                part,
                last_part,
                levels,
                ..
            } => {
                if *instrument != self.instrument {
                    return Ok(false);
                }
                self.apply_sbe_delta(*instrument, *inst_seq, *part, *last_part, levels)?;
                Ok(true)
            }
            SbeMdMessage::BookOrders {
                instrument,
                inst_seq,
                part,
                last_part,
                orders,
                ..
            } => {
                if *instrument != self.instrument {
                    return Ok(false);
                }
                self.apply_sbe_orders(*instrument, *inst_seq, *part, *last_part, orders)?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn check_instrument(&self, instrument: u32) -> Result<()> {
        if instrument != self.instrument {
            return Err(Error::InvalidConfig(format!(
                "book instrument mismatch: expected {}, got {instrument}",
                self.instrument
            )));
        }
        Ok(())
    }

    fn side_map_mut(&mut self, side: Side) -> &mut BTreeMap<Ticks, LocalBookLevel> {
        match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        }
    }

    fn apply_json_level(&mut self, level: &BookLevel) {
        let map = self.side_map_mut(level.side);
        if level.qty.as_u64() == 0 {
            map.remove(&level.price);
            return;
        }
        let orders = level.orders.clone().unwrap_or_default();
        map.insert(
            level.price,
            LocalBookLevel {
                qty: level.qty,
                orders,
            },
        );
    }
}

fn decode_sbe_side(side: u8) -> Result<Side> {
    Side::from_sbe(side)
        .ok_or_else(|| Error::SbeCodec(format!("invalid sbe book side: {side} (expected 0 or 1)")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn local_book_ws_snapshot_delta_and_find_order() {
        let mut book = LocalBook::new(42);
        assert!(book.is_empty());

        let snap_msg: ServerMessage = serde_json::from_value(json!({
            "type": "bookSnapshot",
            "feedSeq": "10",
            "releaseT": "1000",
            "instrument": 42,
            "instSeq": "5",
            "part": 0,
            "lastPart": true,
            "levels": [
                {
                    "side": "bid",
                    "price": "3000",
                    "qty": "15",
                    "orders": [
                        {"orderId": "101", "qty": "5"},
                        {"orderId": "102", "qty": "10"}
                    ]
                },
                {
                    "side": "ask",
                    "price": "3005",
                    "qty": "8",
                    "orders": [
                        {"orderId": "201", "qty": "3"},
                        {"orderId": "202", "qty": "5"}
                    ]
                }
            ]
        }))
        .unwrap();

        assert!(book.apply_ws_message(&snap_msg).unwrap());
        assert_eq!(book.inst_seq(), Some(5));
        assert_eq!(book.best_bid().unwrap().0, Ticks(3000));
        assert_eq!(book.best_ask().unwrap().0, Ticks(3005));

        let pos = book.find_order(102).unwrap();
        assert_eq!(pos.side, Side::Buy);
        assert_eq!(pos.price, Ticks(3000));
        assert_eq!(pos.queue_index, 1);
        assert_eq!(pos.qty, Lots(10));
        assert_eq!(pos.lots_ahead, Lots(5));

        let ask_pos = book.find_order(201).unwrap();
        assert_eq!(ask_pos.side, Side::Sell);
        assert_eq!(ask_pos.price, Ticks(3005));
        assert_eq!(ask_pos.queue_index, 0);
        assert_eq!(ask_pos.qty, Lots(3));
        assert_eq!(ask_pos.lots_ahead, Lots(0));

        // Delta replaces the bid level queue (order 101 filled, 102 moved to front, 103 joined)
        // and clears ask level 3005 (qty = 0).
        let delta_msg: ServerMessage = serde_json::from_value(json!({
            "type": "bookDelta",
            "feedSeq": "11",
            "releaseT": "2000",
            "instrument": 42,
            "instSeq": "6",
            "part": 0,
            "lastPart": true,
            "levels": [
                {
                    "side": "bid",
                    "price": "3000",
                    "qty": "12",
                    "orders": [
                        {"orderId": "102", "qty": "10"},
                        {"orderId": "103", "qty": "2"}
                    ]
                },
                {
                    "side": "ask",
                    "price": "3005",
                    "qty": "0",
                    "orders": []
                }
            ]
        }))
        .unwrap();

        assert!(book.apply_ws_message(&delta_msg).unwrap());
        assert_eq!(book.inst_seq(), Some(6));
        assert!(book.find_order(101).is_none());
        assert!(book.find_order(201).is_none());
        assert!(book.best_ask().is_none());

        let pos103 = book.find_order(103).unwrap();
        assert_eq!(pos103.queue_index, 1);
        assert_eq!(pos103.qty, Lots(2));
        assert_eq!(pos103.lots_ahead, Lots(10));
    }

    #[test]
    fn local_book_sbe_multipart_book_orders_and_delta_clearing() {
        let mut book = LocalBook::new(7);

        let snap = SbeMdMessage::BookSnapshot {
            feed_seq: 1,
            release_t: 100,
            instrument: 7,
            inst_seq: 10,
            part: 0,
            last_part: true,
            levels: vec![
                SbeBookLevel {
                    side: 0,
                    price: Ticks(500),
                    qty: Lots(15),
                },
                SbeBookLevel {
                    side: 1,
                    price: Ticks(510),
                    qty: Lots(6),
                },
            ],
        };
        assert!(book.apply_sbe_message(&snap).unwrap());

        // Split BookOrders across 2 parts, with price 500 spanning both parts.
        let part0 = SbeMdMessage::BookOrders {
            feed_seq: 1,
            release_t: 100,
            instrument: 7,
            inst_seq: 10,
            part: 0,
            last_part: false,
            orders: vec![
                SbeBookOrder {
                    side: 0,
                    price: Ticks(500),
                    order_id: 1001,
                    qty: Lots(4),
                },
                SbeBookOrder {
                    side: 0,
                    price: Ticks(500),
                    order_id: 1002,
                    qty: Lots(5),
                },
            ],
        };
        assert!(book.apply_sbe_message(&part0).unwrap());
        // Not committed until last_part == true.
        assert!(book.find_order(1001).is_none());

        let part1 = SbeMdMessage::BookOrders {
            feed_seq: 1,
            release_t: 100,
            instrument: 7,
            inst_seq: 10,
            part: 1,
            last_part: true,
            orders: vec![
                SbeBookOrder {
                    side: 0,
                    price: Ticks(500),
                    order_id: 1003,
                    qty: Lots(6),
                },
                SbeBookOrder {
                    side: 1,
                    price: Ticks(510),
                    order_id: 2001,
                    qty: Lots(6),
                },
            ],
        };
        assert!(book.apply_sbe_message(&part1).unwrap());

        let pos = book.find_order(1003).unwrap();
        assert_eq!(pos.side, Side::Buy);
        assert_eq!(pos.price, Ticks(500));
        assert_eq!(pos.queue_index, 2);
        assert_eq!(pos.qty, Lots(6));
        assert_eq!(pos.lots_ahead, Lots(9));

        // Delta empties ask 510; queue is cleared.
        let delta = SbeMdMessage::BookDelta {
            feed_seq: 2,
            release_t: 200,
            instrument: 7,
            inst_seq: 11,
            part: 0,
            last_part: true,
            levels: vec![SbeBookLevel {
                side: 1,
                price: Ticks(510),
                qty: Lots(0),
            }],
        };
        assert!(book.apply_sbe_message(&delta).unwrap());
        assert!(book.find_order(2001).is_none());
        assert!(book.best_ask().is_none());

        // Messages for another instrument are ignored and return Ok(false).
        let other_inst = SbeMdMessage::BookOrders {
            feed_seq: 3,
            release_t: 300,
            instrument: 99,
            inst_seq: 1,
            part: 0,
            last_part: true,
            orders: vec![],
        };
        assert!(!book.apply_sbe_message(&other_inst).unwrap());
    }

    #[test]
    fn local_book_rest_snapshot_and_error_checks() {
        let mut book = LocalBook::new(1);
        let snap: BookSnapshot = serde_json::from_value(json!({
            "instrument": 1,
            "instSeq": "42",
            "levels": [
                {
                    "side": "bid",
                    "price": "100",
                    "qty": "10",
                    "orders": [
                        {"orderId": "11", "qty": "3"},
                        {"orderId": "12", "qty": "7"}
                    ]
                }
            ]
        }))
        .unwrap();
        book.apply_rest_snapshot(&snap).unwrap();
        let pos = book.find_order(12).unwrap();
        assert_eq!(pos.queue_index, 1);
        assert_eq!(pos.lots_ahead, Lots(3));

        // Out-of-order BookOrders part returns InvalidConfig.
        assert!(matches!(
            book.apply_sbe_orders(1, 43, 1, true, &[]),
            Err(Error::InvalidConfig(_))
        ));
        // Wrong instrument returns InvalidConfig.
        assert!(matches!(
            book.apply_sbe_orders(2, 43, 0, true, &[]),
            Err(Error::InvalidConfig(_))
        ));
        // Invalid SBE side returns SbeCodec.
        assert!(matches!(
            book.apply_sbe_snapshot(
                1,
                44,
                0,
                true,
                &[SbeBookLevel {
                    side: 9,
                    price: Ticks(100),
                    qty: Lots(1)
                }]
            ),
            Err(Error::SbeCodec(_))
        ));
    }
}
