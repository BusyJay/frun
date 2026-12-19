//! Owner-only ready index. Times are signed nanoseconds so a transfer
//! can represent credit relative to another worker's virtual clock.
use super::Budget;
use std::{io, time::Duration};

pub(super) const CAP: usize = 128;
const CROSSOVER: usize = 16;
const SHIFT: u32 = 10;
const ROWS: usize = 64;
const OFFSETS: usize = 17;
const NIL: u8 = u8::MAX;

#[derive(Clone, Copy, Debug)]
pub(super) struct Service {
    pub v: i128,
    pub d: i128,
    pub(super) slice: i128,
}

impl Service {
    pub fn new(slice: Duration) -> Self {
        let slice = (slice.as_nanos() as i128).max(1);
        Self {
            v: 0,
            d: slice,
            slice,
        }
    }

    pub fn charge(&mut self, elapsed: i128) {
        self.v += elapsed;
        if self.v >= self.d {
            self.d = self.v + self.slice;
        }
    }

    pub fn shift(&mut self, delta: i128) {
        self.v += delta;
        self.d += delta;
    }
}

pub(super) struct Entry<T> {
    pub value: T,
    pub time: Service,
}

// Public queues carry relative keys. A fresh submission only needs
// its requested duration. Most transfers fit three signed 64-bit
// fields. Check each field independently and retain the original entry
// on overflow. All arithmetic stays in Service at full precision.
pub(super) enum Packet<T> {
    Fresh(T, Duration),
    Timed(T, i64, i64, i64),
    Wide(Box<Entry<T>>),
}

impl<T> From<Entry<T>> for Packet<T> {
    fn from(item: Entry<T>) -> Self {
        let Service { v, d, slice } = item.time;
        match (i64::try_from(v), i64::try_from(d), i64::try_from(slice)) {
            (Ok(v), Ok(d), Ok(slice)) => Self::Timed(item.value, v, d, slice),
            _ => Self::Wide(Box::new(item)),
        }
    }
}

impl<T> Packet<T> {
    pub fn unpack(self) -> Entry<T> {
        match self {
            Self::Fresh(value, slice) => Entry {
                value,
                time: Service::new(slice),
            },
            Self::Timed(value, v, d, slice) => Entry {
                value,
                time: Service {
                    v: v.into(),
                    d: d.into(),
                    slice: slice.into(),
                },
            },
            Self::Wide(entry) => *entry,
        }
    }
}

struct Grid {
    // A rebuild invalidates the old cell of an outstanding offer.
    offered: bool,
    shift: u32,
    origin: i128,
    ready: u64,
    eligible: u64,
    rows: [u64; ROWS],
    columns: [u64; ROWS],
    tails: [u8; ROWS * OFFSETS],
    next: [u8; CAP],
}

impl Grid {
    fn new() -> Self {
        Self {
            offered: false,
            shift: SHIFT,
            origin: 0,
            ready: 0,
            eligible: 0,
            rows: [0; ROWS],
            columns: [0; ROWS],
            tails: [NIL; ROWS * OFFSETS],
            next: [NIL; CAP],
        }
    }

    fn add(&mut self, id: usize, time: Service, front: bool) -> bool {
        let v = (time.v >> self.shift) - self.origin;
        let d = (time.d >> self.shift) - self.origin;
        // No modulo aliasing. An overrun or an arbitrary slice may
        // require the exact scan until the live range fits again.
        if v < 0 || d >= ROWS as i128 || d - v >= OFFSETS as i128 {
            return false;
        }
        let (v, d) = (v as usize, d as usize);
        let tail = &mut self.tails[d * OFFSETS + (d - v)];
        if *tail == NIL {
            self.next[id] = id as u8;
            self.rows[v] |= 1 << d;
            self.columns[d] |= 1 << v;
            if self.eligible & (1 << v) != 0 {
                self.ready |= 1 << d;
            }
        } else {
            self.next[id] = self.next[*tail as usize];
            self.next[*tail as usize] = id as u8;
        }
        // In a circular queue, inserting after the tail without moving
        // it restores the old head ahead of any intervening arrivals.
        if *tail == NIL || !front {
            *tail = id as u8;
        }
        true
    }

    fn take(&mut self, mean: i128) -> usize {
        let v = (mean >> self.shift) - self.origin;
        debug_assert!((0..ROWS as i128).contains(&v));
        let eligible = u64::MAX >> (63 - v as u32);
        let mut changes = eligible ^ self.eligible;
        let mut affected = 0;
        while changes != 0 {
            affected |= self.rows[changes.trailing_zeros() as usize];
            changes &= changes - 1;
        }
        if eligible >= self.eligible {
            self.ready |= affected;
        } else {
            // Removing a task ahead of the mean can revoke eligibility.
            while affected != 0 {
                let d = affected.trailing_zeros() as usize;
                if self.columns[d] & eligible == 0 {
                    self.ready &= !(1 << d)
                }
                affected &= affected - 1;
            }
        }
        self.eligible = eligible;
        let d = self.ready.trailing_zeros() as usize;
        let v = self.columns[d].trailing_zeros() as usize;
        let tail = &mut self.tails[d * OFFSETS + (d - v)];
        let first = self.next[*tail as usize];
        if first == *tail {
            *tail = NIL;
            self.rows[v] &= !(1 << d);
            self.columns[d] &= !(1 << v);
            if self.columns[d] & eligible == 0 {
                self.ready &= !(1 << d)
            }
        } else {
            self.next[*tail as usize] = self.next[first as usize];
        }
        first as usize
    }
}

// CAP is the sentinel for an insertion-order list. Rebuilding in slot
// order would reorder tied tasks whenever a lower slot had been reused.
struct Order {
    offered_prev: u8,
    next: [u8; CAP + 1],
    prev: [u8; CAP + 1],
}

impl Order {
    fn new() -> Self {
        Self {
            offered_prev: CAP as u8,
            next: [CAP as u8; CAP + 1],
            prev: [CAP as u8; CAP + 1],
        }
    }

    fn link(&mut self, a: usize, b: usize) {
        self.next[a] = b as u8;
        self.prev[b] = a as u8;
    }

    fn insert_after(&mut self, prev: usize, id: usize) {
        self.link(id, self.next[prev] as usize);
        self.link(prev, id);
    }

    fn push(&mut self, id: usize) {
        self.insert_after(self.prev[CAP] as usize, id);
    }

    fn remove(&mut self, id: usize) {
        // The predecessor can leave and its slot can be reused while
        // the offer is outstanding.
        if self.offered_prev as usize == id {
            self.offered_prev = self.prev[id];
        }
        self.link(self.prev[id] as usize, self.next[id] as usize);
    }

    fn ids(&self) -> impl Iterator<Item = usize> {
        let mut i = self.next[CAP] as usize;
        std::iter::from_fn(move || {
            let current = i;
            i = self.next[i] as usize;
            (current != CAP).then_some(current)
        })
    }
}

// The integer part of the service clock lives in Rank::base.
// Only the two local ranks of an opt-in pool use this accounting.
struct ServiceClock {
    // Only protected ranks set bits in this slot mask.
    unserved: u128,
    protect_imports: bool,
    offered_unserved: bool,
    lag_limit: u64,
    fraction: u32,
    adaptive: Option<Box<LagWindow>>,
}

impl ServiceClock {
    fn jump_to(&mut self, base: &mut i128, v: i128) {
        // A jump lands on an exact runtime. An already eligible task
        // must leave the fractional part of the current clock intact.
        if v > *base {
            *base = v;
            self.fraction = 0;
        }
    }
}

// Only adaptive ranks allocate a window. A Duration spans
// at most 94 bits, so summing 32 elapsed samples fits in i128.
struct LagWindow {
    total: i128,
    polls: u8,
    min: u64,
    max: u64,
}

impl LagWindow {
    fn observe(&mut self, elapsed: i128, limit: &mut u64) {
        const SAMPLES: u8 = 32;
        self.total += elapsed;
        self.polls += 1;
        if self.polls == SAMPLES {
            let mean = self.total / i128::from(SAMPLES);
            let target = mean.clamp(i128::from(self.min), i128::from(self.max));
            *limit = u64::midpoint(*limit, target as u64);
            self.total = 0;
            self.polls = 0;
        }
    }
}

enum Placement {
    Local,
    Import,
    Restore,
}

pub(super) struct Rank<T> {
    clock: Option<ServiceClock>,
    slots: Vec<Option<Entry<T>>>,
    // Only insert and remove change occupancy. Avoid counting bits in
    // both halves of the mask on every admission and service charge.
    len: usize,
    occupied: u128,
    sum: i128,
    base: i128,
    order: Order,
    fifo: bool,
    uniform: bool,
    grid: Grid,
    request: u64,
    indexed: bool,
    cooldown: u8,
}

impl<T> Rank<T> {
    pub fn new(fifo: bool) -> Self {
        Self {
            clock: None,
            slots: std::iter::repeat_with(|| None).take(CAP).collect(),
            len: 0,
            occupied: 0,
            sum: 0,
            base: 0,
            order: Order::new(),
            fifo,
            uniform: true,
            grid: Grid::new(),
            request: 1,
            indexed: false,
            cooldown: 0,
        }
    }

    pub fn len(&self) -> usize {
        debug_assert_eq!(self.len, self.occupied.count_ones() as usize);
        self.len
    }

    // Two-class workers set the request before the first admission.
    // A zero slice marks a renewable deadline. Only fresh entries need
    // the initial request, transfers already carry relative virtual time.
    pub fn unpack(&self, packet: Packet<T>) -> Entry<T> {
        match packet {
            Packet::Fresh(value, Duration::ZERO) => Entry {
                value,
                time: Service {
                    v: 0,
                    d: self.request.into(),
                    slice: 0,
                },
            },
            packet => packet.unpack(),
        }
    }

    pub fn mean(&self) -> i128 {
        if self.len == 0 {
            self.base
        } else if self.uniform {
            self.slots[self.order.next[CAP] as usize]
                .as_ref()
                .unwrap()
                .time
                .v
        } else {
            self.sum.div_euclid(self.len() as i128)
        }
    }

    pub fn enable_clock(&mut self, budget: Budget) -> io::Result<()> {
        debug_assert_eq!(self.len(), 0);
        let (min, initial, max) = budget.lag_bounds()?;
        self.clock = Some(ServiceClock {
            unserved: 0,
            protect_imports: false,
            offered_unserved: false,
            lag_limit: initial,
            adaptive: (min != max).then(|| {
                Box::new(LagWindow {
                    total: 0,
                    polls: 0,
                    min,
                    max,
                })
            }),
            fraction: 0,
        });
        Ok(())
    }

    pub fn protect_imports(&mut self) {
        debug_assert_eq!(self.len, 0);
        self.clock.as_mut().unwrap().protect_imports = true;
    }

    fn import(&self, time: &mut Service) {
        if let Some(clock) = &self.clock {
            let limit = i128::from(clock.lag_limit);
            let relative = time.v.clamp(-limit, limit);
            time.shift(self.base + relative - time.v);
        } else {
            time.shift(self.mean());
        }
    }

    // The empty-rank admission and theft fast paths bypass take().
    pub fn start_single(&mut self, time: &mut Service) {
        debug_assert_eq!(self.len(), 0);
        self.import(time);
        if let Some(clock) = &mut self.clock {
            clock.jump_to(&mut self.base, time.v);
        }
    }

    pub fn admit(&mut self, mut entry: Entry<T>) {
        self.import(&mut entry.time);
        self.place(entry, Placement::Import);
    }

    // Sole worker only. With peers, dispatch may also need to expose
    // part of the private set to thieves.
    pub fn admit_and_take(&mut self, mut entry: Entry<T>) -> Entry<T> {
        if self.try_rotate(&mut entry) {
            return entry;
        }
        self.admit(entry);
        self.take().unwrap()
    }

    // Fuse admit and take for an equal-key scan. The oldest wins the tie,
    // and the incoming task takes its slot at the back of the order. No
    // change to occupancy or sum. Keep both tasks' original renewal slices.
    fn try_rotate(&mut self, incoming: &mut Entry<T>) -> bool {
        if self.clock.is_some()
            || !self.uniform
            || self.indexed
            || self.len == 0
            || self.len() >= CROSSOVER
        {
            return false;
        }
        let id = self.order.next[CAP] as usize;
        let head = self.slots[id].as_mut().unwrap();
        if incoming.time.v != 0 || incoming.time.d != head.time.d - head.time.v {
            return false;
        }
        self.base = head.time.v;
        incoming.time.shift(self.base);
        std::mem::swap(head, incoming);
        self.order.remove(id);
        self.order.push(id);
        true
    }

    // Local continuations retain absolute service. Imports use admit.
    pub fn insert(&mut self, entry: Entry<T>) {
        self.place(entry, Placement::Local);
    }

    fn place(&mut self, entry: Entry<T>, placement: Placement) {
        let id = self.occupied.trailing_ones() as usize;
        assert!(id < CAP);
        if let Some(clock) = &mut self.clock
            && clock.protect_imports
        {
            // Only occupied bits matter. Overwrite on every slot reuse.
            let bit = 1u128 << id;
            let unserved = match placement {
                Placement::Local => false,
                Placement::Import => true,
                Placement::Restore => clock.offered_unserved,
            };
            if unserved {
                clock.unserved |= bit;
            } else {
                clock.unserved &= !bit;
            }
        }
        // Equal v and d imply that every member is eligible and the
        // first insertion wins. Removing an item preserves that proof.
        // After a mismatch, stay conservative until the set empties.
        if self.len == 0 {
            self.uniform = true;
        } else if self.uniform {
            let head = self.slots[self.order.next[CAP] as usize]
                .as_ref()
                .unwrap()
                .time;
            self.uniform = (head.v, head.d) == (entry.time.v, entry.time.d);
        }
        self.len += 1;
        self.occupied |= 1 << id;
        self.sum += entry.time.v;
        let restore = matches!(placement, Placement::Restore);
        if restore {
            self.order
                .insert_after(self.order.offered_prev as usize, id);
        } else {
            self.order.push(id);
        }
        let time = entry.time;
        self.slots[id] = Some(entry);
        if self.indexed {
            if restore && !self.grid.offered {
                // Bins changed during the offer. Rebuild from rank order
                // since previously distinct keys may now share a cell.
                self.rebuild();
            } else if !self.grid.add(id, time, restore) {
                self.indexed = false;
            }
        }
    }

    // One cell covers at most 16 bins between service and deadline.
    // Keep full keys, and discard all old bin coordinates atomically
    // from the owner's perspective. The next indexed take rebuilds.
    pub fn scale(&mut self, request: u64) {
        self.request = request;
        let width = request.div_ceil((OFFSETS - 1) as u64).next_power_of_two();
        let shift = width.trailing_zeros().max(SHIFT);
        if shift != self.grid.shift {
            self.indexed = false;
            self.cooldown = 0;
            self.grid.shift = shift;
        }
    }

    fn rebuild(&mut self) {
        self.grid = Grid {
            shift: self.grid.shift,
            ..Grid::new()
        };
        self.grid.origin = self
            .order
            .ids()
            .map(|i| self.slots[i].as_ref().unwrap().time.v >> self.grid.shift)
            .min()
            .unwrap();
        self.indexed = self.order.ids().all(|i| {
            self.grid
                .add(i, self.slots[i].as_ref().unwrap().time, false)
        });
        if !self.indexed {
            self.cooldown = 16
        }
    }

    pub fn take(&mut self) -> Option<Entry<T>> {
        self.take_for(false)
    }

    fn take_for(&mut self, offer: bool) -> Option<Entry<T>> {
        if self.len == 0 {
            return None;
        }
        let id = if let Some(clock) = &mut self.clock {
            // All eligible tasks tie on the first key. If none are
            // eligible, jump to the smallest v and break ties by d.
            // V can lie outside the grid, so use the exact scan here.
            let (id, next) = self
                .order
                .ids()
                .map(|i| {
                    let s = self.slots[i].as_ref().unwrap().time;
                    (i, (self.base.max(s.v), s.d, s.v))
                })
                .min_by_key(|&(_, key)| key)
                .unwrap();
            if offer {
                // At most one outstanding offer per clock rank.
                // Only its owner can restore it. A thief polls directly.
                clock.offered_unserved = clock.unserved & (1 << id) != 0;
            } else {
                clock.jump_to(&mut self.base, next.0);
            }
            id
        } else {
            self.select_mean()
        };
        if offer {
            self.order.offered_prev = self.order.prev[id];
            self.grid.offered = self.indexed;
        }
        self.remove(id)
    }

    fn select_mean(&mut self) -> usize {
        let mean = self.mean();
        if !self.fifo && !self.indexed && self.len() > CROSSOVER {
            if self.cooldown == 0 {
                self.rebuild()
            } else {
                self.cooldown -= 1
            }
        }
        // Hysteresis avoids rebuilding every time the set crosses 16.
        let id = if self.fifo || (self.uniform && !self.indexed) {
            self.order.next[CAP] as usize
        } else if self.indexed {
            self.grid.take(mean)
        } else {
            self.order
                .ids()
                .filter_map(|i| {
                    let slot = self.slots[i].as_ref().unwrap();
                    let s = slot.time;
                    (s.v <= mean).then_some((s.d, s.v, i))
                })
                .min_by_key(|&(d, v, _)| (d, v))
                .unwrap()
                .2
        };
        self.base = mean;
        id
    }

    fn remove(&mut self, id: usize) -> Option<Entry<T>> {
        let slot = self.slots[id].take().unwrap();
        self.order.remove(id);
        self.len -= 1;
        self.occupied &= !(1 << id);
        self.sum -= slot.time.v;
        if self.len() <= CROSSOVER / 2 {
            self.indexed = false;
            self.cooldown = 0;
        }
        Some(slot)
    }

    // The caller has claimed a replacement and reconciled
    // any outstanding offer. A successful steal leaves room for both.
    pub fn replace_max(
        &mut self,
        current: Entry<T>,
        incoming: Entry<T>,
        capacity: usize,
    ) -> Option<Entry<T>> {
        // Clock ranks never build the mean clock's destructive grid.
        debug_assert!(self.clock.is_some() && !self.indexed);
        debug_assert!(self.len < capacity && capacity <= CAP);
        if self.len + 1 < capacity {
            self.insert(current);
            self.admit(incoming);
            return None;
        }

        // Compare absolute v before importing. Strict comparison keeps
        // current on ties, then the oldest equal maximum in rank order.
        let unserved = self.clock.as_ref().unwrap().unserved;
        let mut highest = current.time.v;
        let mut victim = None;
        for id in self.order.ids() {
            let v = self.slots[id].as_ref().unwrap().time.v;
            if v > highest && unserved & (1 << id) == 0 {
                highest = v;
                victim = Some(id);
            }
        }
        let mut outgoing = if let Some(id) = victim {
            let resident = self.remove(id).unwrap();
            self.insert(current);
            resident
        } else {
            current
        };
        outgoing.time.shift(-self.base);
        self.admit(incoming);
        Some(outgoing)
    }

    // Only the most recent export can be restored. Exporting again
    // commits any earlier transfer to the public queue.
    pub fn export(&mut self) -> Option<Entry<T>> {
        // Only dispatch can skip idle virtual time on a service clock.
        let mut entry = self.take_for(true)?;
        entry.time.shift(-self.base);
        Some(entry)
    }

    // An unclaimed offer received no service. Restore its position
    // even if a requeued task took its slot in the meantime.
    pub fn restore_offer(&mut self, entry: Entry<T>) {
        self.place(entry, Placement::Restore);
    }

    pub fn reference(&self) -> i128 {
        self.base
    }

    pub fn finish_poll(&mut self, charged: Service, elapsed: i128, offered: usize) -> i128 {
        let Some(clock) = &mut self.clock else {
            return self.finish(charged);
        };
        // Count the candidate offered at dispatch even if a thief has
        // since claimed it. The next selection reconciles that offer.
        let n = self.len + 1 + offered;
        debug_assert!(n <= CAP && elapsed >= 0);
        if let Some(window) = &mut clock.adaptive {
            window.observe(elapsed, &mut clock.lag_limit);
        }
        // Elapsed is measured in ns. Carry sub-ns credit across polls
        // even when membership changes. One Duration fits in 94 bits.
        let fixed = elapsed << 32;
        let increment = if n.is_power_of_two() {
            fixed >> n.trailing_zeros()
        } else {
            fixed / n as i128
        };
        let progress = increment + i128::from(clock.fraction);
        clock.fraction = progress as u32;
        self.base += progress >> 32;
        self.base
    }

    pub fn finish(&mut self, charged: Service) -> i128 {
        let n = self.len() + 1;
        let sum = self.sum + charged.v;
        // Common sizes include one running task and a full batch of
        // eight. Arithmetic right shift rounds down even for negative lag.
        self.base = if n.is_power_of_two() {
            sum >> n.trailing_zeros()
        } else {
            sum.div_euclid(n as i128)
        };
        self.base
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(value: usize, v: i128, slice: u64) -> Entry<usize> {
        let mut time = Service::new(Duration::from_nanos(slice));
        time.shift(v);
        Entry { value, time }
    }

    // Remove the just-charged member and admit a neutral replacement.
    // Floor((0 + 1) / 2) keeps the last member ineligible in the control.
    #[test]
    fn mean_can_leave_a_resident_behind_neutral_imports() {
        let mut r = Rank::new(false);
        for id in 0..3 {
            r.insert(entry(id, i128::from(id == 2), 8));
        }
        for id in 3..103 {
            let mut item = r.take().unwrap();
            assert_ne!(item.value, 2);
            item.time.charge(120);
            assert_eq!(r.finish(item.time), 40);
            r.admit(entry(id, 0, 8));
            assert_eq!(r.mean(), 0);
        }
    }

    #[test]
    fn max_vruntime_compares_before_import_and_keeps_absolute_residents() {
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Fixed(Duration::from_nanos(50)))
            .unwrap();
        r.base = 100;
        r.insert(entry(1, 115, 4));
        r.insert(entry(2, 115, 9));
        // The largest deadline belongs to current. The incoming task
        // would have the largest v after clipping, but is not a victim.
        let out = r
            .replace_max(entry(3, 70, 100), entry(4, 200, 7), 3)
            .unwrap();
        assert_eq!((out.value, out.time.v, out.time.d), (1, 15, 19));
        assert_eq!(r.reference(), 100);
        assert_eq!(r.sum, 115 + 70 + 150);
        for expected in [(3, 70, 170), (2, 115, 124), (4, 150, 157)] {
            let item = r.take().unwrap();
            assert_eq!((item.value, item.time.v, item.time.d), expected);
        }
        assert!(r.take().is_none());
    }

    // A positive imported displacement can put a job at the back of
    // both queues. This is a limitation of this experimental policy.
    #[test]
    fn max_vruntime_can_evict_imports_without_a_poll() {
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Fixed(Duration::from_nanos(25)))
            .unwrap();
        r.base = 100;
        r.admit(entry(0, -25, 10));
        r.admit(entry(1, 25, 10));
        let mut next = entry(2, 25, 10);
        for expected in [1, 2, 1] {
            let mut current = r.take().unwrap();
            assert_eq!(current.value, 0);
            current.time.charge(10);
            r.finish_poll(current.time, 10, 0);
            next = r.replace_max(current, next, 2).unwrap();
            assert_eq!(next.value, expected);
        }
    }

    #[test]
    fn served_max_protects_every_admission_including_returning_tasks() {
        // Replay the unprotected example above. A new visit to the rank
        // needs another poll even when the task just left this worker.
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Fixed(Duration::from_nanos(25)))
            .unwrap();
        r.protect_imports();
        r.base = 100;
        r.admit(entry(0, -25, 10));
        r.admit(entry(1, 25, 10));
        let mut next = entry(2, 25, 10);
        let mut seen = [0; 3];
        for _ in 0..60 {
            let mut current = r.take().unwrap();
            let id = current.value;
            seen[id] += 1;
            current.time.charge(10);
            r.finish_poll(current.time, 10, 0);
            next = r.replace_max(current, next, 2).unwrap();
            assert_eq!(next.value, id);
        }
        assert!(seen.into_iter().all(|n| n > 1));
    }

    #[test]
    fn served_max_skips_unserved_maximum_and_can_evict_a_polled_import() {
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Fixed(Duration::from_nanos(100)))
            .unwrap();
        r.protect_imports();
        r.admit(entry(0, 0, 10));
        r.admit(entry(1, 90, 10));
        let mut item = r.take().unwrap();
        item.time.charge(40);
        r.finish_poll(item.time, 40, 0);
        r.insert(item);
        r.insert(entry(2, 40, 10));
        let out = r
            .replace_max(entry(3, 30, 10), entry(4, 100, 10), 4)
            .unwrap();
        assert_eq!((out.value, out.time.v, out.time.d), (0, 20, 30));
        assert_eq!(r.reference(), 20);
        assert_eq!(r.len(), 4);
    }

    #[test]
    fn served_max_preserves_offer_status_across_slot_reuse() {
        for served in [false, true] {
            let mut r = Rank::new(false);
            r.enable_clock(Budget::Fixed(Duration::from_nanos(100)))
                .unwrap();
            r.protect_imports();
            if served {
                r.insert(entry(0, 90, 10));
            } else {
                r.admit(entry(0, 90, 10));
            }
            let mut offer = r.export().unwrap();
            assert_eq!(r.reference(), 0);
            // The running job returned while the offer was outstanding.
            r.insert(entry(1, 20, 10));
            offer.time.shift(r.reference());
            r.restore_offer(offer);
            let out = r.replace_max(entry(2, 30, 10), entry(3, 0, 10), 3).unwrap();
            assert_eq!(out.value, if served { 0 } else { 2 });
        }
    }

    #[test]
    fn served_max_fills_stolen_slot_and_protects_the_highest_slot() {
        for capacity in [1, 2, CAP] {
            let mut r = Rank::new(false);
            r.enable_clock(Budget::Fixed(Duration::from_nanos(100)))
                .unwrap();
            r.protect_imports();
            if capacity > 1 {
                for id in 1..capacity {
                    r.admit(entry(id, 50, 10));
                }
                assert_eq!(r.export().unwrap().value, 1);
                assert!(
                    r.replace_max(entry(0, 10, 5), entry(capacity, 90, 10), capacity)
                        .is_none()
                );
                assert_eq!(r.take().unwrap().value, 0);
            }
            let out = r
                .replace_max(entry(0, 20, 5), entry(capacity + 1, 90, 10), capacity)
                .unwrap();
            assert_eq!(out.value, 0);
            assert_eq!(r.len(), capacity);
        }
    }

    #[test]
    fn max_vruntime_prefers_current_on_ties_even_at_capacity_one() {
        for capacity in [1, 4, CAP] {
            let mut r = Rank::new(false);
            r.enable_clock(Budget::Fixed(Duration::ZERO)).unwrap();
            r.base = 20;
            for i in 1..capacity {
                r.insert(entry(i, 12, 5));
            }
            let out = r
                .replace_max(entry(0, 12, 9), entry(capacity, 6, 5), capacity)
                .unwrap();
            assert_eq!((out.value, out.time.v, out.time.d), (0, -8, 1));
            assert_eq!(r.len(), capacity);
            for i in 1..=capacity {
                assert_eq!(r.take().unwrap().value, i);
            }
        }
    }

    #[test]
    fn max_vruntime_reconciles_an_offered_candidate_or_fills_a_stolen_slot() {
        for stolen in [false, true] {
            let mut r = Rank::new(false);
            r.enable_clock(Budget::Fixed(Duration::from_nanos(1)))
                .unwrap();
            r.base = 50;
            r.insert(entry(1, 65, 9));
            let mut offer = r.export().unwrap();
            assert_eq!(offer.time.v, 15);
            if !stolen {
                offer.time.shift(50);
                r.restore_offer(offer);
            }
            let out = r.replace_max(entry(2, 55, 1), entry(3, -100, 7), 2);
            assert_eq!(
                out.map(|x| (x.value, x.time.v)),
                (!stolen).then_some((1, 15))
            );
            assert_eq!(r.reference(), 50);
            assert_eq!(r.len(), 2);
            assert_eq!(r.take().unwrap().value, 3);
            assert_eq!(r.take().unwrap().value, 2);
        }
    }

    #[test]
    fn service_clock_retains_progress_after_replacement() {
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Fixed(Duration::from_nanos(0)))
            .unwrap();
        for id in 0..3 {
            r.insert(entry(id, i128::from(id == 2), 8));
        }
        for id in 0..3 {
            let mut item = r.take().unwrap();
            assert_eq!(item.value, id);
            item.time.charge(120);
            let expected = (id as i128 + 1) * 40;
            assert_eq!(r.finish_poll(item.time, 120, 0), expected);
            r.admit(entry(id + 3, -1000, 8));
            assert_eq!(r.reference(), expected);
        }
    }

    #[test]
    fn service_clock_jump_discards_only_pre_jump_fractions() {
        for direct in [false, true] {
            for lag in [0, 10] {
                let mut r = Rank::new(false);
                r.enable_clock(Budget::Fixed(Duration::from_nanos(50)))
                    .unwrap();
                // Split one nanosecond between two residents, then empty
                // the rank without losing the half-nanosecond remainder.
                r.insert(entry(0, 0, 8));
                assert_eq!(r.finish_poll(entry(1, 1, 8).time, 1, 0), 0);
                r.take().unwrap();

                let mut running = entry(2, lag, 10);
                if direct {
                    r.start_single(&mut running.time);
                } else {
                    r.admit(running);
                    running = r.take().unwrap();
                }
                assert_eq!(r.reference(), lag);
                r.insert(entry(3, lag + 1, 1));
                running.time.charge(1);
                r.finish_poll(running.time, 1, 0);
                r.insert(entry(4, lag, 8));
                // Only a dispatch without a jump can combine the halves
                // and make the earlier deadline eligible.
                let expected = if lag == 0 { 3 } else { 4 };
                assert_eq!(
                    r.take().unwrap().value,
                    expected,
                    "direct={direct} lag={lag}"
                );
            }
        }
    }

    #[test]
    fn service_clock_restores_offer_order_across_slot_reuse() {
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Fixed(Duration::from_nanos(50)))
            .unwrap();
        r.insert(entry(0, 0, 12));
        for id in 1..=3 {
            r.insert(entry(id, 0, 8));
        }
        let offer = r.export().unwrap();
        assert_eq!(offer.value, 1);
        r.insert(entry(4, 0, 8));
        r.restore_offer(offer);
        assert_eq!(
            r.order
                .ids()
                .map(|i| r.slots[i].as_ref().unwrap().value)
                .collect::<Vec<_>>(),
            [0, 1, 2, 3, 4]
        );
        for id in [1, 2, 3, 4, 0] {
            assert_eq!(r.take().unwrap().value, id);
        }
    }

    #[test]
    fn service_clock_offer_outlives_its_predecessor() {
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Fixed(Duration::from_nanos(50)))
            .unwrap();
        r.insert(entry(0, 0, 12));
        r.insert(entry(1, 0, 8));
        let offer = r.export().unwrap();
        assert_eq!(offer.value, 1);
        assert_eq!(r.take().unwrap().value, 0);
        r.insert(entry(2, 0, 8));
        r.restore_offer(offer);
        assert_eq!(r.take().unwrap().value, 1);
        assert_eq!(r.take().unwrap().value, 2);
    }

    #[test]
    fn service_clock_breaks_ties_by_runtime_then_rank_order_before_jumping() {
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Fixed(Duration::from_nanos(50)))
            .unwrap();
        r.base = 100;
        r.admit(entry(0, 0, 1));
        r.admit(entry(1, 0, 10));
        r.admit(entry(2, -5, 15));
        r.admit(entry(3, 2, 1));
        assert_eq!(r.take().unwrap().value, 0);

        // Tasks 1, 2 and 4 share deadline 110. Task 4 reuses slot
        // zero but must follow task 2, which has the same runtime.
        r.admit(entry(4, -5, 15));
        r.admit(entry(5, 1, 10));
        for id in [2, 4, 1] {
            assert_eq!(r.take().unwrap().value, id);
            assert_eq!(r.reference(), 100);
        }
        // No eligible task remains. Jump to 101 even though task 3
        // has an earlier deadline than task 5.
        for (id, clock) in [(5, 101), (3, 102)] {
            assert_eq!(r.take().unwrap().value, id);
            assert_eq!(r.reference(), clock);
        }
    }

    #[test]
    fn direct_import_clips_lag_and_renews_only_at_the_remaining_deadline() {
        for lag in [-250_001, -250_000, 0, 250_000, 250_001] {
            let mut r = Rank::<usize>::new(false);
            r.enable_clock(Budget::Fixed(Duration::from_micros(250)))
                .unwrap();
            r.base = 1_000_000;
            let mut time = Service::new(Duration::from_micros(8));
            time.charge(3_000);
            time.shift(lag - time.v);
            r.start_single(&mut time);

            let v = 1_000_000 + lag.clamp(-250_000, 250_000);
            assert_eq!(r.reference(), v.max(1_000_000));
            assert_eq!((time.v, time.d), (v, v + 5_000));
            time.charge(4_999);
            assert_eq!(time.d, v + 5_000);
            time.charge(1);
            assert_eq!((time.v, time.d), (v + 5_000, v + 13_000));
        }
    }

    #[test]
    fn service_clock_clips_imports_and_preserves_remaining_deadlines() {
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Fixed(Duration::from_nanos(5)))
            .unwrap();
        r.base = 100;
        r.admit(entry(0, 80, 7));
        r.admit(entry(1, -20, 20));
        // The later deadline wins since the first task is not eligible.
        let first = r.take().unwrap();
        assert_eq!((first.value, first.time.v, first.time.d), (1, 95, 115));
        let mut offer = r.export().unwrap();
        assert_eq!(r.reference(), 100);
        assert_eq!((offer.time.v, offer.time.d), (5, 12));
        offer.time.shift(100);
        r.restore_offer(offer);
        assert_eq!(r.take().unwrap().value, 0);
        assert_eq!(r.reference(), 105);
        let mut lone = Service::new(Duration::from_nanos(4));
        lone.shift(123);
        r.start_single(&mut lone);
        assert_eq!((lone.v, lone.d, r.reference()), (110, 114, 110));
    }

    #[test]
    fn invalid_lag_budgets_leave_the_clock_unchanged() {
        let ns = Duration::from_nanos;
        let over = ns(u64::MAX) + ns(1);
        let auto = |min, initial, max| Budget::Auto { min, initial, max };
        let mut r = Rank::<usize>::new(false);
        for invalid in [
            Budget::Fixed(over),
            Budget::Fixed(Duration::MAX),
            auto(ns(1), ns(2), over),
            auto(ns(3), ns(2), ns(1)),
            auto(ns(1), ns(0), ns(2)),
            auto(ns(1), ns(3), ns(2)),
        ] {
            assert_eq!(
                r.enable_clock(invalid).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert!(r.clock.is_none());
        }

        for initial in [ns(0), ns(u64::MAX)] {
            r.enable_clock(auto(ns(0), initial, ns(u64::MAX))).unwrap();
            assert!(r.enable_clock(Budget::Fixed(over)).is_err());
            assert_eq!(
                u128::from(r.clock.as_ref().unwrap().lag_limit),
                initial.as_nanos()
            );
        }
    }

    #[test]
    fn learned_lag_only_changes_new_imports_after_complete_windows() {
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Auto {
            initial: Duration::from_nanos(100),
            min: Duration::from_nanos(20),
            max: Duration::from_nanos(200),
        })
        .unwrap();
        r.admit(entry(1, -500, 7));
        let mut time = entry(0, 0, 7).time;
        // Alternate samples with mean 60, then saturate each bound.
        for (i, elapsed) in (0..32)
            .map(|i| 120 * (i % 2))
            .chain([1000; 32])
            .chain([1; 32])
            .enumerate()
        {
            time.charge(elapsed);
            r.finish_poll(time, elapsed, 0);
            let limit = [100, 80, 140, 80][(i + 1) / 32];
            for sign in [-1, 1] {
                let mut imported = entry(2, sign * 500, 7).time;
                r.import(&mut imported);
                assert_eq!(imported.v - r.reference(), sign * limit);
                assert_eq!(imported.d - imported.v, 7);
            }
        }
        assert_eq!(r.take().unwrap().time.v, -100);
    }

    #[test]
    fn fixed_lag_ignores_poll_costs() {
        let mut r = Rank::<usize>::new(false);
        r.enable_clock(Budget::Fixed(Duration::ZERO)).unwrap();
        let mut time = entry(0, 0, 7).time;
        for _ in 0..64 {
            time.charge(1000);
            r.finish_poll(time, 1000, 0);
        }
        let mut imported = entry(1, -500, 7).time;
        r.import(&mut imported);
        assert_eq!(imported.v, r.reference());
    }

    #[test]
    fn fractions_survive_repolls_and_unclaimed_offers() {
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Fixed(Duration::from_nanos(8)))
            .unwrap();
        for i in 0..4 {
            r.admit(entry(i, 0, 8));
        }
        let mut item = r.take().unwrap();
        let mut offer = r.export().unwrap();
        let origin = r.reference();
        for i in 1..=9 {
            item.time.charge(1);
            assert_eq!(r.finish_poll(item.time, 1, 1), i / 4);
        }
        offer.time.shift(origin);
        assert_eq!(offer.time.v, 0);
        r.restore_offer(offer);
        item.time.charge(3);
        assert_eq!(r.finish_poll(item.time, 3, 0), 3);
    }

    #[test]
    fn service_clock_uses_exact_eligibility_for_full_sets() {
        let mut r = Rank::new(false);
        r.enable_clock(Budget::Fixed(Duration::from_nanos(u64::MAX)))
            .unwrap();
        for i in 0..CAP {
            r.insert(entry(i, 2_000_000 - i as i128, 100));
        }
        for i in (0..CAP).rev() {
            assert_eq!(r.take().unwrap().value, i);
            assert_eq!(r.reference(), 2_000_000 - i as i128);
        }
    }

    #[test]
    fn mean_rank_restores_unclaimed_ties_in_scan_and_grid() {
        for len in [2, CROSSOVER + 1, CAP - 1] {
            let mut rank = Rank::new(false);
            for id in 0..len {
                rank.insert(entry(id, 40, 8));
            }
            let mut offer = rank.export().unwrap();
            assert_eq!(offer.value, 0);
            assert_eq!(rank.indexed, len > CROSSOVER);
            // The returning packet must precede even a new equal-key
            // entry that reused its slot while the offer was out.
            offer.time.shift(rank.reference());
            rank.insert(entry(len, 40, 8));
            rank.restore_offer(offer);
            for expected in 0..=len {
                assert_eq!(rank.take().unwrap().value, expected, "len={len}");
            }
        }
    }

    #[test]
    fn indexed_offer_returns_to_the_front_of_its_cell() {
        let mut rank = Rank::new(false);
        for id in 0..CAP {
            rank.insert(entry(id, 0, 1));
        }
        let offer = rank.export().unwrap();
        assert!(rank.indexed);
        rank.restore_offer(offer);
        assert!(rank.indexed);
        assert_eq!(rank.take().unwrap().value, 0);
    }

    #[test]
    fn restored_offer_obeys_rank_order_after_cells_merge() {
        let mut rank = Rank::new(false);
        for id in 0..CAP {
            rank.insert(entry(id, 0, if id == 2 { 1 } else { 2048 }));
        }
        let offer = rank.export().unwrap();
        assert_eq!(offer.value, 2);
        // Rebuild with a coarser grid while the offer is out. Task 2
        // used to head its own cell, but now shares one with task 1.
        rank.scale(1_000_000);
        assert_eq!(rank.take().unwrap().value, 0);
        assert!(rank.indexed);
        rank.restore_offer(offer);
        for expected in [1, 2, 3] {
            assert_eq!(rank.take().unwrap().value, expected);
        }
    }

    #[test]
    fn fifo_offer_keeps_its_position_when_unclaimed() {
        let mut rank = Rank::new(true);
        for id in 0..CAP {
            rank.insert(entry(id, id as i128, 8));
        }
        let mut offer = rank.export().unwrap();
        offer.time.shift(rank.reference());
        rank.restore_offer(offer);
        for id in 0..CAP {
            assert_eq!(rank.take().unwrap().value, id);
        }
    }

    #[test]
    fn direct_long_admission_resolves_the_current_request_once() {
        let mut rank = Rank::new(false);
        rank.scale(8_000);
        let first = rank.unpack(Packet::Fresh(1, Duration::ZERO));
        assert_eq!(
            (first.time.v, first.time.d, first.time.slice),
            (0, 8_000, 0)
        );
        rank.scale(9_000);
        let next = rank.unpack(Packet::Fresh(2, Duration::ZERO));
        assert_eq!((next.time.d, next.time.slice), (9_000, 0));
        let transferred = rank.unpack(first.into());
        assert_eq!((transferred.time.d, transferred.time.slice), (8_000, 0));
        let explicit = rank.unpack(Packet::Fresh(3, Duration::from_nanos(42)));
        assert_eq!((explicit.time.d, explicit.time.slice), (42, 42));
    }

    #[test]
    fn fresh_packets_defer_slice_conversion_without_truncation() {
        for slice in [Duration::ZERO, Duration::from_micros(8), Duration::MAX] {
            let item = Packet::Fresh(7, slice).unpack();
            let ns = (slice.as_nanos() as i128).max(1);
            assert_eq!(item.value, 7);
            assert_eq!((item.time.v, item.time.d, item.time.slice), (0, ns, ns));
        }
    }

    #[test]
    fn transfers_preserve_lag_deadline_and_renewal_across_width_boundaries() {
        let min = i128::from(i64::MIN);
        let max = i128::from(i64::MAX);
        for (v, d, slice, wide) in [
            (-20, -8, 80, false),
            (min, min + 1, 1, false),
            (0, max, max, false),
            (min - 1, min + 1, 2, true),
            (max - 1, max + 1, 2, true),
            (-1, 1, max + 1, true),
        ] {
            let packet = Packet::from(Entry {
                value: 42,
                time: Service { v, d, slice },
            });
            assert_eq!(matches!(packet, Packet::Wide(_)), wide);
            let Entry { value, mut time } = packet.unpack();
            assert_eq!((value, time.v, time.d, time.slice), (42, v, d, slice));
            time.charge(d - v);
            assert_eq!((time.v, time.d), (d, d + slice));
        }
    }

    #[test]
    fn uniform_rotation_matches_admit_then_take_and_preserves_renewal() {
        for len in 0..=CROSSOVER {
            let mut q = Rank::new(false);
            let mut control = Rank::new(false);
            for i in 0..len {
                q.insert(entry(i, -15, 8));
                control.insert(entry(i, -15, 8));
            }
            for mut mismatch in [entry(len, 1, 7), entry(len, 0, 7)] {
                let original = (mismatch.time.v, mismatch.time.d);
                assert!(!q.try_rotate(&mut mismatch));
                assert_eq!((mismatch.time.v, mismatch.time.d), original);
            }
            let make = || {
                let mut t = entry(len, -1, 9);
                t.time.charge(1);
                t
            };
            let mut item = make();
            let rotated = q.try_rotate(&mut item);
            assert_eq!(rotated, (1..CROSSOVER).contains(&len));
            if !rotated {
                continue;
            }
            control.admit(make());
            let mut expected = control.take().unwrap();
            assert_eq!(q.reference(), control.reference());
            assert_eq!(q.sum, control.sum);
            loop {
                item.time.charge(9);
                expected.time.charge(9);
                assert_eq!(
                    (item.value, item.time.v, item.time.d),
                    (expected.value, expected.time.v, expected.time.d)
                );
                let total = control.sum + expected.time.v;
                assert_eq!(
                    q.finish(item.time),
                    total.div_euclid(control.len() as i128 + 1)
                );
                if q.len() == 0 {
                    break;
                }
                item = q.take().unwrap();
                expected = control.take().unwrap();
            }
            assert_eq!(control.len(), 0);
        }
    }

    #[test]
    fn eligibility_precedes_deadline_and_yield_keeps_service() {
        let mut q = Rank::new(false);
        q.insert(entry(0, 0, 8));
        q.insert(entry(1, 2, 2));
        q.insert(entry(2, 4, 1));
        let mut item = q.take().unwrap();
        assert_eq!(item.value, 1);
        item.time.charge(1);
        assert_eq!(item.time.d, 4);
        item.time.charge(10);
        assert_eq!((item.time.v, item.time.d), (13, 15));
        assert_eq!(q.finish(item.time), 5);
        q.insert(item);
        assert_eq!(q.take().unwrap().value, 2);
        assert_eq!(q.take().unwrap().value, 0);
    }

    #[test]
    fn export_preserves_relative_service_and_remaining_slice() {
        let mut a = Rank::new(false);
        a.insert(entry(1, 10, 8));
        a.insert(entry(2, 30, 8));
        let item = a.export().unwrap();
        assert_eq!((item.time.v, item.time.d), (-10, -2));
        let mut b = Rank::new(false);
        b.insert(entry(3, 1000, 8));
        b.admit(item);
        let item = b.take().unwrap();
        assert_eq!((item.value, item.time.v, item.time.d), (1, 990, 998));
    }

    #[test]
    fn retreat_revokes_a_previously_eligible_deadline() {
        let mut grid = Grid::new();
        assert!(grid.add(0, entry(0, 0, 8192).time, false));
        let fast = entry(1, 2048, 2048).time;
        assert!(grid.add(1, fast, false));
        assert_eq!(grid.take(3072), 1);
        assert!(grid.add(1, fast, false));
        assert_eq!(grid.take(1024), 0);
        assert_eq!(grid.take(2048), 1);
    }

    #[test]
    fn full_cell_is_fifo_and_spread_falls_back_then_recovers() {
        let mut q = Rank::new(false);
        for i in 0..CAP {
            q.insert(entry(i, -100, 1));
        }
        for i in 0..32 {
            assert_eq!(q.take().unwrap().value, i);
            assert!(q.indexed);
        }
        q.insert(entry(CAP, -1_000_000, 8));
        assert_eq!(q.take().unwrap().value, CAP);
        assert!(!q.indexed);
        for i in 32..64 {
            assert_eq!(q.take().unwrap().value, i);
        }
        assert!(q.indexed);
        q.insert(entry(CAP, -100, 20000));
        assert_eq!(q.take().unwrap().value, 64);
        assert!(!q.indexed);
    }

    #[test]
    fn scale_invalidates_rows_without_changing_service() {
        let mut q = Rank::new(false);
        for i in 0..CAP {
            q.insert(entry(i, 0, 1_000_000));
        }
        q.scale(1_000_000);
        assert_eq!(q.grid.shift, 16);
        assert_eq!(q.take().unwrap().value, 0);
        assert!(q.indexed);
        q.scale(8_000);
        assert!(!q.indexed);
        let next = q.take().unwrap();
        assert_eq!((next.value, next.time.d), (1, 1_000_000));
        q.scale(1_000_000);
        assert_eq!(q.take().unwrap().value, 2);
        assert!(q.indexed);
    }

    #[test]
    fn membership_and_charge_match_a_scan_of_the_same_keys() {
        let mut q = Rank::new(false);
        let mut seed = 77u64;
        let mut random = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let mut indexed = 0;
        let mut oracle = Vec::new();
        for i in 0..10_000 {
            assert_eq!(q.len(), oracle.len());
            let target = 1 + (i / 40 % CAP);
            if q.len() < target {
                let mut e = entry(i, i128::from(random() % 6000) - 3000, 1 + random() % 16000);
                e.time.shift(q.mean());
                oracle.push((i, e.time));
                q.insert(e);
            }
            let mean = oracle
                .iter()
                .map(|(_, t)| t.v)
                .sum::<i128>()
                .div_euclid(oracle.len() as i128);
            assert_eq!(mean, q.mean());
            let last_grid_pick = q.indexed && q.len() == CROSSOVER / 2 + 1;
            let mut e = q.take().unwrap();
            let shift = if q.indexed || last_grid_pick {
                indexed += 1;
                SHIFT
            } else {
                0
            };
            let (pos, _) = oracle
                .iter()
                .enumerate()
                .filter(|(_, (_, t))| (t.v >> shift) <= (mean >> shift))
                .min_by_key(|(_, (_, t))| (t.d >> shift, t.v >> shift))
                .unwrap();
            assert_eq!(e.value, oracle.remove(pos).0);
            e.time.charge(i128::from(1 + random() % 3500));
            q.finish(e.time);
            if q.len() < target && i % 23 != 0 {
                oracle.push((e.value, e.time));
                q.insert(e);
            }
        }
        assert!(indexed > 5000);
    }
}
