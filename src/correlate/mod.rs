use crate::error::{Error, Result};
use crate::types::{ClockDomain, ExchangeKey, SampleDisposition, SourceId, Timestamp};
use crate::wire::Message;
use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CorrelatorConfig {
    pub max_inflight: usize,
    pub exchange_timeout_ns: i64,
    pub max_abs_correction_ns: i64,
}

impl Default for CorrelatorConfig {
    fn default() -> Self {
        Self { max_inflight: 1024, exchange_timeout_ns: 2_000_000_000, max_abs_correction_ns: 1_000_000_000 }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TimestampSample {
    pub key: ExchangeKey,
    pub timestamp_domain: ClockDomain,
    pub t1_master_send: i64,
    pub t2_local_receive: i64,
    pub t3_local_send: i64,
    pub t4_master_receive: i64,
    pub sync_correction_ns: i64,
    pub delay_correction_ns: i64,
    pub offset_ns: i64,
    pub mean_path_delay_ns: i64,
    pub completed_at_ns: i64,
}

impl TimestampSample {
    pub fn calculate(
        key: ExchangeKey,
        t1: Timestamp,
        t2: Timestamp,
        t3: Timestamp,
        t4: Timestamp,
        sync_correction_ns: i64,
        delay_correction_ns: i64,
        completed_at_ns: i64,
    ) -> Result<Self> {
        if !(t1.domain == t2.domain && t2.domain == t3.domain && t3.domain == t4.domain) {
            return Err(Error::DomainMismatch);
        }
        let forward = t2.nanos.saturating_sub(t1.nanos).saturating_sub(sync_correction_ns);
        let reverse = t4.nanos.saturating_sub(t3.nanos).saturating_sub(delay_correction_ns);
        let offset = forward.saturating_sub(reverse) / 2;
        let delay = forward.saturating_add(reverse) / 2;
        Ok(Self {
            key,
            timestamp_domain: t1.domain,
            t1_master_send: t1.nanos,
            t2_local_receive: t2.nanos,
            t3_local_send: t3.nanos,
            t4_master_receive: t4.nanos,
            sync_correction_ns,
            delay_correction_ns,
            offset_ns: offset,
            mean_path_delay_ns: delay,
            completed_at_ns,
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct MessageSlots {
    sync: bool,
    follow_up: bool,
    delay_req: bool,
    delay_resp: bool,
}

#[derive(Clone, Debug)]
struct PartialExchange {
    key: ExchangeKey,
    t1: Option<Timestamp>,
    t2: Option<Timestamp>,
    t3: Option<Timestamp>,
    t4: Option<Timestamp>,
    /// One bit per message type so a retransmitted frame never fills a slot twice.
    received: MessageSlots,
    sync_correction_ns: i64,
    delay_correction_ns: i64,
    first_seen_ns: i64,
    last_seen_ns: i64,
}

impl PartialExchange {
    fn new(key: ExchangeKey, now_ns: i64) -> Self {
        Self {
            key,
            t1: None,
            t2: None,
            t3: None,
            t4: None,
            received: MessageSlots::default(),
            sync_correction_ns: 0,
            delay_correction_ns: 0,
            first_seen_ns: now_ns,
            last_seen_ns: now_ns,
        }
    }

    fn complete(&self) -> bool { self.t1.is_some() && self.t2.is_some() && self.t3.is_some() && self.t4.is_some() }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrphanReport {
    pub key: ExchangeKey,
    pub missing_t1: bool,
    pub missing_t2: bool,
    pub missing_t3: bool,
    pub missing_t4: bool,
    pub age_ns: i64,
}

#[derive(Clone, Debug)]
pub struct IngestResult {
    pub sample: Option<TimestampSample>,
    pub disposition: SampleDisposition,
}

pub struct Correlator {
    config: CorrelatorConfig,
    active_source: Option<SourceId>,
    active_epoch: u64,
    exchanges: HashMap<ExchangeKey, PartialExchange>,
    insertion_order: VecDeque<ExchangeKey>,
    /// Keys already settled, either by publishing a sample or by timing out as an
    /// orphan.  Prevents a late or retransmitted frame from reopening the exchange
    /// and publishing a second sample under the same identity.
    settled: HashSet<ExchangeKey>,
    settled_order: VecDeque<ExchangeKey>,
    orphaned: Vec<OrphanReport>,
}

impl Correlator {
    pub fn new(config: CorrelatorConfig) -> Self {
        Self {
            config,
            active_source: None,
            active_epoch: 0,
            exchanges: HashMap::new(),
            insertion_order: VecDeque::new(),
            settled: HashSet::new(),
            settled_order: VecDeque::new(),
            orphaned: Vec::new(),
        }
    }

    pub fn set_active_source(&mut self, source: Option<SourceId>, epoch: u64, now_ns: i64) {
        if epoch == self.active_epoch && source == self.active_source { return; }
        self.expire_all(now_ns);
        // Every retained key carries the old epoch (or belongs to the old source),
        // so it can never match a frame keyed under the new generation; drop the
        // bookkeeping to keep memory bounded across source switches.
        self.settled.clear();
        self.settled_order.clear();
        self.active_source = source;
        self.active_epoch = epoch;
    }

    pub fn ingest(&mut self, message: &Message, local_timestamp: Timestamp, now_ns: i64) -> Result<IngestResult> {
        self.expire(now_ns);
        let header = message.header();
        // The exchange identity is the four-tuple (source, domain, sequence,
        // election generation): a frame from another source, domain or generation
        // can never fill another exchange's slot.
        let key = ExchangeKey { source: header.source, domain: header.domain, sequence: header.sequence, epoch: self.active_epoch };
        if self.settled.contains(&key) {
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::Duplicate });
        }
        if self.active_source != Some(header.source) {
            // Frames from a previous source or a generation that is no longer
            // active are rejected before they can touch any new exchange.
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::StaleEpoch });
        }
        if header.correction_nanos.unsigned_abs() > self.config.max_abs_correction_ns as u64 {
            return Err(Error::InvalidData("correction exceeds configured bound".into()));
        }
        // Announce and SourceState carry no exchange timestamps; never let them
        // open an empty partial that would later time out as a phantom orphan.
        match message {
            Message::Sync { .. }
            | Message::FollowUp { .. }
            | Message::DelayReq { .. }
            | Message::DelayResp { .. } => {}
            Message::Announce { .. } | Message::SourceState { .. } => {
                return Ok(IngestResult { sample: None, disposition: SampleDisposition::Accepted });
            }
        }
        let is_new = !self.exchanges.contains_key(&key);
        if is_new {
            self.exchanges.insert(key, PartialExchange::new(key, now_ns));
            self.insertion_order.push_back(key);
        }
        let partial = self.exchanges.get_mut(&key).expect("inserted exchange");
        partial.last_seen_ns = now_ns;
        // Idempotency per message type: a retransmitted or reordered duplicate of
        // a frame already applied to this exchange changes no field and, in
        // particular, never feeds the correction accumulator a second time.
        let already_received = match message {
            Message::Sync { .. } => partial.received.sync,
            Message::FollowUp { .. } => partial.received.follow_up,
            Message::DelayReq { .. } => partial.received.delay_req,
            Message::DelayResp { .. } => partial.received.delay_resp,
            _ => unreachable!("non-time messages return above"),
        };
        if already_received {
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::Duplicate });
        }
        match message {
            Message::Sync { origin, .. } => {
                partial.received.sync = true;
                partial.t2 = Some(local_timestamp);
                // The Sync's own correction is counted exactly once, regardless of
                // whether it lands before or after its FollowUp.
                partial.sync_correction_ns = partial.sync_correction_ns.saturating_add(header.correction_nanos);
                if let Some(origin) = origin { partial.t1 = Some(*origin); }
            }
            Message::FollowUp { precise_origin, .. } => {
                partial.received.follow_up = true;
                partial.t1 = Some(*precise_origin);
                // FollowUp holds the remainder of the Sync correction; add it to
                // whatever the Sync already contributed instead of overwriting it.
                partial.sync_correction_ns = partial.sync_correction_ns.saturating_add(header.correction_nanos);
            }
            Message::DelayReq { sent_at, .. } => {
                partial.received.delay_req = true;
                partial.t3 = Some(*sent_at);
            }
            Message::DelayResp { request_received_at, .. } => {
                partial.received.delay_resp = true;
                partial.t4 = Some(*request_received_at);
                partial.delay_correction_ns = header.correction_nanos;
            }
            _ => unreachable!("non-time messages return above"),
        }
        if !partial.complete() {
            self.enforce_capacity(now_ns);
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::Accepted });
        }
        let partial = self.exchanges.remove(&key).unwrap();
        self.insertion_order.retain(|candidate| *candidate != key);
        let sample = TimestampSample::calculate(
            partial.key,
            partial.t1.unwrap(), partial.t2.unwrap(), partial.t3.unwrap(), partial.t4.unwrap(),
            partial.sync_correction_ns, partial.delay_correction_ns, now_ns,
        )?;
        self.mark_settled(key);
        let disposition = if sample.mean_path_delay_ns < 0 { SampleDisposition::NegativeDelay } else { SampleDisposition::Accepted };
        Ok(IngestResult { sample: Some(sample), disposition })
    }

    pub fn ingest_sample(&mut self, sample: TimestampSample) -> IngestResult {
        if sample.key.epoch != self.active_epoch || self.active_source != Some(sample.key.source) {
            return IngestResult { sample: None, disposition: SampleDisposition::StaleEpoch };
        }
        if !self.settled.insert(sample.key) {
            return IngestResult { sample: None, disposition: SampleDisposition::Duplicate };
        }
        self.settled_order.push_back(sample.key);
        self.trim_settled();
        let disposition = if sample.mean_path_delay_ns < 0 { SampleDisposition::NegativeDelay } else { SampleDisposition::Accepted };
        IngestResult { sample: Some(sample), disposition }
    }

    fn mark_settled(&mut self, key: ExchangeKey) {
        if self.settled.insert(key) {
            self.settled_order.push_back(key);
            self.trim_settled();
        }
    }

    fn trim_settled(&mut self) {
        while self.settled_order.len() > self.config.max_inflight {
            if let Some(oldest) = self.settled_order.pop_front() {
                self.settled.remove(&oldest);
            }
        }
    }

    fn enforce_capacity(&mut self, now_ns: i64) {
        while self.exchanges.len() > self.config.max_inflight {
            let Some(oldest) = self.insertion_order.pop_front() else { break; };
            if let Some(partial) = self.exchanges.remove(&oldest) {
                self.record_orphan(&partial, now_ns);
                self.mark_settled(oldest);
            }
        }
    }

    pub fn expire(&mut self, now_ns: i64) {
        let expired: Vec<_> = self.exchanges.iter()
            .filter(|(_, partial)| now_ns.saturating_sub(partial.first_seen_ns) > self.config.exchange_timeout_ns)
            .map(|(key, _)| *key).collect();
        for key in expired {
            if let Some(partial) = self.exchanges.remove(&key) {
                self.record_orphan(&partial, now_ns);
                self.mark_settled(key);
            }
            self.insertion_order.retain(|candidate| *candidate != key);
        }
    }

    fn expire_all(&mut self, now_ns: i64) {
        let exchanges = std::mem::take(&mut self.exchanges);
        for partial in exchanges.values() {
            self.record_orphan(partial, now_ns);
            self.mark_settled(partial.key);
        }
        self.insertion_order.clear();
    }

    fn record_orphan(&mut self, partial: &PartialExchange, now_ns: i64) {
        self.orphaned.push(OrphanReport {
            key: partial.key,
            missing_t1: partial.t1.is_none(), missing_t2: partial.t2.is_none(),
            missing_t3: partial.t3.is_none(), missing_t4: partial.t4.is_none(),
            age_ns: now_ns.saturating_sub(partial.first_seen_ns),
        });
    }

    pub fn orphans(&self) -> &[OrphanReport] { &self.orphaned }
    pub fn inflight(&self) -> usize { self.exchanges.len() }
    pub fn active_epoch(&self) -> u64 { self.active_epoch }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{ClockQuality, Header};

    fn header(sequence: u16) -> Header {
        Header { domain: 1, sequence, source: SourceId::from_u64(1), flags: Header::TWO_STEP, correction_nanos: 0 }
    }

    fn header_with(sequence: u16, source: u64, domain: u8, correction: i64) -> Header {
        Header { domain, sequence, source: SourceId::from_u64(source), flags: Header::TWO_STEP, correction_nanos: correction }
    }

    fn config() -> CorrelatorConfig {
        CorrelatorConfig { max_inflight: 8, exchange_timeout_ns: 100, ..CorrelatorConfig::default() }
    }

    #[test]
    fn out_of_order_two_step_exchange_completes() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let d = ClockDomain::Simulated;
        let messages = [
            Message::FollowUp { header: header(7), precise_origin: Timestamp::new(d, 1_000) },
            Message::Sync { header: header(7), origin: None },
            Message::DelayReq { header: header(7), sent_at: Timestamp::new(d, 2_100) },
            Message::DelayResp { header: header(7), request_received_at: Timestamp::new(d, 2_180), requester: SourceId::from_u64(9) },
        ];
        c.ingest(&messages[0], Timestamp::new(d, 0), 1).unwrap();
        c.ingest(&messages[1], Timestamp::new(d, 1_120), 2).unwrap();
        c.ingest(&messages[2], Timestamp::new(d, 2_100), 3).unwrap();
        let result = c.ingest(&messages[3], Timestamp::new(d, 0), 4).unwrap();
        let sample = result.sample.unwrap();
        assert_eq!(sample.mean_path_delay_ns, 100);
        assert_eq!(sample.offset_ns, 20);
    }

    #[test]
    fn switching_epoch_orphans_old_exchange() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        c.ingest(&Message::Sync { header: header(2), origin: None }, Timestamp::new(ClockDomain::Simulated, 10), 1).unwrap();
        c.set_active_source(Some(SourceId::from_u64(2)), 2, 2);
        assert_eq!(c.inflight(), 0);
        assert_eq!(c.orphans().len(), 1);
    }

    #[test]
    fn follow_up_before_sync_merges_both_corrections_once() {
        // FollowUp correction 10 lands first; the later Sync correction 30 must be
        // added, not overwrite it.  Combined sync correction is therefore 40.
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let d = ClockDomain::Simulated;
        let messages = [
            Message::FollowUp { header: header_with(5, 1, 1, 10), precise_origin: Timestamp::new(d, 1_000) },
            Message::Sync { header: header_with(5, 1, 1, 30), origin: None },
            Message::DelayReq { header: header_with(5, 1, 1, 0), sent_at: Timestamp::new(d, 2_100) },
            Message::DelayResp { header: header_with(5, 1, 1, 20), request_received_at: Timestamp::new(d, 2_180), requester: SourceId::from_u64(9) },
        ];
        c.ingest(&messages[0], Timestamp::new(d, 0), 1).unwrap();
        c.ingest(&messages[1], Timestamp::new(d, 1_120), 2).unwrap();
        c.ingest(&messages[2], Timestamp::new(d, 2_100), 3).unwrap();
        let sample = c.ingest(&messages[3], Timestamp::new(d, 0), 4).unwrap().sample.unwrap();
        assert_eq!(sample.sync_correction_ns, 40);
        assert_eq!(sample.delay_correction_ns, 20);
        // forward = (1120 - 1000) - 40 = 80; reverse = (2180 - 2100) - 20 = 60.
        assert_eq!(sample.offset_ns, 10);
        assert_eq!(sample.mean_path_delay_ns, 70);
    }

    #[test]
    fn duplicate_follow_up_and_sync_are_idempotent() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let d = ClockDomain::Simulated;
        let follow = Message::FollowUp { header: header_with(9, 1, 1, 10), precise_origin: Timestamp::new(d, 1_000) };
        let sync = Message::Sync { header: header_with(9, 1, 1, 30), origin: None };
        let req = Message::DelayReq { header: header(9), sent_at: Timestamp::new(d, 2_100) };
        let resp = Message::DelayResp { header: header_with(9, 1, 1, 20), request_received_at: Timestamp::new(d, 2_180), requester: SourceId::from_u64(9) };
        c.ingest(&follow, Timestamp::new(d, 0), 1).unwrap();
        c.ingest(&sync, Timestamp::new(d, 1_120), 2).unwrap();
        // Retransmitted frames of types already applied must not mutate anything.
        let repeat_follow = c.ingest(&follow, Timestamp::new(d, 9_999), 3).unwrap();
        assert_eq!(repeat_follow.disposition, SampleDisposition::Duplicate);
        assert!(repeat_follow.sample.is_none());
        let repeat_sync = c.ingest(&sync, Timestamp::new(d, 8_888), 4).unwrap();
        assert_eq!(repeat_sync.disposition, SampleDisposition::Duplicate);
        c.ingest(&req, Timestamp::new(d, 2_100), 5).unwrap();
        let sample = c.ingest(&resp, Timestamp::new(d, 0), 6).unwrap().sample.unwrap();
        // Corrections counted once (40, not 50) and t2 kept the first Sync value.
        assert_eq!(sample.sync_correction_ns, 40);
        assert_eq!(sample.t2_local_receive, 1_120);
        assert_eq!(sample.offset_ns, 10);
        assert_eq!(sample.mean_path_delay_ns, 70);
    }

    #[test]
    fn a_completed_exchange_publishes_only_one_sample() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let d = ClockDomain::Simulated;
        let follow = Message::FollowUp { header: header(4), precise_origin: Timestamp::new(d, 1_000) };
        let sync = Message::Sync { header: header(4), origin: None };
        let req = Message::DelayReq { header: header(4), sent_at: Timestamp::new(d, 2_100) };
        let resp = Message::DelayResp { header: header(4), request_received_at: Timestamp::new(d, 2_180), requester: SourceId::from_u64(9) };
        for message in [&follow, &sync, &req, &resp] {
            c.ingest(message, Timestamp::new(d, 0), 1).unwrap();
        }
        assert_eq!(c.inflight(), 0);
        // Every later frame carrying the same identity is a duplicate, never a
        // second sample.
        for message in [&follow, &sync, &req, &resp] {
            let result = c.ingest(message, Timestamp::new(d, 0), 2).unwrap();
            assert_eq!(result.disposition, SampleDisposition::Duplicate);
            assert!(result.sample.is_none());
        }
    }

    #[test]
    fn timed_out_exchange_reports_exactly_which_fields_are_missing() {
        let mut c = Correlator::new(config());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let d = ClockDomain::Simulated;
        // Sync supplies t2, DelayReq supplies t3; t1 and t4 never arrive.
        c.ingest(&Message::Sync { header: header(6), origin: None }, Timestamp::new(d, 120), 1).unwrap();
        c.ingest(&Message::DelayReq { header: header(6), sent_at: Timestamp::new(d, 2_100) }, Timestamp::new(d, 2_100), 2).unwrap();
        assert_eq!(c.inflight(), 1);
        c.expire(200);
        assert_eq!(c.inflight(), 0);
        let orphan = c.orphans().last().unwrap();
        assert_eq!(orphan.key.sequence, 6);
        assert!(orphan.missing_t1);
        assert!(!orphan.missing_t2);
        assert!(!orphan.missing_t3);
        assert!(orphan.missing_t4);
        assert_eq!(orphan.age_ns, 199);
    }

    #[test]
    fn late_frame_after_timeout_cannot_republish() {
        let mut c = Correlator::new(config());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let d = ClockDomain::Simulated;
        let sync = Message::Sync { header: header(8), origin: None };
        c.ingest(&sync, Timestamp::new(d, 120), 1).unwrap();
        c.expire(200);
        assert_eq!(c.orphans().len(), 1);
        // The timeout settled the identity; a retransmitted Sync cannot reopen it.
        let result = c.ingest(&sync, Timestamp::new(d, 130), 250).unwrap();
        assert_eq!(result.disposition, SampleDisposition::Duplicate);
        assert!(result.sample.is_none());
        assert_eq!(c.inflight(), 0);
        assert_eq!(c.orphans().len(), 1);
    }

    #[test]
    fn foreign_source_and_other_domain_never_fill_the_exchange() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let d = ClockDomain::Simulated;
        // A frame from a source that was never elected is rejected outright.
        let foreign = c.ingest(
            &Message::Sync { header: header_with(1, 2, 1, 0), origin: None },
            Timestamp::new(d, 100), 1,
        ).unwrap();
        assert_eq!(foreign.disposition, SampleDisposition::StaleEpoch);
        assert_eq!(c.inflight(), 0);
        // Same source and sequence but a different PTP domain is its own exchange
        // and cannot complete the domain-1 exchange.
        c.ingest(
            &Message::Sync { header: header_with(1, 1, 1, 0), origin: None },
            Timestamp::new(d, 120), 2,
        ).unwrap();
        let other_domain = c.ingest(
            &Message::FollowUp { header: header_with(1, 1, 2, 0), precise_origin: Timestamp::new(d, 1_000) },
            Timestamp::new(d, 0), 3,
        ).unwrap();
        assert_eq!(other_domain.disposition, SampleDisposition::Accepted);
        let domain_one = c.exchanges.get(&ExchangeKey {
            source: SourceId::from_u64(1), domain: 1, sequence: 1, epoch: 1,
        }).unwrap();
        assert!(domain_one.t1.is_none());
        assert!(domain_one.t2.is_some());
    }

    #[test]
    fn old_generation_packets_cannot_complete_new_generation_exchange() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let d = ClockDomain::Simulated;
        // Sequence 3 is half-open under generation 1, then the source changes.
        c.ingest(&Message::Sync { header: header(3), origin: None }, Timestamp::new(d, 120), 1).unwrap();
        c.set_active_source(Some(SourceId::from_u64(2)), 2, 2);
        assert_eq!(c.orphans().len(), 1);
        // A leftover frame from the old source under the new generation is stale.
        let stale = c.ingest(
            &Message::FollowUp { header: header(3), precise_origin: Timestamp::new(d, 1_000) },
            Timestamp::new(d, 0), 3,
        ).unwrap();
        assert_eq!(stale.disposition, SampleDisposition::StaleEpoch);
        assert_eq!(c.inflight(), 0);
        // The new source reusing sequence 3 starts an independent, fresh exchange.
        c.ingest(
            &Message::Sync { header: header_with(3, 2, 1, 0), origin: None },
            Timestamp::new(d, 220), 4,
        ).unwrap();
        let new_key = ExchangeKey { source: SourceId::from_u64(2), domain: 1, sequence: 3, epoch: 2 };
        assert!(c.exchanges.contains_key(&new_key));
    }

    #[test]
    fn announce_frames_do_not_open_phantom_exchanges() {
        let mut c = Correlator::new(config());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let result = c.ingest(
            &Message::Announce { header: header(11), quality: ClockQuality::default(), announce_interval_ms: 250 },
            Timestamp::new(ClockDomain::Simulated, 0), 1,
        ).unwrap();
        assert_eq!(result.disposition, SampleDisposition::Accepted);
        assert_eq!(c.inflight(), 0);
        c.expire(500);
        assert!(c.orphans().is_empty());
    }
}
