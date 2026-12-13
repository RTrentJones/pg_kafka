//! One consumer group's state machine: its members, the join and sync phases, and
//! the answers for held JoinGroups and parked SyncGroups it produces.

use std::collections::HashMap;
use std::time::Instant;

use super::{JoinGroupParams, JoinOutcome, JoinResult, SyncOutcome};
use crate::kafka::error::KafkaError;
use crate::pg_log;

/// How long an Empty group stays in memory after its last activity: 10 minutes, the default
/// interval (`offsets.retention.check.interval.ms`) of the sweep at which Kafka 3.7 removes
/// an Empty group that holds no offsets (checked against a 3.7 broker: such a group is Dead
/// after the next sweep, one with a committed offset stays Empty). A group forgotten here
/// that has offsets is still listed and described as an Empty group, from its offsets.
pub(super) const EMPTY_GROUP_TTL_SECS: u64 = 600;

/// Default rebalance timeout (5 minutes), used when a member advertises neither a
/// positive rebalance timeout nor a positive session timeout.
pub(super) const DEFAULT_REBALANCE_TIMEOUT_MS: u64 = 300_000;

/// The answer carried by a [`Delivery`].
pub(super) enum DeliveryOutcome {
    Join(JoinOutcome),
    Sync(SyncOutcome),
}

/// An answer for a held JoinGroup or parked SyncGroup, produced by the group state
/// machine and routed to the member's responder by the coordinator once its locks are
/// released.
pub(super) struct Delivery {
    pub(super) group_id: String,
    pub(super) member_id: String,
    pub(super) outcome: DeliveryOutcome,
}

impl Delivery {
    pub(super) fn join(group_id: &str, member_id: &str, outcome: JoinOutcome) -> Self {
        Self {
            group_id: group_id.to_string(),
            member_id: member_id.to_string(),
            outcome: DeliveryOutcome::Join(outcome),
        }
    }

    pub(super) fn sync(group_id: &str, member_id: &str, outcome: SyncOutcome) -> Self {
        Self {
            group_id: group_id.to_string(),
            member_id: member_id.to_string(),
            outcome: DeliveryOutcome::Sync(outcome),
        }
    }
}

/// Consumer group member information
#[derive(Debug, Clone)]
pub struct GroupMember {
    /// Unique member ID (UUID assigned by coordinator)
    pub member_id: String,

    /// Client ID from request (e.g., "rdkafka")
    pub client_id: String,

    /// Client host address
    pub client_host: String,

    /// Session timeout in milliseconds
    /// If no heartbeat received within this time, member is considered dead
    pub session_timeout_ms: i32,

    /// Rebalance timeout in milliseconds (v1+)
    /// Maximum time allowed for rebalance to complete
    pub rebalance_timeout_ms: i32,

    /// Protocol type (e.g., "consumer")
    pub protocol_type: String,

    /// Supported assignment strategies with metadata
    /// Vec<(strategy_name, subscription_metadata)>
    pub protocols: Vec<(String, Vec<u8>)>,

    /// Current partition assignment (from leader's SyncGroup request)
    pub assignment: Option<Vec<u8>>,

    /// Last heartbeat timestamp (monotonic for reliable timeout detection)
    pub last_heartbeat: Instant,

    /// True while this member's JoinGroup response is held for the join phase in
    /// progress, i.e. the member has rejoined it. Only ever true while the group is
    /// PreparingRebalance.
    pub awaiting_join: bool,

    /// True while this member's SyncGroup response is parked waiting for the leader's
    /// SyncGroup. Only ever true while the group is CompletingRebalance.
    pub awaiting_sync: bool,

    /// True from the completion of a join phase until this member sends a SyncGroup for its
    /// generation (Kafka's `pendingSyncMembers`). A member still pending when the group's
    /// rebalance timeout has passed since the join completed is removed, heartbeating or not.
    pub pending_sync: bool,

    /// Static group instance ID (KIP-345) for static membership
    pub group_instance_id: Option<String>,
}

/// Fixed cost counted for each heap allocation a member or group holds (a `String` or
/// `Vec` header plus allocator overhead), so that many tiny entries cannot hide behind a
/// byte count of only their contents.
const ALLOCATION_OVERHEAD: usize = 48;

/// What one protocol list holds in coordinator memory: each name and metadata, plus a
/// fixed cost per allocation, and each name once more for the copy the group's
/// supported-protocol counts may hold of it (`ConsumerGroup::supported_protocols`; a name is
/// copied there only by the first member to list it, so this is an upper bound).
pub(super) fn protocols_held_bytes(protocols: &[(String, Vec<u8>)]) -> usize {
    protocols
        .iter()
        .map(|(name, metadata)| 2 * name.len() + metadata.len() + 3 * ALLOCATION_OVERHEAD)
        .sum()
}

/// The distinct names of a protocol list, in its order (a client may repeat a name). O(p x
/// len) time, O(p) memory.
fn distinct_names(protocols: &[(String, Vec<u8>)]) -> impl Iterator<Item = &str> {
    let mut seen = std::collections::HashSet::with_capacity(protocols.len());
    protocols.iter().filter_map(move |(name, _)| {
        super::count_work(name.len());
        seen.insert(name.as_str()).then_some(name.as_str())
    })
}

/// What a member with these fields holds in coordinator memory (counted against
/// `pg_kafka.max_group_memory`): its strings, protocols and assignment, plus the member
/// record itself and the fixed cost of each allocation.
pub(super) fn member_held_bytes(
    member_id: &str,
    params: &JoinGroupParams,
    assignment: Option<&[u8]>,
) -> usize {
    size_of::<GroupMember>()
        // The member map's key, the member id itself, the client id and host, the protocol
        // type and the instance id.
        + 2 * member_id.len()
        + params.client_id.len()
        + params.client_host.len()
        + params.protocol_type.len()
        + params.group_instance_id.as_ref().map_or(0, String::len)
        + 6 * ALLOCATION_OVERHEAD
        + protocols_held_bytes(&params.protocols)
        + assignment.map_or(0, |a| a.len() + ALLOCATION_OVERHEAD)
}

/// What a group's leader id and protocol name count ([`ConsumerGroup::count_held_bytes`])
/// for these `(member id, protocols)` members and the group's current protocol name: the
/// longest member id, and the longest of the current name and the members' protocol names,
/// each with the fixed cost of an allocation (nothing when there is no member or name).
fn copies_held_bytes<'a>(
    members: impl Iterator<Item = (&'a str, &'a [(String, Vec<u8>)])>,
    protocol_name: Option<&str>,
) -> (usize, usize) {
    let mut leader = None;
    let mut name = protocol_name.map(str::len);
    for (member_id, protocols) in members {
        leader = leader.max(Some(member_id.len()));
        name = name.max(protocols.iter().map(|(n, _)| n.len()).max());
    }
    let cost = |len: Option<usize>| len.map_or(0, |len| len + ALLOCATION_OVERHEAD);
    (cost(leader), cost(name))
}

impl GroupMember {
    /// What this member holds in coordinator memory (see [`member_held_bytes`]).
    pub(super) fn held_bytes(&self) -> usize {
        size_of::<GroupMember>()
            + 2 * self.member_id.len()
            + self.client_id.len()
            + self.client_host.len()
            + self.protocol_type.len()
            + self.group_instance_id.as_ref().map_or(0, String::len)
            + 6 * ALLOCATION_OVERHEAD
            + protocols_held_bytes(&self.protocols)
            + self
                .assignment
                .as_ref()
                .map_or(0, |a| a.len() + ALLOCATION_OVERHEAD)
    }

    /// Check if member's session has timed out
    pub fn is_timed_out(&self) -> bool {
        // A non-positive session timeout is invalid; it counts as already expired, so the
        // sweep removes the member instead of keeping it forever.
        match u128::try_from(self.session_timeout_ms) {
            Ok(timeout_ms) if timeout_ms > 0 => {
                self.last_heartbeat.elapsed().as_millis() > timeout_ms
            }
            _ => true,
        }
    }

    /// Clear `awaiting_sync` as the parked SyncGroup is answered. The member sends no
    /// Heartbeat while it waits (librdkafka does not), and the sweep exempts it for that
    /// time, so the answer restarts its session clock, as Kafka's propagateAssignment
    /// does for every member it answers; otherwise the first sweep after a wait longer
    /// than the session timeout would evict it.
    pub(super) fn release_parked_sync(&mut self, now: Instant) {
        self.awaiting_sync = false;
        self.last_heartbeat = now;
    }

    /// How long this member allows a rebalance to take: its rebalance timeout, or for a
    /// v0 JoinGroup (which carries none) its session timeout, as Kafka does.
    pub(super) fn effective_rebalance_timeout_ms(&self) -> u128 {
        [self.rebalance_timeout_ms, self.session_timeout_ms]
            .into_iter()
            .find_map(|ms| u128::try_from(ms).ok().filter(|&ms| ms > 0))
            .unwrap_or(u128::from(DEFAULT_REBALANCE_TIMEOUT_MS))
    }
}

/// Consumer group state machine states
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupState {
    /// No members in the group
    Empty,

    /// Join phase: waiting for every known member to rejoin
    PreparingRebalance,

    /// Sync phase: waiting for the leader to send partition assignments
    CompletingRebalance,

    /// All members have assignments and are consuming
    Stable,
}

impl GroupState {
    /// The Kafka wire-protocol group-state string, echoed in DescribeGroups /
    /// ListGroups. (A group the coordinator does not know is reported as "Dead" by
    /// DescribeGroups.)
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::PreparingRebalance => "PreparingRebalance",
            Self::CompletingRebalance => "CompletingRebalance",
            Self::Stable => "Stable",
        }
    }
}

/// Consumer group metadata and state
#[derive(Debug, Clone)]
pub struct ConsumerGroup {
    /// Consumer group ID
    pub group_id: String,

    /// Generation ID: incremented each time a join phase completes. Used to fence
    /// stale members. Kept when the group empties; a forgotten group starts over at 0
    /// (see `remove_member`).
    pub generation_id: i32,

    /// Chosen partition assignment strategy, selected when a join phase completes
    pub protocol_name: Option<String>,

    /// Leader member ID (first to join becomes leader)
    /// Leader is responsible for computing partition assignments
    pub leader: Option<String>,

    /// Group members by member_id
    pub members: HashMap<String, GroupMember>,

    /// Current group state
    pub state: GroupState,

    /// Previous partition assignments (for sticky strategy)
    /// Stored after successful SyncGroup completion
    /// Maps member_id -> encoded MemberAssignment bytes
    pub previous_assignments: HashMap<String, Vec<u8>>,

    /// Last activity timestamp for TTL cleanup of empty groups
    pub last_activity: Instant,

    /// When the current join or sync phase started (for the rebalance timeout)
    pub rebalance_started_at: Option<Instant>,

    /// When the last join phase completed, while members of its generation have not sent
    /// their SyncGroup (`GroupMember::pending_sync`): those still pending a rebalance timeout
    /// later are removed, in CompletingRebalance or Stable (Kafka's DelayedSync).
    pub sync_started_at: Option<Instant>,

    /// The group's protocol type ("consumer", "connect", ...), set by the first member to join
    /// and kept when the group empties, as in Kafka. Every later member must use
    /// the same one (INCONSISTENT_GROUP_PROTOCOL otherwise) while the group has members.
    pub protocol_type: Option<String>,

    /// The generation whose server-side assignment (the leader's SyncGroup with empty
    /// assignments) was refused, and why: the leader's retries in that generation are
    /// answered with the refusal without computing again (see
    /// `GroupCoordinator::refuse_assignment`).
    pub(super) refused_assignment: Option<(i32, super::AssignmentRefusal)>,

    /// How many members list each protocol name (Kafka's `supportedProtocols`), a member counted
    /// once per distinct name: kept by [`Self::upsert_member`] and [`Self::take_member`], the
    /// only changes to the member set, so a JoinGroup's protocol check and a completion's
    /// vote look names up instead of scanning every member's list. Its copies of the names are
    /// counted in each member's held bytes ([`protocols_held_bytes`]).
    supported_protocols: HashMap<String, usize>,

    /// What the group held in coordinator memory when last counted ([`Self::recount`]): the
    /// coordinator recounts a group after every operation that changes it, and bounds the
    /// sum over all groups by `pg_kafka.max_group_memory`.
    pub(super) held_bytes: usize,
}

impl ConsumerGroup {
    /// Create a new empty consumer group
    pub(super) fn new(group_id: String) -> Self {
        Self {
            group_id,
            generation_id: 0,
            protocol_name: None,
            leader: None,
            members: HashMap::new(),
            state: GroupState::Empty,
            previous_assignments: HashMap::new(),
            last_activity: Instant::now(),
            rebalance_started_at: None,
            sync_started_at: None,
            protocol_type: None,
            refused_assignment: None,
            supported_protocols: HashMap::new(),
            held_bytes: 0,
        }
        .recounted()
    }

    fn recounted(mut self) -> Self {
        self.recount();
        self
    }

    /// What the group holds in coordinator memory, counted from its current state: the
    /// group record, its id, protocol type, leader and protocol name, every member and every
    /// previous assignment kept for the sticky assignor.
    ///
    /// The leader and the protocol name are copies the group takes without a JoinGroup to
    /// refuse (a leader leaves and another member's id is copied; the last member a join
    /// phase waits on leaves and the phase completes with a protocol of the others), so they
    /// are counted at the most they can take: the longest id and the longest protocol name
    /// of the members (and the current name, while a join phase may replace it). Removing a
    /// member then never adds to the count, and a JoinGroup is priced with what any later
    /// completion stores.
    pub(super) fn count_held_bytes(&self) -> usize {
        let text = |s: &Option<String>| s.as_ref().map_or(0, |s| s.len() + ALLOCATION_OVERHEAD);
        let members = || {
            self.members
                .values()
                .map(|m| (m.member_id.as_str(), &m.protocols[..]))
        };
        let (leader, protocol_name) = copies_held_bytes(members(), self.protocol_name.as_deref());
        size_of::<ConsumerGroup>()
            + 2 * (self.group_id.len() + ALLOCATION_OVERHEAD)
            + text(&self.protocol_type)
            + leader
            + protocol_name
            + self
                .members
                .values()
                .map(GroupMember::held_bytes)
                .sum::<usize>()
            + self
                .previous_assignments
                .iter()
                .map(|(member_id, a)| member_id.len() + a.len() + 2 * ALLOCATION_OVERHEAD)
                .sum::<usize>()
    }

    /// What a JoinGroup of `member_id` with `params` changes in the count besides the
    /// member's own record ([`Self::count_held_bytes`]): `(now, after, completes)`, the count
    /// of the group's protocol type, leader and protocol name (and, if the join completes
    /// the phase, of the other members' assignments) before and after the join, and whether
    /// it completes the join phase at once. A member that fills an empty group sets the
    /// protocol type; the member takes part in the longest id and protocol name; and when
    /// every other member has rejoined the join phase (or there is none), the join completes
    /// at once: it replaces the protocol name with one of the members' and drops every
    /// member's assignment.
    pub(super) fn join_held_bytes(
        &self,
        member_id: &str,
        params: &JoinGroupParams,
    ) -> (usize, usize, bool) {
        let text = |s: Option<&str>| s.map_or(0, |s| s.len() + ALLOCATION_OVERHEAD);
        let members = || {
            self.members
                .values()
                .map(|m| (m.member_id.as_str(), &m.protocols[..]))
        };
        let (leader, name) = copies_held_bytes(members(), self.protocol_name.as_deref());
        let mut now = text(self.protocol_type.as_deref()) + leader + name;

        let others = self.members.values().filter(|m| m.member_id != member_id);
        let fills = others.clone().next().is_none();
        let completes = others.clone().all(|m| m.awaiting_join);
        if completes {
            now += others
                .filter_map(|m| m.assignment.as_ref())
                .map(|a| a.len() + ALLOCATION_OVERHEAD)
                .sum::<usize>();
        }
        let protocol_type = if fills {
            Some(params.protocol_type.as_str())
        } else {
            self.protocol_type.as_deref()
        };
        let after_members = members()
            .filter(|(id, _)| *id != member_id)
            .chain(std::iter::once((member_id, &params.protocols[..])));
        let current_name = if completes {
            None
        } else {
            self.protocol_name.as_deref()
        };
        let (leader, name) = copies_held_bytes(after_members, current_name);
        let after = text(protocol_type) + leader + name;
        (now, after, completes)
    }

    /// Bring [`Self::held_bytes`] up to date after the group changed.
    pub(super) fn recount(&mut self) {
        self.held_bytes = self.count_held_bytes();
    }

    /// What the group holds in coordinator memory as last counted.
    pub fn held_bytes(&self) -> usize {
        self.held_bytes
    }

    /// What the group would hold once the leader's SyncGroup stored `assignments` and
    /// [`Self::complete_sync`] ran: every member's assignment (the last one the leader gave
    /// it, its current one, or an empty one) replaces its current one, and the non-empty
    /// ones replace the previous assignments kept for the sticky assignor. Assignments for
    /// ids that are not members are not stored. Assumes [`Self::held_bytes`] is current.
    pub(super) fn held_bytes_after_sync(&self, assignments: &[(String, Vec<u8>)]) -> usize {
        let given: HashMap<&str, &[u8]> = assignments
            .iter()
            .map(|(member_id, a)| (member_id.as_str(), a.as_slice()))
            .collect();
        let assignment_cost = |a: Option<&[u8]>| a.map_or(0, |a| a.len() + ALLOCATION_OVERHEAD);
        let previous: usize = self
            .previous_assignments
            .iter()
            .map(|(member_id, a)| member_id.len() + a.len() + 2 * ALLOCATION_OVERHEAD)
            .sum();
        let mut after = self.held_bytes.saturating_sub(previous);
        for member in self.members.values() {
            let current = member.assignment.as_deref();
            let new = given
                .get(member.member_id.as_str())
                .copied()
                .or(current)
                .unwrap_or_default();
            after = after
                .saturating_sub(assignment_cost(current))
                .saturating_add(assignment_cost(Some(new)));
            if !new.is_empty() {
                after = after
                    .saturating_add(member.member_id.len() + new.len() + 2 * ALLOCATION_OVERHEAD);
            }
        }
        after
    }

    /// Count a member's protocol names in [`Self::supported_protocols`]. O(p x len).
    fn count_protocols(&mut self, protocols: &[(String, Vec<u8>)]) {
        for name in distinct_names(protocols) {
            if let Some(count) = self.supported_protocols.get_mut(name) {
                *count += 1;
            } else {
                self.supported_protocols.insert(name.to_string(), 1);
            }
        }
    }

    /// Take a departing (or rejoining) member's names out of [`Self::supported_protocols`].
    /// O(p x len).
    fn uncount_protocols(&mut self, protocols: &[(String, Vec<u8>)]) {
        for name in distinct_names(protocols) {
            if let Some(count) = self.supported_protocols.get_mut(name) {
                *count -= 1;
                if *count == 0 {
                    self.supported_protocols.remove(name);
                }
            }
        }
    }

    /// The supported-protocol counts recomputed from the members, for tests that check the
    /// running ones.
    #[cfg(test)]
    pub(super) fn supported_protocols_exact(&self) -> bool {
        let mut counted: HashMap<String, usize> = HashMap::new();
        for m in self.members.values() {
            for name in distinct_names(&m.protocols) {
                *counted.entry(name.to_string()).or_default() += 1;
            }
        }
        counted == self.supported_protocols
    }

    /// Kafka's `supportsProtocols` rule for a JoinGroup: joining an Empty group
    /// needs a non-empty protocol type and at least one protocol; joining a group with members
    /// needs the group's protocol type and at least one protocol every *other* member supports
    /// (a known member's own previous list does not count, it is being replaced; Kafka counts
    /// it, so a lone member there cannot switch to a disjoint protocol list without leaving).
    pub(super) fn supports_protocols(
        &self,
        member_id: Option<&str>,
        protocol_type: &str,
        protocols: &[(String, Vec<u8>)],
    ) -> bool {
        if protocols.is_empty() || protocol_type.is_empty() {
            return false;
        }
        // A group with members keeps its protocol type, even for its only member's rejoin.
        if !self.members.is_empty() && self.protocol_type.as_deref() != Some(protocol_type) {
            return false;
        }
        // Kafka's rule over the supported-protocol counts, less the rejoining member's own
        // (old) list. O((p_joiner + p_old) x name length).
        let own: std::collections::HashSet<&str> = member_id
            .and_then(|id| self.members.get(id))
            .map_or_else(Default::default, |m| distinct_names(&m.protocols).collect());
        let others = self.members.len()
            - usize::from(member_id.is_some_and(|id| self.members.contains_key(id)));
        if others == 0 {
            return true;
        }
        protocols.iter().any(|(name, _)| {
            super::count_work(name.len());
            let listing = self.supported_protocols.get(name).copied().unwrap_or(0);
            listing - usize::from(own.contains(name.as_str())) == others
        })
    }

    /// Insert or update a member from its JoinGroup. An existing member keeps its
    /// assignment and its `awaiting_join` flag; the first member of a leaderless group
    /// becomes the leader.
    pub(super) fn upsert_member(&mut self, member_id: &str, params: &JoinGroupParams) {
        let existing = self.members.remove(member_id);
        if let Some(old) = &existing {
            self.uncount_protocols(&old.protocols);
        }
        self.count_protocols(&params.protocols);
        let existing = existing.as_ref();
        let assignment = existing.and_then(|m| m.assignment.clone());
        let awaiting_join = existing.is_some_and(|m| m.awaiting_join);
        let awaiting_sync = existing.is_some_and(|m| m.awaiting_sync);
        let pending_sync = existing.is_some_and(|m| m.pending_sync);
        let member = GroupMember {
            member_id: member_id.to_string(),
            client_id: params.client_id.clone(),
            client_host: params.client_host.clone(),
            session_timeout_ms: params.session_timeout_ms,
            rebalance_timeout_ms: params.rebalance_timeout_ms,
            protocol_type: params.protocol_type.clone(),
            protocols: params.protocols.clone(),
            assignment,
            last_heartbeat: Instant::now(),
            awaiting_join,
            awaiting_sync,
            pending_sync,
            group_instance_id: params.group_instance_id.clone(),
        };
        self.members.insert(member_id.to_string(), member);
        // The group adopts the protocol type of the member that fills it; joins that do not
        // match it are refused before this point (supports_protocols).
        if self.members.len() == 1 {
            self.protocol_type = Some(params.protocol_type.clone());
        }

        // The first member to join a leaderless group becomes the leader; an existing
        // leader rejoining stays the leader.
        if self.leader.is_none() {
            self.leader = Some(member_id.to_string());
        }
    }

    /// `(member_id, metadata for the group-selected protocol)` for every member,
    /// sorted by member id: the member list the leader computes assignments from.
    /// Falls back to a member's first protocol only if it does not advertise the
    /// selected one.
    pub(super) fn member_metadata(&self) -> Vec<(String, Vec<u8>)> {
        let mut members: Vec<(String, Vec<u8>)> = self
            .members
            .values()
            .filter_map(|m| {
                m.protocols
                    .iter()
                    .find(|(name, _)| Some(name) == self.protocol_name.as_ref())
                    .or_else(|| m.protocols.first())
                    .map(|(_, metadata)| (m.member_id.clone(), metadata.clone()))
            })
            .collect();
        members.sort_by(|a, b| a.0.cmp(&b.0));
        members
    }

    /// The JoinGroup answer for `member_id` at the current generation.
    pub(super) fn join_result_for(&self, member_id: &str) -> JoinResult {
        let leader_id = self.leader.clone().unwrap_or_default();
        let members = if leader_id == member_id {
            self.member_metadata()
        } else {
            Vec::new()
        };
        JoinResult {
            member_id: member_id.to_string(),
            generation_id: self.generation_id,
            leader_id,
            protocol_name: self.protocol_name.clone(),
            members,
        }
    }

    /// Start a join phase. The generation does not move until the phase completes;
    /// members learn of the rebalance from Heartbeat and rejoin. SyncGroups parked in
    /// the sync phase being abandoned are answered REBALANCE_IN_PROGRESS (Kafka's
    /// answer too), so those members rejoin.
    pub(super) fn prepare_rebalance(&mut self, out: &mut Vec<Delivery>) {
        let now = Instant::now();
        let mut parked: Vec<String> = self
            .members
            .values_mut()
            .filter(|m| m.awaiting_sync)
            .map(|m| {
                m.release_parked_sync(now);
                m.member_id.clone()
            })
            .collect();
        parked.sort();
        for member_id in parked {
            out.push(Delivery::sync(
                &self.group_id,
                &member_id,
                Err(KafkaError::RebalanceInProgress {
                    group_id: self.group_id.clone(),
                }),
            ));
        }
        // The generation's pending syncs no longer matter: a new join phase starts.
        self.clear_pending_syncs();
        self.state = GroupState::PreparingRebalance;
        self.rebalance_started_at = Some(Instant::now());
        pg_log!(
            "Group {} preparing rebalance (current generation {})",
            super::shown(&self.group_id),
            self.generation_id
        );
    }

    /// Complete the join phase if every member has rejoined it: increment the
    /// generation, select the group protocol, move to CompletingRebalance and queue
    /// the JoinGroup answer for every member (the leader's carries the member list).
    /// Called after a join and after member removals, since a phase also becomes
    /// completable when the last member that had not rejoined leaves or is evicted.
    pub(super) fn maybe_complete_join(&mut self, out: &mut Vec<Delivery>) {
        if self.state != GroupState::PreparingRebalance || self.members.is_empty() {
            return;
        }
        if !self.members.values().all(|m| m.awaiting_join) {
            return;
        }

        self.generation_id += 1;
        if !self
            .leader
            .as_ref()
            .is_some_and(|l| self.members.contains_key(l))
        {
            self.leader = self.members.keys().min().cloned();
        }
        self.protocol_name = self.select_group_protocol();
        self.state = GroupState::CompletingRebalance;
        // The sync phase gets its own rebalance-timeout window.
        self.rebalance_started_at = Some(Instant::now());

        let now = Instant::now();
        for member in self.members.values_mut() {
            member.awaiting_join = false;
            // Assignments belong to the generation just replaced; the leader's
            // SyncGroup hands out new ones.
            member.assignment = None;
            // The held JoinGroup counted as liveness; the session clock restarts now.
            member.last_heartbeat = now;
            // Every member must sync this generation within the rebalance timeout.
            member.pending_sync = true;
        }
        self.sync_started_at = Some(now);

        let mut member_ids: Vec<String> = self.members.keys().cloned().collect();
        member_ids.sort();
        for member_id in member_ids {
            out.push(Delivery::join(
                &self.group_id,
                &member_id,
                Ok(self.join_result_for(&member_id)),
            ));
        }
        pg_log!(
            "Group {} completed join phase (generation {}, {} member(s))",
            super::shown(&self.group_id),
            self.generation_id,
            self.members.len()
        );
    }

    /// The assignment a member's SyncGroup returns (empty if it has none).
    pub(super) fn assignment_of(&self, member_id: &str) -> Vec<u8> {
        self.members
            .get(member_id)
            .and_then(|m| m.assignment.clone())
            .unwrap_or_default()
    }

    /// Choose the group protocol by Kafka's member vote: the candidates are the
    /// protocols every member supports; each member votes for the first candidate in its own
    /// preference order and the candidate with the most votes wins. Ties go to the candidate
    /// the leader prefers (Kafka leaves ties to hash order; this keeps the choice
    /// deterministic). `supports_protocols` guarantees a common protocol at every join; should
    /// there be none anyway, the leader's first protocol is used.
    pub(super) fn select_group_protocol(&self) -> Option<String> {
        let leader = self
            .leader
            .as_ref()
            .and_then(|l| self.members.get(l))
            .or_else(|| self.members.values().next())?;
        // The leader's names every member lists: a lookup each in the counts.
        let everyone = self.members.len();
        let mut candidates: Vec<&str> = Vec::new();
        for name in distinct_names(&leader.protocols) {
            if self.supported_protocols.get(name) == Some(&everyone) {
                candidates.push(name);
            }
        }
        if candidates.is_empty() {
            return leader.protocols.first().map(|(name, _)| name.clone());
        }
        // Each member's vote: the first of its names that is a candidate. One pass over every
        // member's list, as Kafka's `vote`.
        let mut votes: HashMap<&str, usize> = candidates.iter().map(|&name| (name, 0)).collect();
        for m in self.members.values() {
            let vote = m.protocols.iter().find_map(|(name, _)| {
                super::count_work(name.len());
                votes.contains_key(name.as_str()).then_some(name.as_str())
            });
            if let Some(count) = vote.and_then(|name| votes.get_mut(name)) {
                *count += 1;
            }
        }
        // Highest vote count; among equals, the earliest in the leader's preference.
        let mut best: Option<(&str, usize)> = None;
        for name in candidates {
            let v = votes.get(name).copied().unwrap_or(0);
            if best.is_none_or(|(_, bv)| v > bv) {
                best = Some((name, v));
            }
        }
        best.map(|(name, _)| name.to_string())
    }

    /// Remove a member from the group. A member whose JoinGroup is held gets
    /// UNKNOWN_MEMBER_ID for it, as does a member whose SyncGroup is parked. Does not
    /// start a rebalance: callers follow up with
    /// `on_members_removed`.
    pub(super) fn remove_member(&mut self, member_id: &str, out: &mut Vec<Delivery>) -> bool {
        let removed = self.take_member(member_id, out);
        if removed {
            self.settle_removals();
        }
        removed
    }

    /// [`Self::remove_member`] without choosing a new leader or emptying the group: the
    /// caller removing several members follows the last with [`Self::settle_removals`].
    /// Time O(length of `member_id`) for the two lookups by id, plus the member's protocol
    /// names (each distinct one taken out of the group's per-name counts, hashed once), plus
    /// freeing what the member held; no other member is visited.
    pub(super) fn take_member(&mut self, member_id: &str, out: &mut Vec<Delivery>) -> bool {
        let Some(removed) = self.members.remove(member_id) else {
            return false;
        };
        self.uncount_protocols(&removed.protocols);
        // Clean up previous assignments for this member (memory leak fix)
        self.previous_assignments.remove(member_id);

        if removed.awaiting_join {
            out.push(Delivery::join(
                &self.group_id,
                member_id,
                Err(KafkaError::unknown_member(&self.group_id, member_id)),
            ));
        }
        if removed.awaiting_sync {
            out.push(Delivery::sync(
                &self.group_id,
                member_id,
                Err(KafkaError::unknown_member(&self.group_id, member_id)),
            ));
        }
        true
    }

    /// After members were taken out ([`Self::take_member`]): choose a new leader if the
    /// leader left, and return the group to Empty if no member is left. O(members) time.
    pub(super) fn settle_removals(&mut self) {
        if self
            .leader
            .as_ref()
            .is_some_and(|leader| !self.members.contains_key(leader))
        {
            self.leader = self.members.keys().min().cloned();
        }

        // If no members are left, return to Empty. The generation is kept while the group
        // is held, as in Kafka. A group forgotten while Empty (its TTL, make_room, the
        // pg_kafka.max_consumer_groups cap) starts over at generation 0 when it is recreated,
        // as a group Kafka 3.7 removed does; a member of the old group cannot pass the fencing
        // of the new one, since every fencing path (SyncGroup, Heartbeat, OffsetCommit,
        // TxnOffsetCommit) refuses a generation-bearing request from a member id the group
        // does not hold, and member ids carry a random UUID, so no old member id is a member
        // of the new group.
        if self.members.is_empty() {
            self.state = GroupState::Empty;
            self.protocol_name = None;
            self.leader = None;
            self.rebalance_started_at = None;
            self.sync_started_at = None;
            self.last_activity = Instant::now();
        }
    }

    /// React to members having been removed: a Stable or CompletingRebalance group
    /// rebalances (the assignments, settled or in flight, covered the departed
    /// members); a join phase may now be complete.
    pub(super) fn on_members_removed(&mut self, out: &mut Vec<Delivery>) {
        match self.state {
            GroupState::Stable | GroupState::CompletingRebalance => self.prepare_rebalance(out),
            GroupState::PreparingRebalance => self.maybe_complete_join(out),
            GroupState::Empty => {}
        }
    }

    /// The rebalance timeout of the group: the largest rebalance timeout its members
    /// advertised, as in Kafka.
    fn rebalance_timeout_ms(&self) -> u128 {
        self.members
            .values()
            .map(GroupMember::effective_rebalance_timeout_ms)
            .max()
            .unwrap_or(u128::from(DEFAULT_REBALANCE_TIMEOUT_MS))
    }

    /// Forget which members have yet to sync (a new join phase starts, or none is left).
    pub(super) fn clear_pending_syncs(&mut self) {
        for member in self.members.values_mut() {
            member.pending_sync = false;
        }
        self.sync_started_at = None;
    }

    /// Record a member's SyncGroup for the current generation.
    pub(super) fn record_sync(&mut self, member_id: &str) {
        if let Some(member) = self.members.get_mut(member_id) {
            member.pending_sync = false;
        }
        if !self.members.values().any(|m| m.pending_sync) {
            self.sync_started_at = None;
        }
    }

    /// Handle a rebalance phase that exceeded its rebalance timeout (the largest
    /// rebalance timeout the members advertised, as in Kafka):
    /// - join phase (PreparingRebalance): evict the members that did not rejoin, then
    ///   complete the join with the ones that did (answering their held JoinGroups);
    /// - after the join completed (CompletingRebalance or Stable): evict every member that
    ///   has not sent its SyncGroup for the generation, heartbeating or not, and start a new
    ///   join phase with the rest, as Kafka 3.7 does (`onExpirePendingSync`). In the sync
    ///   phase the leader is always one of them (its SyncGroup ends the phase).
    ///
    /// Returns the evicted member ids.
    pub(super) fn expire_stuck_rebalance(&mut self, out: &mut Vec<Delivery>) -> Vec<String> {
        let started = match self.state {
            GroupState::PreparingRebalance => self.rebalance_started_at,
            GroupState::CompletingRebalance | GroupState::Stable => self.sync_started_at,
            GroupState::Empty => None,
        };
        let Some(started) = started else {
            return Vec::new();
        };
        if started.elapsed().as_millis() <= self.rebalance_timeout_ms() {
            return Vec::new();
        }

        if self.state != GroupState::PreparingRebalance {
            let mut unsynced: Vec<String> = self
                .members
                .values()
                .filter(|m| m.pending_sync)
                .map(|m| m.member_id.clone())
                .collect();
            unsynced.sort();
            self.sync_started_at = None;
            if unsynced.is_empty() {
                return unsynced;
            }
            pg_log!(
                "Group {} generation {}: evicting {} member(s) that did not sync within the rebalance timeout",
                super::shown(&self.group_id),
                self.generation_id,
                unsynced.len()
            );
            for member_id in &unsynced {
                self.remove_member(member_id, out);
            }
            self.on_members_removed(out);
            return unsynced;
        }

        let mut stragglers: Vec<String> = self
            .members
            .values()
            .filter(|m| !m.awaiting_join)
            .map(|m| m.member_id.clone())
            .collect();
        stragglers.sort();
        pg_log!(
            "Group {} join phase timed out after {}ms; evicting {} member(s) that did not rejoin",
            super::shown(&self.group_id),
            started.elapsed().as_millis(),
            stragglers.len()
        );
        for member_id in &stragglers {
            self.remove_member(member_id, out);
        }
        self.maybe_complete_join(out);
        stragglers
    }

    /// Whether this group is Empty and has been idle past `EMPTY_GROUP_TTL_SECS`,
    /// so the coordinator may drop it.
    pub(super) fn is_expired_empty(&self) -> bool {
        self.state == GroupState::Empty
            && self.last_activity.elapsed().as_secs() >= EMPTY_GROUP_TTL_SECS
    }

    /// Complete the sync phase and move to Stable. Members the leader did not assign
    /// anything get an empty assignment, as in Kafka. Every parked follower SyncGroup
    /// is answered with the member's assignment.
    pub(super) fn complete_sync(&mut self, out: &mut Vec<Delivery>) {
        // Save current assignments for sticky strategy
        self.previous_assignments.clear();
        let mut parked = Vec::new();
        let now = Instant::now();
        for (member_id, member) in &mut self.members {
            let assignment = member.assignment.get_or_insert_with(Vec::new).clone();
            if !assignment.is_empty() {
                self.previous_assignments
                    .insert(member_id.clone(), assignment.clone());
            }
            if member.awaiting_sync {
                member.release_parked_sync(now);
                parked.push((member_id.clone(), assignment));
            }
        }
        parked.sort();
        for (member_id, assignment) in parked {
            out.push(Delivery::sync(&self.group_id, &member_id, Ok(assignment)));
        }

        self.state = GroupState::Stable;
        self.rebalance_started_at = None; // Clear rebalance timeout tracking
        self.last_activity = Instant::now();
        pg_log!(
            "Group {} completed sync phase (generation {})",
            super::shown(&self.group_id),
            self.generation_id
        );
    }
}
