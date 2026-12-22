use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};

use ferrumqtt_codec::{validate_topic_filter, ParsedFilter, QoS};

use crate::types::SubscriptionInfo;

#[derive(Debug, Clone)]
pub struct SubscriptionEntry {
    pub client_id: String,
    pub original_filter: String,
    pub max_qos: QoS,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub retain_handling: u8,
    pub subscription_id: Option<u32>,
}

/// Computed delivery target for one matching client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteTarget {
    pub client_id: String,
    pub max_qos: QoS,
    pub retain_as_published: bool,
    pub subscription_identifiers: Vec<u32>,
    pub from_shared_group: Option<String>,
}

struct SharedSubGroup {
    members: Vec<SubscriptionEntry>,
    rr_cursor: AtomicUsize,
}

impl SharedSubGroup {
    fn new() -> Self {
        Self {
            members: Vec::new(),
            rr_cursor: AtomicUsize::new(0),
        }
    }

    fn upsert(&mut self, entry: SubscriptionEntry) {
        if let Some(existing) = self
            .members
            .iter_mut()
            .find(|m| m.client_id == entry.client_id && m.original_filter == entry.original_filter)
        {
            *existing = entry;
        } else {
            self.members.push(entry);
        }
    }

    fn remove(&mut self, client_id: &str, original_filter: &str) -> bool {
        let before = self.members.len();
        self.members
            .retain(|m| !(m.client_id == client_id && m.original_filter == original_filter));
        before != self.members.len()
    }

    fn pick(&self, is_online: &impl Fn(&str) -> bool) -> Option<&SubscriptionEntry> {
        if self.members.is_empty() {
            return None;
        }
        let n = self.members.len();
        let start = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % n;
        // Prefer online members in round-robin order.
        for offset in 0..n {
            let candidate = &self.members[(start + offset) % n];
            if is_online(&candidate.client_id) {
                return Some(candidate);
            }
        }
        // Fallback to round-robin member (so persistent session can queue if desired).
        Some(&self.members[start])
    }
}

#[derive(Default)]
struct TrieNode {
    children: HashMap<String, TrieNode>,
    plus_child: Option<Box<TrieNode>>,
    hash_subs: HashMap<String, SubscriptionEntry>,
    exact_subs: HashMap<String, SubscriptionEntry>,
    /// Shared groups attached to exact node matching.
    exact_shared: HashMap<String, SharedSubGroup>,
    /// Shared groups attached to `#` wildcard at this node.
    hash_shared: HashMap<String, SharedSubGroup>,
}

/// Hierarchical MQTT topic trie with `+`/`#` wildcards, `$`-prefix isolation,
/// overlapping per-client deduplication, and `$share/{group}/{filter}` load balancing.
#[derive(Default)]
pub struct TopicTrie {
    root: TrieNode,
    total_subscriptions: usize,
}

impl TopicTrie {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.total_subscriptions
    }

    pub fn is_empty(&self) -> bool {
        self.total_subscriptions == 0
    }

    pub fn insert(
        &mut self,
        entry: SubscriptionEntry,
    ) -> Result<bool, ferrumqtt_codec::CodecError> {
        let parsed = validate_topic_filter(&entry.original_filter)?;
        let (group_opt, routing_filter) = match parsed {
            ParsedFilter::Direct { filter } => (None, filter),
            ParsedFilter::Shared { group, filter } => (Some(group), filter),
        };

        let levels: Vec<&str> = routing_filter.split('/').collect();
        let mut node = &mut self.root;
        let mut is_hash = false;

        for (i, seg) in levels.iter().enumerate() {
            if *seg == "#" {
                is_hash = true;
                debug_assert_eq!(i, levels.len() - 1);
                break;
            } else if *seg == "+" {
                node = node
                    .plus_child
                    .get_or_insert_with(|| Box::new(TrieNode::default()));
            } else {
                node = node.children.entry((*seg).to_owned()).or_default();
            }
        }

        let is_new = match group_opt {
            None => {
                let target_map = if is_hash {
                    &mut node.hash_subs
                } else {
                    &mut node.exact_subs
                };
                target_map.insert(entry.client_id.clone(), entry).is_none()
            }
            Some(group) => {
                let target_map = if is_hash {
                    &mut node.hash_shared
                } else {
                    &mut node.exact_shared
                };
                let g = target_map.entry(group).or_insert_with(SharedSubGroup::new);
                let existed = g.members.iter().any(|m| {
                    m.client_id == entry.client_id && m.original_filter == entry.original_filter
                });
                g.upsert(entry);
                !existed
            }
        };

        if is_new {
            self.total_subscriptions += 1;
        }
        Ok(is_new)
    }

    pub fn remove(&mut self, client_id: &str, original_filter: &str) -> bool {
        let Ok(parsed) = validate_topic_filter(original_filter) else {
            return false;
        };
        let (group_opt, routing_filter) = match parsed {
            ParsedFilter::Direct { filter } => (None, filter),
            ParsedFilter::Shared { group, filter } => (Some(group), filter),
        };
        let levels: Vec<&str> = routing_filter.split('/').collect();
        let removed = remove_recursive(
            &mut self.root,
            &levels,
            client_id,
            original_filter,
            group_opt.as_deref(),
        );
        if removed {
            self.total_subscriptions = self.total_subscriptions.saturating_sub(1);
        }
        removed
    }

    /// Matches a concrete published topic against all direct and shared subscriptions.
    /// Applies `$`-prefix isolation, `no_local` filtering, and per-client deduplication.
    pub fn match_topic(
        &self,
        topic: &str,
        publisher_client_id: Option<&str>,
        is_online: &impl Fn(&str) -> bool,
    ) -> Vec<RouteTarget> {
        let levels: Vec<&str> = topic.split('/').collect();
        let starts_with_dollar = topic.starts_with('$');

        let mut direct_merged: HashMap<String, RouteTarget> = HashMap::new();
        let mut shared_picks: Vec<RouteTarget> = Vec::new();

        match_recursive(
            &self.root,
            &levels,
            0,
            starts_with_dollar,
            publisher_client_id,
            is_online,
            &mut direct_merged,
            &mut shared_picks,
        );

        let mut out: Vec<RouteTarget> = direct_merged.into_values().collect();
        out.extend(shared_picks);
        out
    }

    pub fn list_all(&self) -> Vec<SubscriptionInfo> {
        let mut out = Vec::new();
        collect_all(&self.root, &mut out);
        out.sort_by(|a, b| {
            a.client_id
                .cmp(&b.client_id)
                .then_with(|| a.filter.cmp(&b.filter))
        });
        out
    }
}

fn remove_recursive(
    node: &mut TrieNode,
    levels: &[&str],
    client_id: &str,
    original_filter: &str,
    group_opt: Option<&str>,
) -> bool {
    if levels.is_empty() {
        return match group_opt {
            None => node.exact_subs.remove(client_id).is_some(),
            Some(group) => {
                if let Some(g) = node.exact_shared.get_mut(group) {
                    let removed = g.remove(client_id, original_filter);
                    if g.members.is_empty() {
                        node.exact_shared.remove(group);
                    }
                    removed
                } else {
                    false
                }
            }
        };
    }

    let seg = levels[0];
    if seg == "#" {
        return match group_opt {
            None => node.hash_subs.remove(client_id).is_some(),
            Some(group) => {
                if let Some(g) = node.hash_shared.get_mut(group) {
                    let removed = g.remove(client_id, original_filter);
                    if g.members.is_empty() {
                        node.hash_shared.remove(group);
                    }
                    removed
                } else {
                    false
                }
            }
        };
    }

    if seg == "+" {
        if let Some(child) = node.plus_child.as_mut() {
            let removed =
                remove_recursive(child, &levels[1..], client_id, original_filter, group_opt);
            if node_is_empty(child) {
                node.plus_child = None;
            }
            return removed;
        }
        return false;
    }

    if let Some(child) = node.children.get_mut(seg) {
        let removed = remove_recursive(child, &levels[1..], client_id, original_filter, group_opt);
        if node_is_empty(child) {
            node.children.remove(seg);
        }
        return removed;
    }
    false
}

fn node_is_empty(n: &TrieNode) -> bool {
    n.children.is_empty()
        && n.plus_child.is_none()
        && n.hash_subs.is_empty()
        && n.exact_subs.is_empty()
        && n.exact_shared.is_empty()
        && n.hash_shared.is_empty()
}

fn merge_direct(
    map: &mut HashMap<String, RouteTarget>,
    entry: &SubscriptionEntry,
    publisher_client_id: Option<&str>,
) {
    if entry.no_local && publisher_client_id == Some(entry.client_id.as_str()) {
        return;
    }
    map.entry(entry.client_id.clone())
        .and_modify(|target| {
            if entry.max_qos > target.max_qos {
                target.max_qos = entry.max_qos;
            }
            target.retain_as_published |= entry.retain_as_published;
            if let Some(sid) = entry.subscription_id {
                if !target.subscription_identifiers.contains(&sid) {
                    target.subscription_identifiers.push(sid);
                }
            }
        })
        .or_insert_with(|| RouteTarget {
            client_id: entry.client_id.clone(),
            max_qos: entry.max_qos,
            retain_as_published: entry.retain_as_published,
            subscription_identifiers: entry.subscription_id.into_iter().collect(),
            from_shared_group: None,
        });
}

fn pick_shared(
    groups: &HashMap<String, SharedSubGroup>,
    is_online: &impl Fn(&str) -> bool,
    out: &mut Vec<RouteTarget>,
) {
    for (group_name, group) in groups {
        if let Some(entry) = group.pick(is_online) {
            out.push(RouteTarget {
                client_id: entry.client_id.clone(),
                max_qos: entry.max_qos,
                retain_as_published: entry.retain_as_published,
                subscription_identifiers: entry.subscription_id.into_iter().collect(),
                from_shared_group: Some(group_name.clone()),
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn match_recursive(
    node: &TrieNode,
    levels: &[&str],
    depth: usize,
    starts_with_dollar: bool,
    publisher_client_id: Option<&str>,
    is_online: &impl Fn(&str) -> bool,
    direct_merged: &mut HashMap<String, RouteTarget>,
    shared_picks: &mut Vec<RouteTarget>,
) {
    let forbid_root_wildcards = depth == 0 && starts_with_dollar;

    if !forbid_root_wildcards {
        for entry in node.hash_subs.values() {
            merge_direct(direct_merged, entry, publisher_client_id);
        }
        pick_shared(&node.hash_shared, is_online, shared_picks);
    }

    if depth == levels.len() {
        for entry in node.exact_subs.values() {
            merge_direct(direct_merged, entry, publisher_client_id);
        }
        pick_shared(&node.exact_shared, is_online, shared_picks);
        return;
    }

    let seg = levels[depth];
    // Handle MQTT spec rule: `sensors/#` matches `sensors` (handled at depth == levels.len() - 1 -> child "#").
    if let Some(child) = node.children.get(seg) {
        match_recursive(
            child,
            levels,
            depth + 1,
            starts_with_dollar,
            publisher_client_id,
            is_online,
            direct_merged,
            shared_picks,
        );
    }

    if !forbid_root_wildcards {
        if let Some(plus) = &node.plus_child {
            match_recursive(
                plus,
                levels,
                depth + 1,
                starts_with_dollar,
                publisher_client_id,
                is_online,
                direct_merged,
                shared_picks,
            );
        }
    }
}

fn collect_all(node: &TrieNode, out: &mut Vec<SubscriptionInfo>) {
    for e in node.exact_subs.values().chain(node.hash_subs.values()) {
        out.push(SubscriptionInfo {
            client_id: e.client_id.clone(),
            filter: e.original_filter.clone(),
            shared_group: None,
            max_qos: e.max_qos.as_u8(),
            no_local: e.no_local,
            retain_as_published: e.retain_as_published,
            retain_handling: e.retain_handling,
            subscription_id: e.subscription_id,
        });
    }
    for (group, g) in node.exact_shared.iter().chain(node.hash_shared.iter()) {
        for e in &g.members {
            out.push(SubscriptionInfo {
                client_id: e.client_id.clone(),
                filter: e.original_filter.clone(),
                shared_group: Some(group.clone()),
                max_qos: e.max_qos.as_u8(),
                no_local: e.no_local,
                retain_as_published: e.retain_as_published,
                retain_handling: e.retain_handling,
                subscription_id: e.subscription_id,
            });
        }
    }
    if let Some(plus) = &node.plus_child {
        collect_all(plus, out);
    }
    for child in node.children.values() {
        collect_all(child, out);
    }
}

/// Deduplicates a list of subscription IDs preserving insertion order.
#[allow(dead_code)]
pub fn dedup_ids(ids: &mut Vec<u32>) {
    let mut seen = HashSet::new();
    ids.retain(|id| seen.insert(*id));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sub(client: &str, filter: &str, qos: QoS) -> SubscriptionEntry {
        SubscriptionEntry {
            client_id: client.into(),
            original_filter: filter.into(),
            max_qos: qos,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
            subscription_id: None,
        }
    }

    #[test]
    fn dollar_isolation_and_overlapping_dedup() {
        let mut trie = TopicTrie::new();
        trie.insert(sub("c1", "#", QoS::AtMostOnce)).unwrap();
        trie.insert(sub("c1", "+/broker/uptime", QoS::AtLeastOnce))
            .unwrap();
        trie.insert(SubscriptionEntry {
            subscription_id: Some(11),
            retain_as_published: true,
            ..sub("c1", "sensors/+/temp", QoS::AtLeastOnce)
        })
        .unwrap();
        trie.insert(SubscriptionEntry {
            subscription_id: Some(22),
            ..sub("c1", "sensors/#", QoS::ExactlyOnce)
        })
        .unwrap();
        trie.insert(sub("sysmon", "$SYS/#", QoS::AtMostOnce))
            .unwrap();

        // $SYS must NOT match # or +/broker/uptime.
        let sys_matches = trie.match_topic("$SYS/broker/uptime", None, &|_| true);
        assert_eq!(sys_matches.len(), 1);
        assert_eq!(sys_matches[0].client_id, "sysmon");

        // Overlapping subscriptions for c1 deduplicate to max QoS (2) and union subscription IDs.
        let matches = trie.match_topic("sensors/room1/temp", None, &|_| true);
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].client_id, "c1");
        assert_eq!(matches[0].max_qos, QoS::ExactlyOnce);
        assert!(matches[0].retain_as_published);
        assert!(matches[0].subscription_identifiers.contains(&11));
        assert!(matches[0].subscription_identifiers.contains(&22));
    }

    #[test]
    fn no_local_and_shared_round_robin() {
        let mut trie = TopicTrie::new();
        trie.insert(SubscriptionEntry {
            no_local: true,
            ..sub("pub1", "chat/#", QoS::AtLeastOnce)
        })
        .unwrap();
        trie.insert(sub("w1", "$share/workers/jobs/+", QoS::AtLeastOnce))
            .unwrap();
        trie.insert(sub("w2", "$share/workers/jobs/+", QoS::AtLeastOnce))
            .unwrap();
        trie.insert(sub("w3", "$share/workers/jobs/+", QoS::AtLeastOnce))
            .unwrap();

        assert!(trie
            .match_topic("chat/room1", Some("pub1"), &|_| true)
            .is_empty());
        assert_eq!(
            trie.match_topic("chat/room1", Some("pub2"), &|_| true)
                .len(),
            1
        );

        let mut picked = Vec::new();
        for _ in 0..6 {
            let m = trie.match_topic("jobs/render", None, &|_| true);
            assert_eq!(m.len(), 1);
            picked.push(m[0].client_id.clone());
        }
        assert_eq!(picked.iter().filter(|c| c.as_str() == "w1").count(), 2);
        assert_eq!(picked.iter().filter(|c| c.as_str() == "w2").count(), 2);
        assert_eq!(picked.iter().filter(|c| c.as_str() == "w3").count(), 2);

        // Removing one member reduces count cleanly.
        assert!(trie.remove("w2", "$share/workers/jobs/+"));
        assert_eq!(trie.len(), 3);
    }

    #[test]
    fn hash_wildcard_matches_parent_topic() {
        let mut trie = TopicTrie::new();
        trie.insert(sub("c1", "devices/#", QoS::AtMostOnce))
            .unwrap();
        assert_eq!(trie.match_topic("devices", None, &|_| true).len(), 1);
        assert_eq!(trie.match_topic("devices/a/b", None, &|_| true).len(), 1);
    }
}
