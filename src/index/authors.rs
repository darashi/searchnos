use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Context, ensure};
use nostr_social_graph::SocialGraph;
use nostrwire::Event;

/// Shared by live subscriptions, client submissions and negentropy backfill.
/// The graph is only needed during startup. No graph work runs on search requests.
#[derive(Clone, Default)]
pub struct AuthorFilter(Option<Arc<HashSet<[u8; 32]>>>);

impl AuthorFilter {
    pub fn from_snapshot(root: [u8; 32], bytes: &[u8]) -> anyhow::Result<Self> {
        let root = nostrwire::hex::encode(&root);
        let graph =
            SocialGraph::from_binary(&root, bytes).context("invalid social graph snapshot")?;
        let authors = graph
            .non_overmuted_users_in_distance_order(Some(2), 1.0)
            .into_iter()
            .map(|key| nostrwire::hex::decode::<32>(&key).context("invalid public key in graph"))
            .collect::<anyhow::Result<HashSet<_>>>()?;
        ensure!(
            authors.len() > 1,
            "graph root has no eligible follows in this snapshot"
        );
        tracing::info!(authors = authors.len(), "loaded social graph author filter");
        Ok(Self(Some(Arc::new(authors))))
    }

    pub fn allows(&self, event: &Event) -> bool {
        // A former member must still be able to delete their own older events.
        event.kind == 5
            || self
                .0
                .as_ref()
                .is_none_or(|authors| authors.contains(&event.pubkey))
    }
}

#[cfg(test)]
pub(crate) fn filter_for(author: [u8; 32]) -> AuthorFilter {
    AuthorFilter(Some(Arc::new(HashSet::from([author]))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_two_hops_excludes_muted_branches_and_preserves_deletions() {
        let key = |n| nostrwire::hex::encode(&[n; 32]);
        let mut graph = SocialGraph::new(&key(1));
        for (from, to) in [(1, 2), (2, 3), (3, 4), (1, 5), (5, 6)] {
            graph
                .add_positive_relation(&key(from), &key(to), 1)
                .unwrap();
        }
        graph.add_negative_relation(&key(1), &key(5), 2).unwrap();
        let bytes = graph.to_binary().unwrap();
        let filter = AuthorFilter::from_snapshot([1; 32], &bytes).unwrap();
        let mut note = crate::test_event(1, "note");
        for author in 1..=7 {
            note.pubkey = [author; 32];
            assert_eq!(filter.allows(&note), author <= 3, "author {author}");
        }
        assert!(AuthorFilter::default().allows(&note));
        assert!(filter.allows(&crate::test_event(5, "")));
        assert!(AuthorFilter::from_snapshot([9; 32], &bytes).is_err());
        assert!(AuthorFilter::from_snapshot([1; 32], &[]).is_err());
    }
}
