use std::sync::OnceLock;

use nostrwire::{Event, Filter, KindClass};
use unicode_normalization::UnicodeNormalization;

pub struct EphemeralEvent {
    pub(super) event: Event,
    normalized_content: OnceLock<String>,
}

impl EphemeralEvent {
    pub(crate) fn new(event: Event) -> Self {
        Self {
            event,
            normalized_content: OnceLock::new(),
        }
    }

    pub(super) fn matches(&self, filters: &[EphemeralFilter<'_>]) -> bool {
        filters.iter().any(|query| {
            if !query.filter.matches(&self.event) {
                return false;
            }
            let content = self
                .normalized_content
                .get_or_init(|| normalize(&self.event.content));
            query.terms.iter().all(|term| content.contains(term))
        })
    }
}

pub(super) struct EphemeralFilter<'a> {
    filter: &'a Filter,
    terms: Vec<String>,
}

impl<'a> EphemeralFilter<'a> {
    pub(super) fn new(filter: &'a Filter) -> Option<Self> {
        if let Some(kinds) = &filter.kinds
            && !kinds
                .iter()
                .any(|&kind| KindClass::of(kind) == KindClass::Ephemeral)
        {
            return None;
        }
        let terms = normalize(filter.search.as_deref()?)
            .split_whitespace()
            .map(str::to_owned)
            .collect();
        Some(Self { filter, terms })
    }
}

fn normalize(text: &str) -> String {
    text.nfkc().flat_map(char::to_lowercase).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepares_terms_per_filter_and_only_normalizes_matching_kinds() {
        let filters = [
            Filter {
                kinds: Some([1].into()),
                search: Some("note".into()),
                ..Filter::default()
            },
            Filter {
                kinds: Some([20001].into()),
                search: Some("hello".into()),
                ..Filter::default()
            },
            Filter {
                kinds: Some([20000].into()),
                search: Some("ＷＯＲＬＤ　 Hello".into()),
                ..Filter::default()
            },
        ];
        let queries: Vec<_> = filters.iter().filter_map(EphemeralFilter::new).collect();
        assert_eq!(queries.len(), 2);
        assert_eq!(queries[1].terms, ["world", "hello"]);

        let event = EphemeralEvent::new(crate::test_event(20000, "hello\tＷＯＲＬＤ"));
        assert!(!event.matches(&queries[..1]));
        assert!(event.normalized_content.get().is_none());
        assert!(event.matches(&queries));
        assert!(!EphemeralEvent::new(crate::test_event(20000, "hello")).matches(&queries));
    }
}
