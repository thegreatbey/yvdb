use serde_json::Value;

use crate::{
    api::types::{EnergyRules, Record, ScoredPoint},
    store::Metric,
};

//past this many k-subsets, full search hands the pool to greedy so one query stays short
pub(crate) const FULL_SET_SEARCH_MAX_COMBINATIONS: u64 = 10_000;

//low energy means a better match: cosine uses 1 - similarity, l2 uses distance
pub(crate) fn similarity_energy_term(query: &[f32], vector: &[f32], metric: &Metric) -> f32 {
    match metric {
        Metric::Cosine => 1.0 - crate::store::cosine_similarity(query, vector),
        Metric::L2 => crate::store::l2_distance(query, vector),
    }
}

//each required metadata key that is missing or unequal adds one violation count
pub fn metadata_violation_count(rec: &Record, rules: &EnergyRules) -> usize {
    if rules.require_metadata.is_empty() {
        return 0;
    }
    let Some(Value::Object(map)) = rec.metadata.as_ref() else {
        return rules.require_metadata.len();
    };
    let mut violations = 0usize;
    for (key, expected) in &rules.require_metadata {
        match map.get(key) {
            Some(actual) if actual == expected => {}
            _ => violations += 1,
        }
    }
    violations
}

//each avoid rule that matches adds contrast energy (LeCun-style push away from bad configs)
pub fn metadata_avoid_hit_count(rec: &Record, rules: &EnergyRules) -> usize {
    if rules.avoid_metadata.is_empty() {
        return 0;
    }
    let Some(Value::Object(map)) = rec.metadata.as_ref() else {
        return 0;
    };
    let mut hits = 0usize;
    for (key, avoided) in &rules.avoid_metadata {
        if map.get(key) == Some(avoided) {
            hits += 1;
        }
    }
    hits
}

//pair-level energy before set coherence is applied during greedy selection
pub fn pair_energy(
    query: &[f32],
    rec: &Record,
    metric: &Metric,
    rules: &EnergyRules,
) -> (f32, f32, f32) {
    let energy_sim = similarity_energy_term(query, &rec.vector, metric);
    let violation_count = metadata_violation_count(rec, rules) as f32;
    let avoid_count = metadata_avoid_hit_count(rec, rules) as f32;
    let energy_meta = (violation_count + avoid_count) * rules.penalty_per_violation;
    let total = energy_sim + energy_meta;
    (total, energy_sim, energy_meta)
}

//coherence cost of adding candidate to the set when a metadata key value repeats
pub fn marginal_coherence_energy(
    candidate_meta: &Option<Value>,
    selected: &[ScoredPoint],
    rules: &EnergyRules,
) -> f32 {
    if rules.unique_metadata_keys.is_empty() || rules.penalty_per_coherence_violation < 0.0 {
        return 0.0;
    }
    let Some(Value::Object(cand_map)) = candidate_meta else {
        return 0.0;
    };
    let mut violations = 0usize;
    for key in &rules.unique_metadata_keys {
        let Some(cand_val) = cand_map.get(key) else {
            continue;
        };
        for picked in selected {
            if let Some(Value::Object(map)) = picked.metadata.as_ref() {
                if map.get(key) == Some(cand_val) {
                    violations += 1;
                    break;
                }
            }
        }
    }
    violations as f32 * rules.penalty_per_coherence_violation
}

//greedy set builder minimizes pair energy plus marginal coherence at each step
pub fn greedy_energy_select(
    mut pool: Vec<ScoredPoint>,
    k: usize,
    rules: &EnergyRules,
) -> Vec<ScoredPoint> {
    let mut selected: Vec<ScoredPoint> = Vec::with_capacity(k.min(pool.len()));
    while selected.len() < k && !pool.is_empty() {
        let mut best_idx = 0usize;
        let mut best_total = f32::MAX;
        for (idx, cand) in pool.iter().enumerate() {
            let energy_sim = cand.energy_sim.unwrap_or(f32::MAX);
            let energy_meta = cand.energy_meta.unwrap_or(0.0);
            let coherence = marginal_coherence_energy(&cand.metadata, &selected, rules);
            let total = energy_sim + energy_meta + coherence;
            let better = total < best_total
                || (total == best_total && cand.id < pool[best_idx].id);
            if better {
                best_total = total;
                best_idx = idx;
            }
        }
        let mut picked = pool.remove(best_idx);
        let coherence = marginal_coherence_energy(&picked.metadata, &selected, rules);
        let energy_sim = picked.energy_sim.unwrap_or(0.0);
        let energy_meta = picked.energy_meta.unwrap_or(0.0);
        picked.energy_coherence = Some(coherence);
        picked.energy = Some(energy_sim + energy_meta + coherence);
        selected.push(picked);
    }
    selected
}

//C(n, k) as an integer; None means the running product overflowed u64
fn combination_count(n: usize, k: usize) -> Option<u64> {
    if k > n {
        return Some(0);
    }
    let k = k.min(n - k);
    let mut acc: u64 = 1;
    for i in 0..k {
        let numerator = (n - i) as u64;
        let denominator = (i + 1) as u64;
        if acc > u64::MAX / numerator {
            return None;
        }
        acc = acc * numerator / denominator;
    }
    Some(acc)
}

//running set total uses the same coherence charge as greedy, summed over the subset
fn subset_total_energy(pool: &[ScoredPoint], chosen: &[usize], rules: &EnergyRules) -> f32 {
    let mut selected: Vec<ScoredPoint> = Vec::with_capacity(chosen.len());
    let mut total = 0.0f32;
    for &idx in chosen {
        let cand = &pool[idx];
        let energy_sim = cand.energy_sim.unwrap_or(f32::MAX);
        let energy_meta = cand.energy_meta.unwrap_or(0.0);
        let coherence = marginal_coherence_energy(&cand.metadata, &selected, rules);
        total += energy_sim + energy_meta + coherence;
        selected.push(cand.clone());
    }
    total
}

//equal totals keep the subset whose sorted ids come first
fn subset_ids_before(pool: &[ScoredPoint], left: &[usize], right: &[usize]) -> bool {
    let mut left_ids: Vec<&str> = left.iter().map(|&idx| pool[idx].id.as_str()).collect();
    let mut right_ids: Vec<&str> = right.iter().map(|&idx| pool[idx].id.as_str()).collect();
    left_ids.sort_unstable();
    right_ids.sort_unstable();
    left_ids < right_ids
}

struct BestSubset {
    energy: f32,
    idxs: Vec<usize>,
}

//walks index combinations in order; depth stays small because the cap limits k on large pools
fn search_subsets(
    pool: &[ScoredPoint],
    k: usize,
    start: usize,
    chosen: &mut Vec<usize>,
    rules: &EnergyRules,
    best: &mut BestSubset,
) {
    if chosen.len() == k {
        let energy = subset_total_energy(pool, chosen, rules);
        let take = best.idxs.is_empty()
            || energy < best.energy
            || (energy == best.energy && subset_ids_before(pool, chosen, &best.idxs));
        if take {
            best.energy = energy;
            best.idxs.clear();
            best.idxs.extend_from_slice(chosen);
        }
        return;
    }
    let still_needed = k - chosen.len();
    if start + still_needed > pool.len() {
        return;
    }
    let last = pool.len() - still_needed;
    for idx in start..=last {
        chosen.push(idx);
        search_subsets(pool, k, idx + 1, chosen, rules, best);
        chosen.pop();
    }
}

//pair-energy order makes the coherence column match the sequence shown to the client
fn stamp_coherence_in_pair_order(mut items: Vec<ScoredPoint>, rules: &EnergyRules) -> Vec<ScoredPoint> {
    items.sort_by(|a, b| {
        let a_pair = a.energy_sim.unwrap_or(f32::MAX) + a.energy_meta.unwrap_or(0.0);
        let b_pair = b.energy_sim.unwrap_or(f32::MAX) + b.energy_meta.unwrap_or(0.0);
        match a_pair.partial_cmp(&b_pair).unwrap_or(std::cmp::Ordering::Equal) {
            std::cmp::Ordering::Equal => a.id.cmp(&b.id),
            other => other,
        }
    });
    let mut selected: Vec<ScoredPoint> = Vec::with_capacity(items.len());
    for mut picked in items {
        let coherence = marginal_coherence_energy(&picked.metadata, &selected, rules);
        let energy_sim = picked.energy_sim.unwrap_or(0.0);
        let energy_meta = picked.energy_meta.unwrap_or(0.0);
        picked.energy_coherence = Some(coherence);
        picked.energy = Some(energy_sim + energy_meta + coherence);
        selected.push(picked);
    }
    selected
}

//scores every k-subset and keeps the lowest total; oversized pools use greedy instead
pub fn full_energy_select(
    pool: Vec<ScoredPoint>,
    k: usize,
    rules: &EnergyRules,
) -> Vec<ScoredPoint> {
    if k == 0 || pool.is_empty() {
        return Vec::new();
    }
    if k >= pool.len() {
        return stamp_coherence_in_pair_order(pool, rules);
    }
    match combination_count(pool.len(), k) {
        Some(count) if count <= FULL_SET_SEARCH_MAX_COMBINATIONS => {}
        _ => return greedy_energy_select(pool, k, rules),
    }
    let mut chosen: Vec<usize> = Vec::with_capacity(k);
    let mut best = BestSubset {
        energy: f32::MAX,
        idxs: Vec::new(),
    };
    search_subsets(&pool, k, 0, &mut chosen, rules, &mut best);
    if best.idxs.is_empty() {
        return Vec::new();
    }
    let winners: Vec<ScoredPoint> = best.idxs.into_iter().map(|idx| pool[idx].clone()).collect();
    stamp_coherence_in_pair_order(winners, rules)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use serde_json::json;

    #[test]
    fn metadata_violations_count_mismatches() {
        let rules = EnergyRules {
            require_metadata: HashMap::from([(
                "category".to_string(),
                json!("sports"),
            )]),
            ..EnergyRules::default()
        };
        let good = Record {
            id: "a".into(),
            vector: vec![1.0, 0.0],
            metadata: Some(json!({"category":"sports"})),
        };
        let bad = Record {
            id: "b".into(),
            vector: vec![1.0, 0.0],
            metadata: Some(json!({"category":"news"})),
        };
        assert_eq!(metadata_violation_count(&good, &rules), 0);
        assert_eq!(metadata_violation_count(&bad, &rules), 1);
    }

    #[test]
    fn avoid_metadata_adds_energy() {
        let rules = EnergyRules {
            avoid_metadata: HashMap::from([("status".to_string(), json!("archived"))]),
            penalty_per_violation: 3.0,
            ..EnergyRules::default()
        };
        let archived = Record {
            id: "a".into(),
            vector: vec![1.0, 0.0],
            metadata: Some(json!({"status":"archived"})),
        };
        let live = Record {
            id: "b".into(),
            vector: vec![1.0, 0.0],
            metadata: Some(json!({"status":"live"})),
        };
        assert_eq!(metadata_avoid_hit_count(&archived, &rules), 1);
        assert_eq!(metadata_avoid_hit_count(&live, &rules), 0);
        let (_, _, meta_archived) = pair_energy(&[1.0, 0.0], &archived, &Metric::Cosine, &rules);
        assert_eq!(meta_archived, 3.0);
    }

    #[test]
    fn greedy_set_penalizes_duplicate_metadata_values() {
        let rules = EnergyRules {
            unique_metadata_keys: vec!["category".to_string()],
            penalty_per_coherence_violation: 10.0,
            ..EnergyRules::default()
        };
        let pool = vec![
            ScoredPoint {
                id: "a".into(),
                score: 1.0,
                energy: Some(0.1),
                energy_sim: Some(0.1),
                energy_meta: Some(0.0),
                energy_coherence: None,
                metadata: Some(json!({"category":"sports"})),
            },
            ScoredPoint {
                id: "b".into(),
                score: 0.9,
                energy: Some(0.15),
                energy_sim: Some(0.15),
                energy_meta: Some(0.0),
                energy_coherence: None,
                metadata: Some(json!({"category":"sports"})),
            },
            ScoredPoint {
                id: "c".into(),
                score: 0.8,
                energy: Some(0.25),
                energy_sim: Some(0.25),
                energy_meta: Some(0.0),
                energy_coherence: None,
                metadata: Some(json!({"category":"news"})),
            },
        ];
        let picked = greedy_energy_select(pool, 2, &rules);
        assert_eq!(picked.len(), 2);
        assert_eq!(picked[0].id, "a");
        assert_eq!(picked[1].id, "c");
        assert_eq!(picked[1].energy_coherence, Some(0.0));
    }

    fn point(id: &str, energy_sim: f32, category: &str, lang: &str) -> ScoredPoint {
        ScoredPoint {
            id: id.into(),
            score: 1.0 - energy_sim,
            energy: Some(energy_sim),
            energy_sim: Some(energy_sim),
            energy_meta: Some(0.0),
            energy_coherence: None,
            metadata: Some(json!({"category": category, "lang": lang})),
        }
    }

    //a is cheapest alone; b+c is the cheaper pair once both category and lang must stay unique
    fn conflicting_pair_pool() -> Vec<ScoredPoint> {
        vec![
            point("a", 0.0, "sports", "en"),
            point("b", 1.0, "sports", "fr"),
            point("c", 1.0, "news", "en"),
            point("d", 3.0, "news", "fr"),
        ]
    }

    fn coherence_rules() -> EnergyRules {
        EnergyRules {
            unique_metadata_keys: vec!["category".to_string(), "lang".to_string()],
            penalty_per_coherence_violation: 10.0,
            set_search: crate::api::types::SetSearch::Full,
            ..EnergyRules::default()
        }
    }

    #[test]
    fn omitted_set_search_deserializes_as_greedy() {
        let rules: EnergyRules = serde_json::from_str("{}").unwrap();
        assert_eq!(rules.set_search, crate::api::types::SetSearch::Greedy);
        let rules: EnergyRules = serde_json::from_str(r#"{"set_search":"full"}"#).unwrap();
        assert_eq!(rules.set_search, crate::api::types::SetSearch::Full);
    }

    #[test]
    fn full_set_search_finds_bundle_greedy_misses() {
        let rules = coherence_rules();
        let greedy = greedy_energy_select(conflicting_pair_pool(), 2, &rules);
        assert_eq!(greedy[0].id, "a");
        assert_eq!(greedy[1].id, "d");
        let full = full_energy_select(conflicting_pair_pool(), 2, &rules);
        assert_eq!(full[0].id, "b");
        assert_eq!(full[1].id, "c");
        assert_eq!(full[0].energy, Some(1.0));
        assert_eq!(full[1].energy, Some(1.0));
        assert_eq!(full[0].energy_coherence, Some(0.0));
        assert_eq!(full[1].energy_coherence, Some(0.0));
    }

    #[test]
    fn full_set_search_uses_greedy_when_the_pool_is_too_large() {
        let rules = coherence_rules();
        let mut pool = conflicting_pair_pool();
        for i in 0..196 {
            pool.push(point(
                &format!("f{i:03}"),
                100.0,
                &format!("c{i}"),
                &format!("l{i}"),
            ));
        }
        let count = combination_count(pool.len(), 2).unwrap();
        assert!(count > FULL_SET_SEARCH_MAX_COMBINATIONS);
        let full = full_energy_select(pool.clone(), 2, &rules);
        let greedy = greedy_energy_select(pool, 2, &rules);
        assert_eq!(full[0].id, greedy[0].id);
        assert_eq!(full[1].id, greedy[1].id);
        assert_eq!(full[0].id, "a");
        assert_eq!(full[1].id, "d");
    }
}