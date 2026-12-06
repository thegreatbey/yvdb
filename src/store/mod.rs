use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    sync::RwLock,
};

use serde_json::Value;

use crate::{
    api::types::{EnergyRules, Record, ScoredPoint, SetSearch},
    energy,
};

#[derive(Debug, Clone)]
pub enum Metric {
    Cosine,
    L2,
}

impl Metric {
    pub fn as_str(&self) -> &'static str {
        match self {
            Metric::Cosine => "cosine",
            Metric::L2 => "l2",
        }
    }
}

//metric name parsing that is forgiving about case (std::str::FromStr for clippy and idiomatic .parse())
impl FromStr for Metric {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "cosine" => Ok(Metric::Cosine),
            "l2" | "euclidean" => Ok(Metric::L2),
            other => Err(format!("unknown metric: {}", other)),
        }
    }
}

//centroid count built at index time; also caps probe_buckets on queries
pub const IVF_NUM_BUCKETS: usize = 4;

//IvfIndex: centroids + bucketed records for fast approximate search
pub struct IvfIndex {
    pub centroids: Vec<Vec<f32>>,
    pub buckets: HashMap<usize, Vec<Record>>,
}

struct Collection {
    dimension: usize,
    metric: Metric,
    ids: Vec<String>,
    vectors: Vec<Vec<f32>>,
    metadata: Vec<Option<Value>>,
    ivf: Option<IvfIndex>,
}

impl Collection {
    fn new(dimension: usize, metric: Metric) -> Self {
        Self {
            dimension,
            metric,
            ids: Vec::new(),
            vectors: Vec::new(),
            metadata: Vec::new(),
            ivf: None,
        }
    }

    //insert or update by id
    fn upsert(&mut self, rec: Record) {
        if let Some(pos) = self.ids.iter().position(|id| id == &rec.id) {
            self.vectors[pos] = rec.vector;
            self.metadata[pos] = rec.metadata;
            //data changed so old cluster buckets are stale until rebuilt
            self.ivf = None;
            return;
        }
        self.ids.push(rec.id);
        self.vectors.push(rec.vector);
        self.metadata.push(rec.metadata);
        self.ivf = None;
        //after enough vectors, build ivf once so queries scan one bucket not the whole collection
        if self.vectors.len() > 32 && self.ivf.is_none() {
            self.ivf = Some(build_ivf(
                &self.ids,
                &self.vectors,
                &self.metadata,
                IVF_NUM_BUCKETS,
            ));
        }
    }

    //remove by id if present; returns true when a record was removed
    fn remove(&mut self, id: &str) -> bool {
        if let Some(pos) = self.ids.iter().position(|x| x == id) {
            self.ids.remove(pos);
            self.vectors.remove(pos);
            self.metadata.remove(pos);
            self.ivf = None;
            return true;
        }
        false
    }
}

#[derive(Default)]
pub struct Store {
    //collections protected by a rwlock for concurrent reads and serialized writes
    collections: RwLock<HashMap<String, Collection>>,
}

pub struct Stats {
    pub count: usize,
    pub dimension: usize,
    pub metric: String,
}

impl Store {
    pub fn new() -> Self {
        Self {
            collections: RwLock::new(HashMap::new()),
        }
    }

    //returns all collections with basic statistics for discovery and UI listings
    pub fn list_all_stats(&self) -> Vec<(String, Stats)> {
        let guard = self.collections.read().unwrap();
        let mut out = Vec::with_capacity(guard.len());
        for (name, c) in guard.iter() {
            out.push((
                name.clone(),
                Stats {
                    count: c.ids.len(),
                    dimension: c.dimension,
                    metric: c.metric.as_str().to_string(),
                },
            ));
        }
        out
    }

    //get current config for a collection
    pub fn get_or_create_collection_config(&self, name: &str) -> Option<(usize, Metric)> {
        let guard = self.collections.read().unwrap();
        guard.get(name).map(|c| (c.dimension, c.metric.clone()))
    }

    //initialize a collection if missing
    pub fn ensure_collection(&self, name: &str, dimension: usize, metric: Metric) {
        let mut guard = self.collections.write().unwrap();
        guard
            .entry(name.to_string())
            .or_insert_with(|| Collection::new(dimension, metric));
    }

    pub fn upsert(&self, name: &str, rec: Record) {
        let mut guard = self.collections.write().unwrap();
        if let Some(c) = guard.get_mut(name) {
            c.upsert(rec);
        }
    }

    //delete a record by id; safe to call repeatedly
    pub fn delete(&self, name: &str, id: &str) -> bool {
        let mut guard = self.collections.write().unwrap();
        if let Some(c) = guard.get_mut(name) {
            return c.remove(id);
        }
        false
    }

    //returns (hits, probe_buckets_used) where 0 means flat full scan (no ivf path)
    pub fn top_k(
        &self,
        name: &str,
        query: &[f32],
        k: usize,
        probe_buckets: usize,
        energy_rules: Option<&EnergyRules>,
    ) -> Result<(Vec<ScoredPoint>, usize), String> {
        let energy_mode = energy_rules.is_some();
        let guard = self.collections.read().unwrap();
        let c = guard
            .get(name)
            .ok_or_else(|| "collection not found".to_string())?;

        //ivf: probe N nearest centroids so we score fewer vectors than a full scan
        if c.vectors.len() > 32 && c.ivf.is_some() {
            if let Some(ivf) = &c.ivf {
                if !ivf.centroids.is_empty() {
                    let probe_n = probe_buckets
                        .max(1)
                        .min(ivf.centroids.len())
                        .min(IVF_NUM_BUCKETS);
                    let bucket_ids = closest_n_centroids(query, &ivf.centroids, probe_n);
                    let mut results: Vec<ScoredPoint> = Vec::new();
                    let mut seen_ids: HashSet<String> = HashSet::new();
                    for bid in bucket_ids {
                        if let Some(bucket) = ivf.buckets.get(&bid) {
                            for rec in bucket {
                                if !seen_ids.insert(rec.id.clone()) {
                                    continue;
                                }
                                results.push(scored_point_from_record(
                                    query,
                                    &c.metric,
                                    rec.clone(),
                                    energy_rules,
                                ));
                            }
                        }
                    }
                    results = finalize_energy_or_similarity(results, energy_mode, k, energy_rules);
                    return Ok((results, probe_n));
                }
            }
        }

        //fallback flat search
        let mut results: Vec<ScoredPoint> = Vec::with_capacity(c.ids.len());
        for idx in 0..c.ids.len() {
            let rec = Record {
                id: c.ids[idx].clone(),
                vector: c.vectors[idx].clone(),
                metadata: c.metadata[idx].clone(),
            };
            results.push(scored_point_from_record(
                query,
                &c.metric,
                rec,
                energy_rules,
            ));
        }
        results = finalize_energy_or_similarity(results, energy_mode, k, energy_rules);
        Ok((results, 0))
    }

    //export all collections for snapshotting
    pub fn export_all(&self) -> Vec<CollectionExport> {
        let guard = self.collections.read().unwrap();
        let mut out = Vec::with_capacity(guard.len());
        for (name, c) in guard.iter() {
            let mut records = Vec::with_capacity(c.ids.len());
            for idx in 0..c.ids.len() {
                records.push(Record {
                    id: c.ids[idx].clone(),
                    vector: c.vectors[idx].clone(),
                    metadata: c.metadata[idx].clone(),
                });
            }
            out.push(CollectionExport {
                name: name.clone(),
                dimension: c.dimension,
                metric: c.metric.clone(),
                records,
            });
        }
        out
    }
}

//structure used by snapshot logic to serialize full collections
pub struct CollectionExport {
    pub name: String,
    pub dimension: usize,
    pub metric: Metric,
    pub records: Vec<Record>,
}

fn scored_point_from_record(
    query: &[f32],
    metric: &Metric,
    rec: Record,
    energy_rules: Option<&EnergyRules>,
) -> ScoredPoint {
    let score = match metric {
        Metric::Cosine => cosine_similarity(query, &rec.vector),
        Metric::L2 => -l2_distance(query, &rec.vector),
    };
    if let Some(rules) = energy_rules {
        let (energy, energy_sim, energy_meta) =
            energy::pair_energy(query, &rec, metric, rules);
        ScoredPoint {
            id: rec.id,
            score,
            energy: Some(energy),
            energy_sim: Some(energy_sim),
            energy_meta: Some(energy_meta),
            energy_coherence: None,
            metadata: rec.metadata,
        }
    } else {
        ScoredPoint {
            id: rec.id,
            score,
            energy: None,
            energy_sim: None,
            energy_meta: None,
            energy_coherence: None,
            metadata: rec.metadata,
        }
    }
}

//energy mode reads set_search; similarity mode sorts by score and truncates
fn finalize_energy_or_similarity(
    mut results: Vec<ScoredPoint>,
    energy_mode: bool,
    k: usize,
    energy_rules: Option<&EnergyRules>,
) -> Vec<ScoredPoint> {
    if energy_mode {
        if let Some(rules) = energy_rules {
            return match rules.set_search {
                SetSearch::Greedy => energy::greedy_energy_select(results, k, rules),
                SetSearch::Full => energy::full_energy_select(results, k, rules),
            };
        }
    }
    sort_scored_points(&mut results, energy_mode);
    let take = k.min(results.len());
    results.truncate(take);
    results
}

//similarity mode sorts high-to-low score; energy mode sorts low-to-high total energy
fn sort_scored_points(results: &mut [ScoredPoint], energy_mode: bool) {
    if energy_mode {
        results.sort_by(|a, b| {
            let ae = a.energy.unwrap_or(f32::MAX);
            let be = b.energy.unwrap_or(f32::MAX);
            match ae.partial_cmp(&be).unwrap_or(std::cmp::Ordering::Equal) {
                std::cmp::Ordering::Equal => a.id.cmp(&b.id),
                other => other,
            }
        });
    } else {
        results.sort_by(|a, b| {
            match b
                .score
                .partial_cmp(&a.score)
                .unwrap_or(std::cmp::Ordering::Equal)
            {
                std::cmp::Ordering::Equal => a.id.cmp(&b.id),
                other => other,
            }
        });
    }
}

//dot product based similarity that stays simple for the first version
pub(crate) fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    //lengths must match or we would panic on b[i]; skip bad rows instead of crashing the server
    if a.len() != b.len() {
        return f32::NEG_INFINITY;
    }
    let mut dot = 0.0f32;
    let mut na = 0.0f32;
    let mut nb = 0.0f32;
    for i in 0..a.len() {
        dot += a[i] * b[i];
        na += a[i] * a[i];
        nb += b[i] * b[i];
    }
    let denom = (na.sqrt() * nb.sqrt()).max(1e-12);
    dot / denom
}

pub(crate) fn l2_distance(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() {
        return f32::MAX;
    }
    let mut sum = 0.0f32;
    for i in 0..a.len() {
        let d = a[i] - b[i];
        sum += d * d;
    }
    sum.sqrt()
}

//kmeans builds centroid points; each vector later lands in the bucket of its nearest centroid
fn kmeans(vectors: &[Vec<f32>], k: usize, iters: usize) -> Vec<Vec<f32>> {
    if vectors.is_empty() || k == 0 {
        return vec![];
    }
    let dim = vectors[0].len();
    let mut cents: Vec<Vec<f32>> = (0..k.min(vectors.len()))
        .map(|i| vectors[i % vectors.len()].clone())
        .collect();
    for _ in 0..iters {
        let mut sums: Vec<Vec<f32>> = vec![vec![0.0; dim]; cents.len()];
        let mut cnts = vec![0usize; cents.len()];
        for v in vectors {
            let mut best = 0;
            let mut bestd = f32::MAX;
            for (j, c) in cents.iter().enumerate() {
                let d = l2_distance(v, c);
                if d < bestd {
                    bestd = d;
                    best = j;
                }
            }
            for d in 0..dim {
                sums[best][d] += v[d];
            }
            cnts[best] += 1;
        }
        for j in 0..cents.len() {
            if cnts[j] > 0 {
                for d in 0..dim {
                    cents[j][d] = sums[j][d] / cnts[j] as f32;
                }
            }
        }
    }
    cents
}

//pack records into buckets keyed by centroid index for fast query routing
fn build_ivf(
    ids: &[String],
    vectors: &[Vec<f32>],
    metadata: &[Option<Value>],
    k: usize,
) -> IvfIndex {
    let cents = kmeans(vectors, k, 5);
    let mut buckets: HashMap<usize, Vec<Record>> = HashMap::new();
    for (i, v) in vectors.iter().enumerate() {
        let mut best = 0usize;
        let mut bestd = f32::MAX;
        for (j, c) in cents.iter().enumerate() {
            let d = l2_distance(v, c);
            if d < bestd {
                bestd = d;
                best = j;
            }
        }
        let rec = Record {
            id: ids[i].clone(),
            vector: v.clone(),
            metadata: metadata[i].clone(),
        };
        buckets.entry(best).or_default().push(rec);
    }
    IvfIndex {
        centroids: cents,
        buckets,
    }
}

//pick the N nearest centroid indices for ivf bucket probing (probe_buckets on the query)
fn closest_n_centroids(query: &[f32], cents: &[Vec<f32>], n: usize) -> Vec<usize> {
    if cents.is_empty() {
        return vec![];
    }
    let take_n = n.max(1).min(cents.len());
    let mut by_dist: Vec<(usize, f32)> = cents
        .iter()
        .enumerate()
        .map(|(j, c)| (j, l2_distance(query, c)))
        .collect();
    by_dist.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
    by_dist
        .into_iter()
        .take(take_n)
        .map(|(j, _)| j)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    /*
    Tests for cosine_similarity, l2_distance, and basic store ops.

    Test Cases Covered:
    - Cosine: parallel ≈ 1, orthogonal ≈ 0
    - L2: unit distance along one axis
    - Store: upsert, top_k ordering, delete idempotency
    - Sorting: deterministic tie-break by ID on equal scores
    */

    #[test]
    fn cosine_similarity_basic() {
        //same direction gives similarity near 1
        let a = [1.0f32, 0.0, 0.0];
        let b = [2.0f32, 0.0, 0.0];
        let s = super::cosine_similarity(&a, &b);
        assert!((s - 1.0).abs() < 1e-6);

        //orthogonal vectors give similarity near 0
        let c = [0.0f32, 1.0, 0.0];
        let s2 = super::cosine_similarity(&a, &c);
        assert!(s2.abs() < 1e-6);
    }

    #[test]
    fn l2_distance_basic() {
        //unit distance across one axis
        let a = [1.0f32, 0.0, 0.0];
        let b = [0.0f32, 0.0, 0.0];
        let d = super::l2_distance(&a, &b);
        assert!((d - 1.0).abs() < 1e-6);
    }

    #[test]
    fn store_upsert_and_top_k() {
        let store = Store::new();
        store.ensure_collection("demo", 3, Metric::Cosine);

        store.upsert(
            "demo",
            Record {
                id: "a".into(),
                vector: vec![1.0, 0.0, 0.0],
                metadata: None,
            },
        );
        store.upsert(
            "demo",
            Record {
                id: "b".into(),
                vector: vec![0.0, 1.0, 0.0],
                metadata: None,
            },
        );

        let (results, probes_used) =
            store.top_k("demo", &[0.9, 0.1, 0.0], 2, 1, None).unwrap();
        assert_eq!(probes_used, 0);
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].id, "a");
        assert!(results[0].score >= results[1].score);
    }

    #[test]
    fn store_delete_removes_and_is_idempotent() {
        let store = Store::new();
        store.ensure_collection("demo", 2, Metric::Cosine);
        store.upsert(
            "demo",
            Record {
                id: "a".into(),
                vector: vec![1.0, 0.0],
                metadata: None,
            },
        );
        let count = store
            .list_all_stats()
            .into_iter()
            .find(|(n, _)| n == "demo")
            .map(|(_, s)| s.count)
            .unwrap_or(0);
        assert_eq!(count, 1);

        let first = store.delete("demo", "a");
        assert!(first);
        let second = store.delete("demo", "a");
        assert!(!second);

        let count2 = store
            .list_all_stats()
            .into_iter()
            .find(|(n, _)| n == "demo")
            .map(|(_, s)| s.count)
            .unwrap_or(0);
        assert_eq!(count2, 0);
    }

    #[test]
    fn equal_scores_sort_by_id() {
        let store = Store::new();
        store.ensure_collection("demo", 2, Metric::Cosine);
        //two records with identical vectors give equal scores for many queries
        store.upsert(
            "demo",
            Record {
                id: "a".into(),
                vector: vec![1.0, 0.0],
                metadata: None,
            },
        );
        store.upsert(
            "demo",
            Record {
                id: "b".into(),
                vector: vec![1.0, 0.0],
                metadata: None,
            },
        );

        let (results, _) = store.top_k("demo", &[1.0, 0.0], 2, 1, None).unwrap();
        assert_eq!(results.len(), 2);
        //stable ordering on ties should use id ascending
        assert_eq!(results[0].id, "a");
        assert_eq!(results[1].id, "b");
    }

    #[test]
    fn energy_mode_prefers_metadata_match() {
        use std::collections::HashMap;

        use serde_json::json;

        use crate::api::types::EnergyRules;

        let store = Store::new();
        store.ensure_collection("demo", 2, Metric::Cosine);
        store.upsert(
            "demo",
            Record {
                id: "close_wrong_meta".into(),
                vector: vec![1.0, 0.0],
                metadata: Some(json!({"category":"news"})),
            },
        );
        store.upsert(
            "demo",
            Record {
                id: "far_right_meta".into(),
                vector: vec![0.7, 0.7],
                metadata: Some(json!({"category":"sports"})),
            },
        );
        let rules = EnergyRules {
            require_metadata: HashMap::from([("category".to_string(), json!("sports"))]),
            penalty_per_violation: 10.0,
            ..EnergyRules::default()
        };
        let (results, _) = store
            .top_k("demo", &[1.0, 0.0], 1, 1, Some(&rules))
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].id, "far_right_meta");
        assert!(results[0].energy.is_some());
    }

    #[test]
    fn closest_n_centroids_orders_by_distance() {
        let cents = vec![vec![0.0, 0.0], vec![10.0, 0.0], vec![0.0, 10.0]];
        let ids = closest_n_centroids(&[0.1, 0.0], &cents, 2);
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[0], 0);
        assert_ne!(ids[0], ids[1]);
    }
}
