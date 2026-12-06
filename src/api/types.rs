use serde::{Deserialize, Serialize}; //serde for serialization and deserialization
use serde_json::Value;
use std::collections::HashMap; //hashmap for metadata //value for metadata

//record carries id, vector and optional metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    pub id: String,       //record id
    pub vector: Vec<f32>, //vector: list of floats
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>, //metadata: optional metadata
}

//scored point carries id, score, energy, energy_sim, energy_meta
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScoredPoint {
    pub id: String, //record id
    pub score: f32, //score: score of the record
    //set when mode is energy: LOWER TOTAL ENERGY IS A BETTER MATCH
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub energy: Option<f32>, //total energy
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub energy_sim: Option<f32>, //similarity energy
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub energy_meta: Option<f32>, //metadata energy (require + avoid hits)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub energy_coherence: Option<f32>, //set coherence penalty for this picked row
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>, //metadata: optional metadata
}
//error response
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorResponse {
    pub code: String,    //error code
    pub message: String, //MSG
}

//create collection request
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateCollectionRequest {
    pub name: String,     //collection name
    pub dimension: usize, //dimension: number of dimensions
    pub metric: String,   //metric: cosine or euclidean
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InsertVectorsRequest {
    pub collection: String,   //collection name
    pub records: Vec<Record>, //records: list of records to insert
}

//default probe count when the client omits probe_buckets on the query json
fn default_probe_buckets() -> usize {
    1
}

fn default_penalty_per_violation() -> f32 {
    5.0
}

//query mode: similarity or energy
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum QueryMode {
    #[default]
    Similarity,
    Energy,
}

//greedy adds one row at a time; full scores every k-subset on a small pool
#[derive(Debug, Clone, Copy, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SetSearch {
    #[default]
    Greedy,
    Full,
}

//metadata keys that must equal the given json values or they add penalty energy
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct EnergyRules {
    #[serde(default)]
    pub require_metadata: HashMap<String, Value>,
    //contrast term: extra energy when a field equals a value the query wants to avoid
    #[serde(default)]
    pub avoid_metadata: HashMap<String, Value>,
    #[serde(default = "default_penalty_per_violation")]
    pub penalty_per_violation: f32,
    //set coherence: penalize duplicate values for these metadata keys across the k results
    #[serde(default)]
    pub unique_metadata_keys: Vec<String>,
    #[serde(default = "default_penalty_per_violation")]
    pub penalty_per_coherence_violation: f32,
    //omitted json stays greedy so older clients keep the same ranking
    #[serde(default)]
    pub set_search: SetSearch,
}

//query request
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryVectorsRequest {
    pub collection: String, //collection name
    pub vector: Vec<f32>,
    pub k: usize,
    //ivf only: how many nearest centroids to search (1 = fast, 2+ = wider recall)
    #[serde(default = "default_probe_buckets")]
    pub probe_buckets: usize,
    //similarity keeps today's ranking; energy ranks by lowest hand-built energy total
    #[serde(default)]
    pub mode: QueryMode, //query mode: similarity or energy
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub energy_rules: Option<EnergyRules>,
}
