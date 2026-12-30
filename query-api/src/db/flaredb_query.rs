use async_trait::async_trait;

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct QueryStats {
    pub elapsed_ms: Option<u64>,
    pub path: Option<String>,
    pub segments_total: Option<usize>,
    pub segments_indexed: Option<usize>,
    pub rows_scanned: Option<usize>,
    pub backend: String,
}

pub struct QueryResult {
    pub body: String,
    pub stats: Option<QueryStats>,
    pub sql: String,
    pub backend: String,
}

#[async_trait]
pub trait FlareDBQuerier: Send + Sync {
    async fn query(&self, sql: &str) -> Result<String, String>;

    async fn query_with_stats(&self, sql: &str) -> Result<QueryResult, String> {
        let body = self.query(sql).await?;
        Ok(QueryResult {
            body,
            stats: None,
            sql: sql.to_owned(),
            backend: "flaredb".to_owned(),
        })
    }
}

pub fn parse_jsonl<T: serde::de::DeserializeOwned>(body: &str) -> Vec<T> {
    body.lines()
        .filter(|l| !l.is_empty())
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect()
}

pub fn sanitize_input(input: &str) -> Result<String, String> {
    if input
        .chars()
        .all(|c| c.is_alphanumeric() || c == '-' || c == '_' || c == '.')
    {
        Ok(input.to_string())
    } else {
        Err(format!("Invalid input: {input}"))
    }
}

pub fn sanitize_timestamp(input: &str) -> Result<String, String> {
    let bytes = input.as_bytes();
    if bytes.len() < 10 || bytes.len() > 30 {
        return Err(format!("Invalid timestamp length: {input}"));
    }
    if bytes.iter().all(|&b| {
        b.is_ascii_digit()
            || b == b'-'
            || b == b':'
            || b == b'T'
            || b == b' '
            || b == b'.'
            || b == b'Z'
    }) {
        Ok(input.to_string())
    } else {
        Err(format!("Invalid timestamp: {input}"))
    }
}
