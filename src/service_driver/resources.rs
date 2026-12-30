//! Project selected fields into Kosh result rows.
use super::*;
use database_domain::{ColumnMeta, GridData, Value};
use serde::{Deserialize, de::DeserializeOwned};

mod kubernetes;

const JSON: &str = "application/json";
const TABLE: &str = "application/json;as=Table;g=meta.k8s.io;v=v1";

fn decode<T: DeserializeOwned>(data: &[u8]) -> Result<T> {
    serde_json::from_slice(data)
        .map_err(|_| anyhow!("Unexpected API response. Check the service and version."))
}

fn grid(
    fields: &[(&str, &str)],
    rows: impl Iterator<Item = Vec<Value>>,
    more: bool,
) -> QueryResult {
    let mut grid = GridData::with_capacity(fields.len(), rows.size_hint().0);
    for row in rows {
        grid.push_row(row);
    }
    QueryResult {
        columns: fields
            .iter()
            .map(|&(name, kind)| ColumnMeta::simple(name, kind))
            .collect(),
        grid,
        has_more: more,
        ..QueryResult::empty()
    }
}

impl ServiceSession {
    fn url(&self, path: &[&str]) -> Url {
        let mut url = self.endpoint.clone();
        url.path_segments_mut()
            .expect("HTTP endpoint")
            .pop_if_empty()
            .extend(path);
        url
    }

    // Check service identity without enumerating queues, jobs or cluster workloads.
    pub(super) async fn probe(&self) -> Result<()> {
        let (url, field) = (self.url(&["version"]), "gitVersion");
        let mut state = self.state.lock().await;
        let bytes = self.get(&mut state, url, JSON).await?;
        let response = decode::<serde_json::Value>(&bytes)?;
        ensure!(
            response[field].is_string(),
            "The endpoint did not return a {} response.",
            self.engine
        );
        Ok(())
    }

    pub(super) async fn page(
        &self,
        state: &mut State,
        resource: &'static str,
        offset: usize,
        limit: usize,
        browse: bool,
    ) -> Result<QueryResult> {
        ensure!(
            offset.checked_add(limit + 1).is_some(),
            "Invalid page offset."
        );
        self.kubernetes_page(state, resource, offset, limit, browse)
            .await
    }
}
