use dbdcx::Error;
use dbdcx::arrow_schema::Schema;
use dbdcx::functions::{HostContext, Metadata, Worker};
use dbdcx::runtime::http::Request;
use serde::Deserialize;
use serde_json::value::RawValue;
use url::Url;

use crate::types::{self, Batch, Column};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page<'a> {
    id: String,
    next_uri: Option<String>,
    columns: Option<Vec<Column>>,
    #[serde(borrow)]
    data: Option<Vec<&'a RawValue>>,
    error: Option<QueryError>,
}

#[derive(Deserialize)]
struct QueryError {
    #[serde(rename = "errorName")]
    name: String,
}

pub struct Client {
    endpoint: Url,
    headers: Vec<(String, String)>,
}

impl Client {
    pub fn new(metadata: &Metadata) -> Result<Self, Error> {
        let origin = metadata.string_argument(1)?;
        let invalid = || Error::new("expected an HTTPS gateway origin or loopback HTTP origin");
        let mut url = Url::parse(&origin).map_err(|_| invalid())?;
        let local = matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "localhost"));
        if !(url.scheme() == "https" || (local && url.scheme() == "http"))
            || !url.username().is_empty()
            || url.password().is_some()
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
            || !origin.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(invalid());
        }
        let optional = |index| -> Result<Option<String>, Error> {
            if index >= metadata.root().arguments().unwrap_or_default().len() {
                return Ok(None);
            }
            let value = metadata.optional_string_argument(index)?.filter(|s| !s.is_empty());
            if value
                .as_ref()
                .is_some_and(|s| s.trim() != s || !s.bytes().all(|b| b.is_ascii_graphic() || b == b' '))
            {
                return Err(Error::new("invalid Trino header value"));
            }
            Ok(value)
        };
        let mut headers = vec![
            ("X-Trino-User".into(), optional(2)?.unwrap_or_else(|| "dbdcx".into())),
            ("X-Trino-Source".into(), "dbdcx".into()),
            // Otherwise Trino sends legacy millisecond timestamps regardless of column precision.
            ("X-Trino-Client-Capabilities".into(), "PARAMETRIC_DATETIME".into()),
        ];
        for (index, key) in [(3, "X-Trino-Catalog"), (4, "X-Trino-Schema")] {
            if let Some(value) = optional(index)? {
                headers.push((key.into(), value));
            }
        }
        if let Some(token) = optional(5)? {
            if url.scheme() != "https" {
                return Err(Error::new("a Trino bearer token requires HTTPS"));
            }
            headers.push(("Authorization".into(), format!("Bearer {token}")));
        }
        url.set_path("/v1/statement");
        Ok(Self { endpoint: url, headers })
    }

    // Never replay the user or token to a backend address returned by a misconfigured proxy.
    fn next_url(&self, uri: &str, previous: &str) -> Result<String, Error> {
        let url = Url::parse(uri).map_err(|_| Error::new("invalid Trino nextUri"))?;
        if url.origin() != self.endpoint.origin()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || !url.path().starts_with("/v1/statement/")
            || url.path().contains('%')
            || url.as_str() == previous
        {
            return Err(Error::new(
                "invalid or repeated Trino nextUri, check gateway forwarding",
            ));
        }
        Ok(url.into())
    }

    fn request(&self, method: &str, url: &str) -> Request {
        Request {
            method: method.into(),
            url: url.into(),
            headers: self.headers.clone(),
            body: Vec::new(),
        }
    }

    async fn read(&self, cx: &HostContext, request: Request) -> Result<Vec<u8>, Error> {
        let mut response = cx.http_stream(request).await?;
        if response.status != 200 {
            return Err(Error::new(format!("Trino returned HTTP {}", response.status)));
        }
        let mut bytes = Vec::new();
        while let Some(piece) = response.next().await? {
            if bytes.len() + piece.len() > 4 * 1024 * 1024 {
                return Err(Error::new("Trino result page exceeds 4 MiB"));
            }
            bytes.extend_from_slice(&piece);
        }
        Ok(bytes)
    }

    pub async fn query(
        &self,
        cx: &HostContext,
        sql: String,
        mut output: Option<(&mut Batch, &mut Worker)>,
    ) -> Result<Schema, Error> {
        let mut request = self.request("POST", self.endpoint.as_str());
        request
            .headers
            .push(("Content-Type".into(), "text/plain;charset=UTF-8".into()));
        request.body = sql.into_bytes();
        let mut id = None;
        let mut schema = None;
        let mut cursor = None;
        let result = async {
            loop {
                let previous = request.url.clone();
                let bytes = self.read(cx, request).await?;
                let page: Page = serde_json::from_slice(&bytes).map_err(|_| Error::new("invalid Trino result page"))?;
                if page.id.is_empty() || id.as_ref().is_some_and(|previous| previous != &page.id) {
                    return Err(Error::new("Trino query ID changed"));
                }
                id = Some(page.id);
                cursor = page
                    .next_uri
                    .as_deref()
                    .map(|uri| self.next_url(uri, &previous))
                    .transpose()?;
                if let Some(error) = page.error {
                    // The message can echo SQL and credentials. Only include a symbolic error name.
                    let name = error.name;
                    if name.len() <= 80
                        && name
                            .bytes()
                            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
                    {
                        return Err(Error::new(format!("Trino query failed ({name})")));
                    }
                    return Err(Error::new("Trino query failed"));
                }
                if let Some(columns) = page.columns {
                    let actual = types::schema(&columns)?;
                    if let Some((batch, _)) = &output {
                        batch.check_schema(&actual)?;
                    }
                    if schema.as_ref().is_some_and(|s| *s != actual) {
                        return Err(Error::new("Trino columns changed between pages"));
                    }
                    schema = Some(actual);
                }
                for row in page.data.into_iter().flatten() {
                    if schema.is_none() {
                        return Err(Error::new("Trino returned data before columns"));
                    }
                    let (batch, worker) = output.as_mut().ok_or("unexpected rows during Trino schema discovery")?;
                    batch.push(row)?;
                    if batch.full() {
                        batch.emit(worker).await?;
                    }
                }
                let Some(next) = &cursor else { break };
                request = self.request("GET", next);
            }
            schema.ok_or_else(|| Error::new("missing Trino result columns"))
        }
        .await;
        // A decoding failure can leave a query running. Only cancel a validated cursor.
        if result.is_err()
            && let Some(next) = cursor
        {
            let _ = cx.http_stream(self.request("DELETE", &next)).await;
        }
        result
    }
}
