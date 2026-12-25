//! Trino's direct HTTP protocol through a single gateway origin.
#![forbid(unsafe_code)]

mod client;
mod types;

use dbdcx::Error;
use dbdcx::arrow_buffer::Buffer;
use dbdcx::arrow_ipc::reader::StreamReader;
use dbdcx::functions::{
    Description, FederationDescription, Function, HostContext, Metadata, QualifiedName, RunContext, TableWork, Unit,
    Worker,
};

pub struct Trino;

fn table_sql(name: &QualifiedName) -> Result<String, Error> {
    if name.database.is_some() && name.schema.is_none() {
        return Err(Error::new("a catalog-qualified table needs a schema"));
    }
    let parts = [name.database.as_ref(), name.schema.as_ref(), Some(&name.table)];
    let quoted = parts
        .into_iter()
        .flatten()
        .map(|s| format!("\"{}\"", s.replace('"', "\"\"")))
        .collect::<Vec<_>>();
    Ok(format!("SELECT * FROM {}", quoted.join(".")))
}

fn statement(metadata: &Metadata) -> Result<String, Error> {
    let sql = metadata.string_argument(0)?;
    let sql = sql.trim();
    let sql = sql.strip_suffix(';').unwrap_or(sql).trim_end();
    if sql.is_empty() {
        return Err(Error::new("expected a Trino query"));
    }
    Ok(sql.into())
}

impl Function for Trino {
    async fn describe_call(metadata: &Metadata, cx: &HostContext) -> Result<Description, Error> {
        let name = metadata.federation().map(|request| request.table_name);
        let source = match &name {
            Some(table) => table_sql(table)?,
            None => statement(metadata)?,
        };
        let sql = format!("SELECT * FROM (\n{source}\n) AS trino_source LIMIT 0");
        let schema = client::Client::new(metadata)?.query(cx, sql, None).await?;
        let mut description = Description::from_schema(&schema)?;
        description.plan_data = Some(description.schema.clone());
        description.federation = Some(FederationDescription {
            dialect: "trino".into(),
            qualified_name: name,
            target_properties: None,
        });
        description.progress = Unit::Rows;
        Ok(description)
    }

    async fn run(metadata: &Metadata, scheduler: &mut RunContext) -> Result<(), Error> {
        // Each nextUri depends on the previous page. Keep the cursor in one worker.
        scheduler
            .yield_work(
                TableWork::new(execute)
                    .constant_state(metadata.bytes().to_vec())
                    .produces_output()
                    .max_workers(1),
            )
            .await?;
        Ok(())
    }
}

async fn execute(state: &Buffer, worker: &mut Worker) -> Result<Vec<u8>, Error> {
    let metadata = Metadata::parse(state.to_vec())?;
    // For pushed queries Hyper supplies the projected result instead of a source plan.
    let bytes = metadata
        .plan_data()
        .or_else(|| metadata.result_schema())
        .ok_or("missing Trino result schema")?;
    let expected = StreamReader::try_new(bytes, None)
        .map_err(|_| Error::new("invalid Trino result schema"))?
        .schema();
    let cx = HostContext::default();
    let mut batch = types::Batch::new(expected);
    // Execute the top-level SQL directly so Trino honors its final ORDER BY.
    client::Client::new(&metadata)?
        .query(&cx, statement(&metadata)?, Some((&mut batch, worker)))
        .await?;
    batch.emit(worker).await?;
    Ok(Vec::new())
}

#[cfg(target_arch = "wasm32")]
dbdcx::export! {
    table "trino" => Trino,
}
