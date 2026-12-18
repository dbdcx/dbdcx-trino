use std::cell::RefCell;
use std::collections::VecDeque;
use std::pin::Pin;

use dbdcx::arrow_array::cast::AsArray;
use dbdcx::arrow_array::types::{Date32Type, Decimal128Type, Int64Type, TimestampMicrosecondType};
use dbdcx::arrow_ipc::reader::StreamReader;
use dbdcx::arrow_schema::{DataType, Field, Schema};
use dbdcx_test_core::federation::Source;
use dbdcx_test_core::functions::{Description, QualifiedName, Value::Text, encode_metadata, stream};
use dbdcx_test_core::scheduler::Options;
use dbdcx_test_core::{HttpRequest, HttpResponse, Transport};
use dbdcx_test_native::{Runtime, pool::InstancePool};
use serde_json::{Value, json};

const ORIGIN: &str = "https://gateway.example";
const NEXT: &str = "https://gateway.example/v1/statement/queued/q/slug/1";

fn source(sql: &str) -> Source<'_> {
    Source {
        extension: "trino",
        function: "trino",
        access: "user",
        parameters: &["sql", "gateway_url", "user", "catalog", "schema", "token"],
        arguments: vec![
            Text(Some(sql)),
            Text(Some(ORIGIN)),
            Text(Some("tester")),
            Text(Some("tpch")),
            Text(Some("tiny")),
            Text(Some("secret")),
        ],
        table: None,
    }
}

#[derive(Default)]
struct Gateway {
    requests: RefCell<Vec<HttpRequest>>,
    replies: RefCell<VecDeque<HttpResponse>>,
}

impl Transport for Gateway {
    fn send(&self, request: HttpRequest) -> Pin<Box<dyn Future<Output = HttpResponse>>> {
        self.requests.borrow_mut().push(request);
        Box::pin(std::future::ready(
            self.replies.borrow_mut().pop_front().expect("unexpected request"),
        ))
    }
}

impl Gateway {
    fn reply(&self, status: u16, body: Value) {
        self.replies.borrow_mut().push_back(HttpResponse {
            status,
            body: body.to_string().into_bytes(),
            ..Default::default()
        });
    }

    fn page(&self, body: Value) {
        self.reply(200, body);
    }
}

fn with_pool(test: impl FnOnce(&InstancePool, &Gateway)) {
    let path = std::env::var_os("TRINO_WASM").unwrap();
    let runtime = Runtime::load(&std::fs::read(path).unwrap()).unwrap();
    let pool = InstancePool::new(&runtime, 1).unwrap();
    let host = Gateway::default();
    test(&pool, &host);
    assert!(host.replies.borrow().is_empty());
    assert_eq!(runtime.imports().http().unwrap().live(), 0);
}

fn columns(kinds: &[&str]) -> Value {
    Value::Array(
        kinds
            .iter()
            .enumerate()
            .map(|(i, k)| json!({"name":format!("c{i}"),"type":k}))
            .collect(),
    )
}

#[test]
fn queued_pages_types_and_headers() {
    with_pool(|pool, host| {
        let cols = columns(&[
            "bigint",
            "boolean",
            "decimal(20, 2)",
            "date",
            "timestamp(6) with time zone",
            "varbinary",
            "varchar",
            "json",
        ]);
        host.page(json!({"id":"q","nextUri":NEXT}));
        host.page(json!({"id":"q","columns":cols}));
        host.page(json!({"id":"q","nextUri":NEXT}));
        host.page(json!({
            "id": "q",
            "columns": cols,
            "data": [[
                i64::MAX, true, "-123456789012345678.90", "1969-12-31",
                "1970-01-01 01:00:00.000123 +01:00", "AP8=", "A\n😀", "{}"
            ]],
            "nextUri": format!("{ORIGIN}/v1/statement/executing/q/x/2")
        }));
        host.page(json!({"id":"q","data":[[null,null,null,null,null,null,null,null]]}));
        let run = pool
            .run(
                host,
                &source("SELECT * FROM t; ").request().unwrap(),
                &Options::default(),
            )
            .unwrap();
        let requests = host.requests.borrow();
        assert_eq!(
            requests.iter().map(|r| r.method.as_str()).collect::<Vec<_>>(),
            ["POST", "GET", "POST", "GET", "GET"]
        );
        assert_eq!(requests[0].url, format!("{ORIGIN}/v1/statement"));
        assert_eq!(
            requests[0].body,
            b"SELECT * FROM (\nSELECT * FROM t\n) AS trino_source LIMIT 0"
        );
        assert_eq!(requests[2].body, b"SELECT * FROM t");
        assert_eq!(requests[1].url, NEXT);
        for req in requests.iter() {
            for (key, value) in [
                ("X-Trino-User", "tester"),
                ("X-Trino-Client-Capabilities", "PARAMETRIC_DATETIME"),
                ("X-Trino-Catalog", "tpch"),
                ("X-Trino-Schema", "tiny"),
                ("Authorization", "Bearer secret"),
            ] {
                assert!(
                    req.headers
                        .iter()
                        .any(|(k, v)| k.eq_ignore_ascii_case(key) && v == value)
                );
            }
        }
        let b = StreamReader::try_new(run.outputs[0].as_slice(), None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(b.num_rows(), 2);
        assert!(b.columns().iter().all(|c| c.is_null(1)));
        assert_eq!(b.column(0).as_primitive::<Int64Type>().value(0), i64::MAX);
        assert!(b.column(1).as_boolean().value(0));
        assert_eq!(
            b.column(2).as_primitive::<Decimal128Type>().value(0),
            -12345678901234567890
        );
        assert_eq!(b.column(3).as_primitive::<Date32Type>().value(0), -1);
        assert_eq!(b.column(4).as_primitive::<TimestampMicrosecondType>().value(0), 123);
        assert_eq!(b.column(5).as_binary::<i32>().value(0), [0, 255]);
        assert_eq!(b.column(6).as_string::<i32>().value(0), "A\n😀");
        assert_eq!(b.schema().field(7).metadata()["dbdcx:type"], "JSON");
    });
}

#[test]
fn pushed_execution_and_target_identity() {
    with_pool(|pool, host| {
        let mut table = source("");
        table.arguments[0] = Text(None);
        table.table = Some(QualifiedName {
            database: Some("tpch".into()),
            schema: Some("ti.ny".into()),
            table: "na\"tion".into(),
        });
        let raw = source("SELECT 'A' AS name");
        let cols = columns(&["varchar"]);
        for _ in 0..2 {
            host.page(json!({"id":"q","columns":cols}));
        }
        let options = Options::default();
        let a = pool.plan(host, &table.request().unwrap(), &options).unwrap();
        let b = pool.plan(host, &raw.request().unwrap(), &options).unwrap();
        assert_eq!(a.dialect.as_deref(), Some("trino"));
        assert_eq!(a.qualified_name, table.table);
        assert!(String::from_utf8_lossy(&host.requests.borrow()[0].body).contains(r#""tpch"."ti.ny"."na""tion""#));
        assert!(table.target(&a).unwrap() == raw.target(&b).unwrap());
        let mut different = raw.clone();
        different.arguments[4] = Text(Some("other"));
        assert!(table.target(&a).unwrap() != different.target(&b).unwrap());
        let expected = Schema::new(vec![Field::new("alias", DataType::Utf8, true)]);
        let mut metadata = dbdcx::functions::Metadata::parse(raw.request().unwrap())
            .unwrap()
            .root()
            .unpack();
        metadata.result_schema = Some(stream(&expected, None).unwrap());
        let pushed = encode_metadata(&metadata);
        host.page(json!({"id":"q","columns":cols,"data":[["A"]]}));
        let result = pool
            .run_planned(host, Description::default(), &pushed, &options)
            .unwrap();
        let mut output = StreamReader::try_new(result.outputs[0].as_slice(), None).unwrap();
        assert_eq!(output.next().unwrap().unwrap().schema().field(0).name(), "alias");
        assert_eq!(host.requests.borrow().len(), 3);
    });
}

#[test]
fn rejects_unsafe_destinations_and_redacts_errors() {
    with_pool(|pool, host| {
        let mut call = source("SELECT 1");
        let plan = |call: &Source| {
            pool.plan(host, &call.request().unwrap(), &Options::default())
                .unwrap_err()
                .to_string()
        };
        for url in [
            "https://user:secret@gateway.example",
            "http://gateway.example",
            "http://127.0.0.1:8080",
            "https://gateway.example/?secret",
        ] {
            call.arguments[1] = Text(Some(url));
            assert!(!plan(&call).contains("secret"));
        }
        assert!(host.requests.borrow().is_empty());
        call.arguments[1] = Text(Some(ORIGIN));
        for next in [
            "https://gateway.example:8443/v1/statement/q",
            "https://gateway.example@untrusted.example/v1/statement/q",
            "https://elsewhere.example/v1/statement/q",
            "https://gateway.example/api/public/backends",
            "https://gateway.example/v1/statement/../../admin",
        ] {
            host.page(json!({"id":"q","nextUri":next}));
            assert!(plan(&call).contains("nextUri"));
        }
        assert_eq!(host.requests.borrow().len(), 5);
        host.reply(401, json!({"message":"secret"}));
        let message = plan(&call);
        assert!(message.contains("401") && !message.contains("secret"));
        host.page(json!({"id":"q","error":{"errorName":"SYNTAX_ERROR","message":"secret"}}));
        let message = plan(&call);
        assert!(message.contains("SYNTAX_ERROR") && !message.contains("secret"));
    });
}

#[test]
fn cancels_on_schema_mismatch() {
    with_pool(|pool, host| {
        host.page(json!({"id":"q","columns":columns(&["bigint"])}));
        host.page(json!({"id":"q","columns":columns(&["varchar"]),"nextUri":NEXT}));
        host.reply(204, Value::Null);
        let err = pool
            .run(host, &source("SELECT 1").request().unwrap(), &Options::default())
            .unwrap_err();
        assert!(err.to_string().contains("unexpected Trino type"));
        let requests = host.requests.borrow();
        assert_eq!(requests[2].method, "DELETE");
        assert_eq!(requests[2].url, NEXT);
    });
}

#[test]
fn empty_and_large_results() {
    with_pool(|pool, host| {
        let cols = columns(&["integer"]);
        let request = source("SELECT n FROM t").request().unwrap();
        for _ in 0..3 {
            host.page(json!({"id":"q","columns":cols}));
        }
        assert!(
            pool.run(host, &request, &Options::default())
                .unwrap()
                .outputs
                .is_empty()
        );
        host.page(json!({"id":"q","columns":cols,"data":(0..10000).map(|i|[i]).collect::<Vec<_>>()}));
        let result = pool.run(host, &request, &Options::default()).unwrap();
        let sizes: Vec<_> = result
            .outputs
            .iter()
            .map(|v| {
                StreamReader::try_new(v.as_slice(), None)
                    .unwrap()
                    .next()
                    .unwrap()
                    .unwrap()
                    .num_rows()
            })
            .collect();
        assert_eq!(sizes, [4096, 4096, 1808]);
    });
}

#[test]
fn rejects_broken_cursors_and_malformed_pages() {
    with_pool(|pool, host| {
        let request = source("SELECT 1").request().unwrap();
        let error = || pool.plan(host, &request, &Options::default()).unwrap_err().to_string();
        host.page(json!({"id":"q","nextUri":NEXT}));
        host.page(json!({"id":"q","nextUri":NEXT}));
        host.reply(204, Value::Null);
        assert!(error().contains("repeated"));
        assert_eq!(host.requests.borrow()[2].method, "DELETE");
        host.page(json!({"id":"q","nextUri":NEXT}));
        host.page(json!({"id":"different","columns":columns(&["integer"])}));
        host.reply(204, Value::Null);
        assert!(error().contains("ID changed"));
        host.page(json!({"id":"q","data":[[1]]}));
        assert!(error().contains("before columns"));
        host.page(json!({"id":"q","columns":columns(&["array(bigint)"])}));
        assert!(error().contains("unsupported Trino type"));
        host.page(json!({"id":"q","columns":columns(&["timestamp(9)"])}));
        assert!(error().contains("precision"));
    });
}
