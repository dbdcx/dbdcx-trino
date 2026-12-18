//! A loopback Trino gateway for dbdcx_browser_test. The SDK reads the port and closes stdin to stop it.

use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

use serde_json::json;

const CORS: &str = concat!(
    "Access-Control-Allow-Origin: *\r\n",
    "Access-Control-Allow-Methods: POST, GET, DELETE\r\n",
    "Access-Control-Allow-Headers: X-Trino-User, X-Trino-Source, X-Trino-Catalog, X-Trino-Schema, ",
    "X-Trino-Client-Capabilities\r\n",
);

fn serve(mut stream: TcpStream) -> io::Result<()> {
    let mut reader = BufReader::new(&stream);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let mut headers = HashMap::new();
    for line in reader.by_ref().lines() {
        let line = line?;
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
        }
    }
    if line.starts_with("OPTIONS /v1/statement") {
        return write!(stream, "HTTP/1.1 204 No Content\r\n{CORS}Connection: close\r\n\r\n");
    }
    let header = |name: &str| headers.get(name).map_or("", String::as_str);
    let length = header("content-length").parse::<usize>().unwrap_or_default();
    let mut bytes = vec![0; length.min(4096)];
    reader.read_exact(&mut bytes)?;
    let sql = String::from_utf8_lossy(&bytes);
    let port = stream.local_addr()?.port();
    let base = format!("http://127.0.0.1:{port}/v1/statement");
    let columns = json!([{"name":"id","type":"bigint"},{"name":"country","type":"varchar"}]);

    // Return a queued page without columns, then require the client to follow the supplied URL.
    let valid = header("x-trino-source") == "dbdcx"
        && header("x-trino-user") == "tester"
        && header("x-trino-catalog") == "tpch"
        && header("x-trino-schema") == "tiny"
        && header("x-trino-client-capabilities") == "PARAMETRIC_DATETIME"
        && !headers.contains_key("authorization");
    let request = line.trim_end().strip_suffix(" HTTP/1.1").unwrap_or_default();
    let page = match request {
        "POST /v1/statement" if valid && sql.contains("SELECT id, country FROM customers") => {
            let id = if sql.ends_with("AS trino_source LIMIT 0") {
                "plan"
            } else if sql.ends_with("WHERE false") {
                "empty"
            } else {
                "rows"
            };
            json!({"id":id, "nextUri":format!("{base}/queued/{id}")})
        }
        "GET /v1/statement/queued/plan" => json!({"id":"plan","columns":columns}),
        "GET /v1/statement/queued/empty" => json!({"id":"empty","columns":columns}),
        "GET /v1/statement/queued/rows" => json!({
            "id":"rows", "columns":columns, "data":[[1,"Austria"]], "nextUri":format!("{base}/executing/rows")
        }),
        "GET /v1/statement/executing/rows" => json!({"id":"rows","data":[[2,null]]}),
        _ => return write!(stream, "HTTP/1.1 400 Bad Request\r\n{CORS}Connection: close\r\n\r\n"),
    };
    let body = page.to_string();
    write!(
        stream,
        "HTTP/1.1 200 OK\r\n{CORS}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn main() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    println!("{}", listener.local_addr()?.port());
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            thread::spawn(move || serve(stream));
        }
    });
    io::copy(&mut io::stdin(), &mut io::sink())?;
    Ok(())
}
