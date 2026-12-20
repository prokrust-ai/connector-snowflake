use super::*;
use arrow::array::{Decimal128Array, Int64Array, TimestampMicrosecondArray, UInt64Array};
use flate2::{Compression, write::GzEncoder};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use prokrust_connector_sdk::now;
use serde_json::Value;
use std::{
    fs,
    io::Write,
    os::unix::fs::symlink,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer},
};

const HOST: &str = "example-retail.snowflakecomputing.com";
const HANDLE: &str = "e4ce975e-f7ff-4b5e-b15e-bf25f59371ae";

fn example(federation: bool) -> Value {
    let resource = if federation {
        include_str!("../examples/retail-federation.json")
    } else {
        include_str!("../examples/retail-token.json")
    };
    serde_json::from_str::<Value>(resource).unwrap()["spec"].take()
}

fn config(federation: bool) -> Config {
    serde_json::from_value(example(federation)).unwrap()
}

fn policy(spec: &Value) -> auth::Policy {
    serde_json::from_value(json!({"bindings":[{"workspace":"analytics","spec":spec}],"audience":format!("https://{HOST}")})).unwrap()
}

fn provider() -> Snowflake {
    Snowflake::new(config(true), PathBuf::new(), &[4; 32]).unwrap()
}
fn table() -> Table {
    Table {
        schema: "RETAIL".into(),
        table: "INVOICES".into(),
    }
}

#[test]
fn installer_scope_and_audience_are_mandatory() {
    for federation in [true, false] {
        let mut spec = example(federation);
        let binding = policy(&spec);
        binding.admit("analytics", &config(federation)).unwrap();
        assert!(binding.admit("other", &config(federation)).is_err());
        for key in ["expectedUser", "warehouse", "role", "database"] {
            let mut wrong = spec.clone();
            wrong[key] = json!("OTHER");
            assert!(
                binding
                    .admit("analytics", &serde_json::from_value(wrong).unwrap())
                    .is_err()
            );
        }
        spec["authMode"] = if federation {
            json!("token")
        } else {
            json!("federation")
        };
        assert!(
            policy(&spec)
                .admit("analytics", &serde_json::from_value(spec).unwrap())
                .is_err()
        );
    }
    for host in [
        "other.snowflakecomputing.com",
        "tenant.snowflakecomputing.com.evil",
        "user@tenant.snowflakecomputing.com",
        "localhost",
        "tenant.snowflakecomputing.com:443",
        "tenant.snowflakecomputing.com/",
    ] {
        let mut spec = example(true);
        spec["accountHost"] = json!(host);
        assert!(
            policy(&spec)
                .admit("analytics", &serde_json::from_value(spec).unwrap())
                .is_err()
        );
    }
}

#[test]
fn exact_identifiers_and_allowlist_prevent_sql_fragments() {
    let source = provider();
    let schemas = Snowflake::schemas().unwrap();
    let s = make_selector(
        "v1",
        &serde_json::from_str(include_str!("../examples/selector.json")).unwrap(),
    )
    .unwrap();
    schemas.validate(&s).unwrap();
    let t = source.table(&s).unwrap();
    assert_eq!(
        source.select(&t, &["Id".into(), "ORDER".into()]).unwrap(),
        r#"SELECT "Id", "ORDER" FROM "DEMO"."RETAIL"."INVOICES""#
    );
    for name in [
        "A\"",
        "x;DELETE",
        "t JOIN abc",
        "t.c",
        "col..",
        "*",
        "'x'",
        "123",
        "\n",
    ] {
        assert!(source.select(&t, &[name.into()]).is_err());
        let bad = make_selector(
            "v1",
            &json!({"kind":"table","schema":"RETAIL","table":name}),
        )
        .unwrap();
        assert!(schemas.validate(&bad).is_err() && source.table(&bad).is_err());
    }
    assert!(source.select(&t, &["X".into(), "X".into()]).is_err());
    assert!(
        source
            .table(
                &make_selector(
                    "v1",
                    &json!({"kind":"table","schema":"OTHER","table":"SAFE"})
                )
                .unwrap()
            )
            .is_err()
    );
}

fn columns() -> Value {
    json!([
        {"name":"ID","type":"fixed","precision":10,"scale":0,"nullable":false},
        {"name":"D","type":"FIXED","precision":38,"scale":4,"nullable":true},
        {"name":"L","type":"timestamp_ntz","nullable":false},
        {"name":"U","type":"timestamp_tz","nullable":false},
        {"name":"F","type":"real","nullable":false},
        {"name":"B","type":"boolean","nullable":false},
        {"name":"S","type":"text","nullable":true},
        {"name":"DATE","type":"date","nullable":true}
    ])
}

#[test]
fn exact_typed_parquet_and_corresponding_row_lineage() {
    let cols: Vec<rows::Column> = serde_json::from_value(columns()).unwrap();
    let source: rows::Rows = serde_json::from_value(json!([
        [
            "42",
            "-1234567890123456789012.3400",
            "-0.100000000",
            "123.456000000 1500",
            "2.5",
            "false",
            null,
            "-1"
        ],
        ["43", null, "0", "0 1440", "3.5", "true", "null", null]
    ]))
    .unwrap();
    let result = rows::batch(&cols, &source).unwrap();
    let (bytes, lineage) = rows::logical_pair(&result, "source", 32).unwrap();
    let read = |b: Bytes| {
        ParquetRecordBatchReaderBuilder::try_new(b)
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
    };
    let data = read(bytes);
    assert_eq!(data.num_rows(), 2);
    assert_eq!(
        data.column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        42
    );
    assert_eq!(
        data.column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap()
            .value(0),
        -12345678901234567890123400i128
    );
    assert_eq!(
        data.column(2)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0),
        -100000
    );
    assert_eq!(
        data.column(3)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0),
        123456000
    );
    assert_eq!(
        read(lineage)
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values(),
        &[32, 33]
    );
    let schema = rows::schema(&cols).unwrap();
    assert_eq!(
        schema.fields[2].r#type.kind.as_known(),
        Some(TypeKind::LocalDatetimeMicros)
    );
    assert_eq!(
        schema.fields[3].r#type.kind.as_known(),
        Some(TypeKind::TimestampMicrosUtc)
    );
    for (i, v) in [
        (0, None),
        (0, Some("12345678901")),
        (1, Some("0.12345")),
        (2, Some("1.000000001")),
        (3, Some("0")),
    ] {
        let mut invalid = source.clone();
        invalid[0][i] = v.map(str::to_owned);
        assert!(rows::batch(&cols, &invalid).is_err());
    }
    let mut bad = columns();
    bad[0]["type"] = json!("variant");
    assert!(rows::schema(&serde_json::from_value::<Vec<_>>(bad).unwrap()).is_err());
}

fn result(now_ms: i64) -> Value {
    json!({"statementHandle":HANDLE,"createdOn":now_ms,
        "resultSetMetaData":{"format":"jsonv2","numRows":3,"rowType":[columns()[0].clone()],
            "partitionInfo":[{"rowCount":1,"uncompressedSize":10},{"rowCount":2,"uncompressedSize":20}]},
        "data":[["1001"]]})
}

#[test]
fn adopted_handles_are_connection_bound_and_authenticated() {
    let p = provider();
    let mut result: ResultSet = serde_json::from_value(result(now().seconds * 1000)).unwrap();
    result.validate().unwrap();
    let mut view = p.freeze(table(), vec![], result).unwrap();
    p.restore(&view).unwrap();
    let wrong = Snowflake::new(config(true), PathBuf::new(), &[5; 32]).unwrap();
    assert!(wrong.restore(&view).is_err());
    let other = Snowflake::new(config(false), PathBuf::new(), &[4; 32]).unwrap();
    assert!(other.restore(&view).is_err());
    let mut forged: Value = serde_json::from_slice(&view.snapshot_descriptor).unwrap();
    forged["frozen"]["handle"] = json!("00000000-0000-0000-0000-000000000000");
    view.snapshot_descriptor = serde_json_canonicalizer::to_vec(&forged).unwrap();
    assert!(p.restore(&view).is_err());
}

#[test]
fn corrupt_or_expired_layouts_fail_closed() {
    for (field, value) in [
        ("numRows", json!(4)),
        ("format", json!("other")),
        ("partitionInfo", json!([])),
        (
            "partitionInfo",
            json!([{"rowCount":3,"uncompressedSize":16777217}]),
        ),
    ] {
        let mut raw = result(now().seconds * 1000);
        raw["resultSetMetaData"][field] = value;
        assert!(
            serde_json::from_value::<ResultSet>(raw)
                .unwrap()
                .validate()
                .is_err()
        );
    }
    let old = serde_json::from_value(result((now().seconds - 86400) * 1000)).unwrap();
    assert!(provider().freeze(table(), vec![], old).is_err());
    for h in ["../other", "?partition=1", "%2f", "https://example.com"] {
        assert!(!api::valid_handle(h));
    }
}

fn project(root: &Path, generation: &str, token: &str) {
    let path = root.join(generation);
    fs::create_dir(&path).unwrap();
    for (key, v) in [
        ("token", token),
        ("accountHost", HOST),
        ("expectedUser", "PROKRUST_READER"),
        ("role", "RETAIL_READER"),
    ] {
        fs::write(path.join(key), v).unwrap();
    }
    let next = root.join("next");
    symlink(generation, &next).unwrap();
    fs::rename(next, root.join("..data")).unwrap();
}

#[tokio::test]
async fn credentials_follow_atomic_rotation_without_changing_account() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    project(path, "first", "first-pat");
    let (value, kind) = auth::authorization(&config(false), path).await.unwrap();
    assert!(value.is_sensitive() && value == "Bearer first-pat");
    assert_eq!(kind, "PROGRAMMATIC_ACCESS_TOKEN");
    project(path, "second", "replacement-pat");
    assert!(auth::authorization(&config(false), path).await.unwrap().0 == "Bearer replacement-pat");
    fs::write(
        path.join("second/accountHost"),
        "other.snowflakecomputing.com",
    )
    .unwrap();
    assert!(auth::authorization(&config(false), path).await.is_err());
    project(path, "third", "injected\r\nheader");
    assert!(auth::authorization(&config(true), path).await.is_err());
}

#[derive(Default)]
struct Count {
    requests: AtomicU64,
    bytes: AtomicU64,
}

impl Meter for Count {
    fn request(&self) -> Result<()> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    fn bytes(&self, n: u64) -> Result<()> {
        self.bytes.fetch_add(n, Ordering::Relaxed);
        Ok(())
    }
    fn seconds_left(&self) -> i64 {
        120
    }
}

fn gzip(input: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(input).unwrap();
    encoder.finish().unwrap()
}

#[tokio::test]
async fn tls_async_retries_renew_credentials_and_replay_exact_statement_on_second_replica() {
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let cert = rcgen::generate_simple_self_signed(vec![HOST.to_owned()]).unwrap();
    let server = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.cert.der().clone()],
            PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()).into(),
        )
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(server));
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    let dir = tempfile::tempdir().unwrap();
    project(dir.path(), "one", "oidc.one");

    let replica = || {
        let mut source = Snowflake::new(config(true), dir.path().to_owned(), &[77; 32]).unwrap();
        source.api.client = reqwest::Client::builder()
            .no_proxy()
            .resolve(HOST, addr)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .add_root_certificate(reqwest::Certificate::from_der(cert.cert.der()).unwrap())
            .build()
            .unwrap();
        source
    };
    let now_ms = now().seconds * 1000;
    let fixture = result(now_ms);
    let serve = async {
        let mut request = String::new();
        for i in 0..7 {
            let (socket, _) = socket.accept().await.unwrap();
            let mut stream = BufReader::new(acceptor.accept(socket).await.unwrap());
            let mut first = String::new();
            stream.read_line(&mut first).await.unwrap();
            let mut headers = std::collections::HashMap::new();
            loop {
                let mut line = String::new();
                assert!(stream.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                if name.eq_ignore_ascii_case("content-type") {
                    assert!(
                        !headers.contains_key("content-type"),
                        "duplicate SQL API Content-Type"
                    );
                }
                headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
            }
            assert_eq!(headers["content-type"], "application/json");
            assert_eq!(headers["host"], HOST);
            assert_eq!(
                headers["authorization"],
                if i < 4 {
                    "Bearer WIF.OIDC.oidc.one"
                } else {
                    "Bearer WIF.OIDC.oidc.two"
                }
            );
            assert_eq!(
                headers["x-snowflake-authorization-token-type"],
                "WORKLOAD_IDENTITY_FEDERATION"
            );
            if i < 3 {
                let mut data = vec![0u8; headers["content-length"].parse().unwrap()];
                stream.read_exact(&mut data).await.unwrap();
                let body: Value = serde_json::from_slice(&data).unwrap();
                assert_eq!(body["role"], "RETAIL_READER");
                assert_eq!(body["database"], "DEMO");
                assert_eq!(body["warehouse"], "READ_WH");
                assert!(first.starts_with("POST /api/v2/statements?async=true&requestId="));
                if i == 0 {
                    assert!(
                        body["statement"]
                            .as_str()
                            .unwrap()
                            .contains("INFORMATION_SCHEMA.TABLES")
                    );
                } else {
                    assert_eq!(
                        body["statement"],
                        r#"SELECT "ID" FROM "DEMO"."RETAIL"."INVOICES""#
                    );
                    if i == 1 {
                        request = first.clone();
                    }
                    if i == 2 {
                        assert_eq!(first, request.replace(" HTTP/", "&retry=true HTTP/"));
                    }
                }
            } else {
                let query = if i == 5 { "?partition=1" } else { "" };
                assert_eq!(
                    first,
                    format!("GET /api/v2/statements/{HANDLE}{query} HTTP/1.1\r\n")
                );
            }
            let (code,encoding,body)=match i{
                0=>(200,"",json!({"statementHandle":HANDLE,"createdOn":now_ms,
                "resultSetMetaData":{"format":"jsonv2","numRows":1,"partitionInfo":[{"rowCount":1,"uncompressedSize":50}],
                    "rowType":vec![json!({"name":"X","type":"text","nullable":false});4]},
                    "data":[["PROKRUST_READER","RETAIL_READER","DEMO","READ_WH"]]}).to_string().into_bytes()),
                1=>(503,"Retry-After: 0\r\n",b"sensitive-error".to_vec()),
                2=>(202,"",json!({"statementHandle":HANDLE,"statementStatusUrl":"https://ignored.invalid/"}).to_string().into_bytes()),
                3|4=>(200,"",fixture.to_string().into_bytes()),
                5=>(200,"Content-Encoding: gzip\r\n",gzip(br#"{"data":[["1002"],["1003"]]}"#)),
                _=>{let mut changed=fixture.clone();changed["data"][0][0]=json!("replaced");(200,"",changed.to_string().into_bytes())}
            };
            let head = format!(
                "HTTP/1.1 {code} Response\r\nConnection: close\r\n{encoding}Content-Length: {}\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
            stream.shutdown().await.unwrap();
        }
    };
    let run = async {
        let meter = Count::default();
        let a = replica();
        let fields = vec!["ID".into()];
        let result = a.query(&table(), &fields, false, &meter).await.unwrap();
        let view = a.freeze(table(), fields, result).unwrap();
        drop(a);
        project(dir.path(), "two", "oidc.two");
        let b = replica();
        let frozen = b.restore(&view).unwrap();
        let mut rows = b.read_rows(&frozen, 0, &meter).await.unwrap();
        rows.extend(b.read_rows(&frozen, 1, &meter).await.unwrap());
        assert_eq!(
            serde_json::to_value(rows).unwrap(),
            json!([["1001"], ["1002"], ["1003"]])
        );
        assert!(b.read_rows(&frozen, 0, &meter).await.is_err());
        assert!(b.read_rows(&frozen, 2, &meter).await.is_err());
        assert_eq!(meter.requests.load(Ordering::Relaxed), 7);
        assert!(meter.bytes.load(Ordering::Relaxed) > 0);
    };
    tokio::time::timeout(Duration::from_secs(12), async {
        tokio::join!(serve, run);
    })
    .await
    .unwrap();
}

/// Exercise JSONv2 decoding and output against the real public files entirely offline.
#[test]
#[ignore = "set PROKRUST_UCI_RETAIL to the pinned datasets/uci-retail/v1 directory"]
fn uci_retail_roundtrip() {
    use arrow::array::{Array, Float64Array, StringArray, TimestampNanosecondArray};
    use arrow::datatypes::DataType as ArrowType;
    use prokrust_connector_sdk::protocol::sha256_hex;

    let path = PathBuf::from(std::env::var_os("PROKRUST_UCI_RETAIL").unwrap());
    let manifest: Value =
        serde_json::from_slice(&fs::read(path.join("manifest.json")).unwrap()).unwrap();
    for (table, expected) in [
        ("customers", 5852),
        ("products", 4619),
        ("invoices", 36594),
        ("invoice_lines", 766079),
    ] {
        let data = fs::read(path.join(format!("{table}.parquet"))).unwrap();
        assert_eq!(sha256_hex(&data), manifest["tables"][table]["sha256"]);
        let batches = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data))
            .unwrap()
            .with_batch_size(8192)
            .build()
            .unwrap();
        let mut count = 0;
        for input in batches {
            let input = input.unwrap();
            let mut row_type = Vec::new();
            let mut rows = vec![vec![]; input.num_rows()];
            for (field, array) in input.schema().fields.iter().zip(input.columns()) {
                let kind = match field.data_type() {
                    ArrowType::Int64 => "fixed",
                    ArrowType::Utf8 => "text",
                    ArrowType::Float64 => "real",
                    ArrowType::Timestamp(_, _) => "timestamp_ltz",
                    _ => panic!("unexpected UCI column type"),
                };
                row_type.push(json!({"name":field.name(),"type":kind,"precision":18,"scale":0,"nullable":field.is_nullable()}));
                for (i, row) in rows.iter_mut().enumerate() {
                    row.push((!array.is_null(i)).then(|| {
                        match kind {
                            "fixed" => array
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .value(i)
                                .to_string(),
                            "text" => array
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap()
                                .value(i)
                                .to_owned(),
                            "real" => array
                                .as_any()
                                .downcast_ref::<Float64Array>()
                                .unwrap()
                                .value(i)
                                .to_string(),
                            _ => {
                                let ns = array
                                    .as_any()
                                    .downcast_ref::<TimestampNanosecondArray>()
                                    .unwrap()
                                    .value(i);
                                format!("{}.{:09}", ns / 1_000_000_000, ns % 1_000_000_000)
                            }
                        }
                    }));
                }
            }
            let cols: Vec<rows::Column> = serde_json::from_value(Value::Array(row_type)).unwrap();
            let batch = rows::batch(&cols, &rows).unwrap();
            let (data, lineage) = rows::logical_pair(&batch, table, count).unwrap();
            let read = |b: Bytes| {
                ParquetRecordBatchReaderBuilder::try_new(b)
                    .unwrap()
                    .with_batch_size(8192)
                    .build()
                    .unwrap()
                    .next()
                    .unwrap()
                    .unwrap()
            };
            let actual = read(data);
            assert_eq!(actual.num_rows(), input.num_rows());
            for (before, after) in input.columns().iter().zip(actual.columns()) {
                let normalized = arrow::compute::cast(after, before.data_type()).unwrap();
                assert_eq!(before.as_ref(), normalized.as_ref());
            }
            let lineage = read(lineage);
            let ids = lineage
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            assert_eq!(ids.len(), input.num_rows());
            assert!(
                ids.values()
                    .iter()
                    .copied()
                    .eq(count..count + input.num_rows() as u64)
            );
            count += input.num_rows() as u64;
        }
        assert_eq!(count, expected);
        println!("verified {table} values and lineage for {count} rows");
    }
}
