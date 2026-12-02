//! Minimal bounded collector inspects the actual protobuf request and wire headers.
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

pub(crate) struct Collector {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    requests: Arc<Mutex<Vec<ExportTraceServiceRequest>>>,
    worker: Option<JoinHandle<()>>,
}
impl Collector {
    pub(crate) fn start(mode: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let capture = requests.clone();
        let mode = mode.to_owned();
        let worker = std::thread::spawn(move || {
            while !stopped.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((socket, _)) => accept(socket, &mode, &capture),
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(2))
                    }
                    Err(error) => panic!("collector accept failed: {error}"),
                }
            }
        });
        Self {
            address,
            stop,
            requests,
            worker: Some(worker),
        }
    }
    pub(crate) fn endpoint(&self) -> String {
        format!("http://{}/v1/traces", self.address)
    }
    pub(crate) fn finish(mut self) -> Vec<ExportTraceServiceRequest> {
        self.stop.store(true, Ordering::Release);
        self.worker.take().unwrap().join().unwrap();
        self.requests.lock().unwrap().clone()
    }
}
impl Drop for Collector {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            worker.join().unwrap();
        }
    }
}
fn accept(mut socket: TcpStream, mode: &str, requests: &Mutex<Vec<ExportTraceServiceRequest>>) {
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    socket
        .set_write_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let mut reader = BufReader::new(&mut socket);
    let mut headers = String::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap() == 0 {
            return;
        }
        if line == "\r\n" {
            break;
        }
        headers.push_str(&line);
        assert!(headers.len() < 16384);
    }
    let headers = headers.to_ascii_lowercase();
    assert!(headers.starts_with("post /v1/traces http/1.1"));
    assert!(headers.contains("authorization: bearer explicit-secret"));
    assert!(!headers.contains("environment-secret"));
    assert!(!headers.contains("x-leaked"));
    let length: usize = headers
        .lines()
        .find_map(|v| v.strip_prefix("content-length: "))
        .unwrap()
        .parse()
        .unwrap();
    assert!(length < 8 * 1024 * 1024);
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    drop(reader);
    let message = ExportTraceServiceRequest::decode(body.as_slice()).unwrap();
    let count: usize = message
        .resource_spans
        .iter()
        .flat_map(|r| &r.scope_spans)
        .map(|s| s.spans.len())
        .sum();
    assert!(count <= 16);
    requests.lock().unwrap().push(message);
    if mode == "stall" {
        std::thread::sleep(Duration::from_millis(500));
        return;
    }
    let location = format!(
        "Location: http://{}/forbidden\r\n",
        socket.local_addr().unwrap()
    );
    let (status, body, extra) = match mode {
        "gzip-ack" => (
            "200 OK",
            vec![
                31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            ],
            "Content-Encoding: gzip\r\n",
        ),
        "reject" => ("503 Service Unavailable", Vec::new(), ""),
        "redirect" => ("302 Found", Vec::new(), location.as_str()),
        "partial" => ("200 OK", vec![10, 2, 8, 1], ""),
        "oversize" => ("200 OK", vec![0; 65537], ""),
        _ => ("200 OK", Vec::new(), ""),
    };
    let _ = socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nContent-Type: application/x-protobuf\r\nConnection: close\r\n{extra}\r\n", body.len()).as_bytes());
    let _ = socket.write_all(&body);
}
