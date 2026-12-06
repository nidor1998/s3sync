//! A minimal S3 endpoint on localhost for unit tests.
//!
//! It records every request and answers with the response chosen by a responder, so the
//! requests that s3sync sends, and its handling of the responses, can be checked without AWS.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task;
use tokio::task::JoinHandle;

// One request received by the fake S3 endpoint.
#[derive(Debug, Clone)]
pub(crate) struct RecordedRequest {
    pub(crate) method: String,
    pub(crate) target: String,
    pub(crate) headers: HashMap<String, String>,
}

impl RecordedRequest {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(|value| value.as_str())
    }
}

// One response sent by the fake S3 endpoint.
pub(crate) struct FakeResponse {
    pub(crate) status: u16,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
}

impl FakeResponse {
    pub(crate) fn xml(status: u16, body: &str) -> Self {
        Self {
            status,
            headers: vec![("Content-Type".to_string(), "application/xml".to_string())],
            body: body.as_bytes().to_vec(),
        }
    }

    pub(crate) fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }
}

type Responder = Arc<dyn Fn(&RecordedRequest) -> FakeResponse + Send + Sync>;

pub(crate) struct FakeS3 {
    pub(crate) endpoint_url: String,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    accept_task: JoinHandle<()>,
}

impl FakeS3 {
    // Answers with the status and the XML body chosen by `respond`.
    pub(crate) async fn start(respond: fn(&RecordedRequest) -> (u16, &'static str)) -> Self {
        Self::start_with(move |request| {
            let (status, body) = respond(request);
            FakeResponse::xml(status, body)
        })
        .await
    }

    pub(crate) async fn start_with<F>(respond: F) -> Self
    where
        F: Fn(&RecordedRequest) -> FakeResponse + Send + Sync + 'static,
    {
        let respond: Responder = Arc::new(respond);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint_url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));

        let recorded_requests = requests.clone();
        let accept_task = task::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let recorded_requests = recorded_requests.clone();
                let respond = respond.clone();
                task::spawn(async move {
                    Self::serve(stream, recorded_requests, respond).await;
                });
            }
        });

        Self {
            endpoint_url,
            requests,
            accept_task,
        }
    }

    // Serves one request per connection.
    async fn serve(
        mut stream: tokio::net::TcpStream,
        recorded_requests: Arc<Mutex<Vec<RecordedRequest>>>,
        respond: Responder,
    ) {
        let mut received = Vec::new();
        let mut buffer = vec![0u8; 64 * 1024];
        let header_end = loop {
            if let Some(position) = received.windows(4).position(|window| window == b"\r\n\r\n") {
                break position + 4;
            }
            let read_size = stream.read(&mut buffer).await.unwrap_or(0);
            if read_size == 0 {
                return;
            }
            received.extend_from_slice(&buffer[..read_size]);
        };

        let header_text = String::from_utf8_lossy(&received[..header_end]).to_string();
        let mut lines = header_text.split("\r\n");
        let mut request_line = lines.next().unwrap().split(' ');
        let request = RecordedRequest {
            method: request_line.next().unwrap().to_string(),
            target: request_line.next().unwrap().to_string(),
            headers: lines
                .filter_map(|line| line.split_once(':'))
                .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_string()))
                .collect(),
        };

        // The body is read to the end, so that the response is not lost by closing a
        // connection with unread data.
        let content_length: usize = request
            .header("content-length")
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        let mut body_size = received.len() - header_end;
        while body_size < content_length {
            let read_size = stream.read(&mut buffer).await.unwrap_or(0);
            if read_size == 0 {
                break;
            }
            body_size += read_size;
        }

        let response = respond(&request);
        recorded_requests.lock().unwrap().push(request);

        let mut head = format!("HTTP/1.1 {} Fake\r\n", response.status);
        for (name, value) in &response.headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        // A Content-Length of the responder is sent as it is, so that a body shorter than the
        // Content-Length (a connection closed in the middle of the body) can be sent.
        if !response
            .headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        {
            head.push_str(&format!("Content-Length: {}\r\n", response.body.len()));
        }
        head.push_str("Connection: close\r\n\r\n");
        let _ = stream.write_all(head.as_bytes()).await;
        let _ = stream.write_all(&response.body).await;
        let _ = stream.shutdown().await;
    }

    pub(crate) fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for FakeS3 {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}
