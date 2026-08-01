use std::{io::Error, marker::Send, thread};

use crossbeam_channel::{Receiver, bounded};
use futures::StreamExt;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::time::{self, Duration, MissedTickBehavior};
use tokio_util::{
    codec::{FramedRead, LinesCodec},
    io::StreamReader,
};
use url::Url;
use uuid::Uuid;

use crate::config::HttpSourceConfig;

use super::super::error::to_io_err;

pub enum ClientType {
    HttpPolling,
    HttpStreaming,
    WebSocket,
    ParquetFile,
}

pub trait Client {
    fn new(client_config: HttpSourceConfig) -> Self;

    fn run<T: DeserializeOwned + Send + 'static>(&self, cap: usize) -> Receiver<T>;
}

pub struct HttpPollingClient {
    client_config: HttpSourceConfig,
}

impl Client for HttpPollingClient {
    fn new(client_config: HttpSourceConfig) -> Self {
        Self { client_config }
    }

    fn run<T: DeserializeOwned + Send + 'static>(&self, cap: usize) -> Receiver<T> {
        let (tx, rx) = bounded(cap);

        let url_string = self.client_config.url.clone();
        let params = [("speed", self.client_config.speed)];
        let poll_freq = self.client_config.poll_frequency;
        println!(
            "[HttpPollingClient] Connecting to {} (speed={}, poll_freq={}Hz)",
            url_string, params[0].1, poll_freq
        );

        thread::spawn(move || -> Result<(), Error> {
            let rt = tokio::runtime::Runtime::new().unwrap();
            let future = async {
                let client = reqwest::Client::new();
                let mut url = Url::parse(&url_string).map_err(to_io_err)?;

                let response = client
                    .post(url.clone())
                    .query(&params)
                    .send()
                    .await
                    .map_err(to_io_err)?;
                if !response.status().is_success() {
                    return Err(Error::other("Failed to initialize polling session."));
                }

                #[derive(Deserialize, Serialize)]
                struct SessionSetup {
                    session_id: Uuid,
                    current_time: f64,
                }

                let session_id = response
                    .json::<SessionSetup>()
                    .await
                    .map_err(to_io_err)?
                    .session_id;

                url.path_segments_mut()
                    .map_err(|_| Error::other("URL cannot be a base"))?
                    .pop_if_empty()
                    .extend(&[session_id.to_string(), "poll".to_string()]);

                let mut interval = time::interval(Duration::from_secs_f32(1. / poll_freq));
                interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

                loop {
                    interval.tick().await;

                    let response = client.get(url.clone()).send().await.map_err(to_io_err)?;

                    if !response.status().is_success() {
                        return Err(Error::other("Failed to poll data."));
                    }

                    let value = response.json::<T>().await.map_err(to_io_err)?;
                    if tx.send(value).is_err() {
                        eprintln!("[HttpPollingClient] Channel closed, stopping ingest loop");
                        break;
                    }
                }

                Ok::<(), Error>(())
            };
            rt.block_on(future)
        });

        rx
    }
}

pub struct HttpStreamingClient {
    client_config: HttpSourceConfig,
}

impl Client for HttpStreamingClient {
    fn new(client_config: HttpSourceConfig) -> Self {
        Self { client_config }
    }

    fn run<T: DeserializeOwned + Send + 'static>(&self, cap: usize) -> Receiver<T> {
        let (tx, rx) = bounded(cap);

        let url = self.client_config.url.clone();
        let params = [
            ("speed", self.client_config.speed),
            ("frequency", self.client_config.poll_frequency),
        ];
        println!(
            "[HttpStreamingClient] Connecting to {} (speed={}, frequency={}Hz)",
            url, params[0].1, params[1].1
        );

        thread::spawn(move || -> Result<(), Error> {
            let rt = tokio::runtime::Runtime::new().unwrap();
            let future = async {
                let client = reqwest::Client::new();

                let response = client
                    .get(url)
                    .query(&params)
                    .send()
                    .await
                    .map_err(to_io_err)?;
                let reader =
                    StreamReader::new(response.bytes_stream().map(|r| r.map_err(to_io_err)));
                let mut lines = FramedRead::new(reader, LinesCodec::new());

                while let Some(line_res) = lines.next().await {
                    match line_res {
                        Ok(line) => {
                            let value: T = serde_json::from_str(&line)?;
                            if tx.send(value).is_err() {
                                eprintln!(
                                    "[HttpStreamingClient] Channel closed, stopping ingest loop"
                                );
                                break;
                            }
                        }
                        Err(e) => eprintln!("[HttpStreamingClient] Stream read error: {}", e),
                    }
                }

                Ok::<(), Error>(())
            };
            rt.block_on(future)
        });

        rx
    }
}
