//! Poll completed `S3` operations, capture response headers, and resolve callers.

use bytes::Bytes;
use longshore::io::Io;
use longshore::store::erase::Failures;
use longshore::store::list::unescape;
use longshore::store::multipart::Part;
use longshore::store::s3::{Fatal, Outcome, Said};

use super::driver::{Driver, InFlightKind};
use super::{CompleteResponse, EraseFailure, ExactResponse, ResponseHeaders, WorkerError};

impl Driver {
    pub(super) fn collect_done<IO: Io>(&mut self, io: &mut IO) -> bool {
        let mut collected = false;
        while let Some(done) = self.s3.poll() {
            collected = true;
            let said = self.s3.said();
            let headers = capture_headers(self.s3.said_head());
            let Some(flight) = self.in_flight.remove(&done.token()) else {
                continue;
            };
            self.finish_flight(io, flight.kind, done.outcome(), said, headers);
            self.free_bufs.extend(flight.bufs);
        }
        collected
    }

    fn finish_flight<IO: Io>(
        &self,
        io: &mut IO,
        kind: InFlightKind,
        outcome: Outcome,
        said: Said,
        headers: ResponseHeaders,
    ) {
        match kind {
            InFlightKind::Put { reply } | InFlightKind::Head { reply } => {
                let result = match outcome {
                    Outcome::Report(report) => Ok(ExactResponse {
                        report,
                        headers,
                        body: Bytes::new(),
                    }),
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::Get { buf, reply } => {
                let result = match outcome {
                    Outcome::Report(report) => {
                        let body = match report.end() {
                            longshore::store::report::End::Answered(answer)
                                if matches!(answer.status(), 200 | 206) =>
                            {
                                let len = answer.body_len() as usize;
                                Bytes::copy_from_slice(&io.buf(buf)[..len])
                            }
                            _ => Bytes::new(),
                        };
                        Ok(ExactResponse {
                            report,
                            headers,
                            body,
                        })
                    }
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 GET outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::List { buf, reply } => {
                let result = match outcome {
                    Outcome::Listed { len } => {
                        Ok(Bytes::copy_from_slice(&io.buf(buf)[..len as usize]))
                    }
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 LIST outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::EraseMany {
                response_buf,
                reply,
            } => {
                let result = match outcome {
                    Outcome::ErasedMany { len } => {
                        parse_erase_failures(&io.buf(response_buf)[..len as usize])
                    }
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 batch DELETE outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::Copy { reply } => {
                let result = match outcome {
                    Outcome::Copied => Ok(true),
                    Outcome::NotFound => Ok(false),
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 COPY outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::MultipartBegin { reply } => {
                let result = match outcome {
                    Outcome::Begun { upload } => Ok(upload),
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 multipart begin outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::MultipartPart { number, reply } => {
                let result = match outcome {
                    Outcome::PartStored { tag, checksum } => Ok(Part::new(
                        number,
                        tag,
                        checksum.map(longshore::checksum::crc64_header_value),
                    )),
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 multipart part outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::MultipartComplete { reply } => {
                let result = match outcome {
                    Outcome::Stored => {
                        let etag = said
                            .etag()
                            .and_then(|tag| {
                                std::str::from_utf8(tag.as_bytes()).ok().map(str::to_owned)
                            })
                            .or_else(|| headers.get("etag").map(str::to_owned));
                        let version = headers.get("x-amz-version-id").map(str::to_owned);
                        Ok(CompleteResponse { etag, version })
                    }
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 multipart complete outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
            InFlightKind::MultipartAbort { reply } => {
                let result = match outcome {
                    Outcome::Aborted => Ok(()),
                    Outcome::Fatal(fatal) => Err(fatal_error(fatal, said)),
                    other => Err(WorkerError::Malformed(format!(
                        "unexpected S3 multipart abort outcome: {other:?}"
                    ))),
                };
                let _ = reply.send(result);
            }
        }
    }

    pub(super) fn fail_all(&mut self) {
        while let Some(cmd) = self.pending.pop_front() {
            cmd.fail(WorkerError::Closed);
        }
        for (_, flight) in self.in_flight.drain() {
            match flight.kind {
                InFlightKind::Put { reply } | InFlightKind::Head { reply } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::Get { reply, .. } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::List { reply, .. } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::EraseMany { reply, .. } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::Copy { reply } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::MultipartBegin { reply } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::MultipartPart { reply, .. } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::MultipartComplete { reply } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
                InFlightKind::MultipartAbort { reply } => {
                    let _ = reply.send(Err(WorkerError::Closed));
                }
            }
        }
    }
}

fn fatal_error(fatal: Fatal, said: Said) -> WorkerError {
    match fatal {
        Fatal::Status(status) => WorkerError::Status {
            status,
            code: said
                .code()
                .and_then(|code| std::str::from_utf8(code.as_bytes()).ok().map(str::to_owned)),
        },
        other => WorkerError::Fatal(other),
    }
}

fn capture_headers(head: longshore::store::s3::SaidHead<'_>) -> ResponseHeaders {
    let mut pairs = Vec::new();
    for (name, value) in head.headers() {
        let Ok(name) = std::str::from_utf8(name) else {
            continue;
        };
        let Ok(value) = std::str::from_utf8(value) else {
            continue;
        };
        pairs.push((name.to_ascii_lowercase(), value.to_owned()));
    }
    ResponseHeaders { pairs }
}

fn parse_erase_failures(xml: &[u8]) -> Result<Vec<EraseFailure>, WorkerError> {
    let parsed = Failures::parse(xml)
        .map_err(|err| WorkerError::Malformed(format!("invalid batch delete XML: {err:?}")))?;
    let mut out = Vec::new();
    for item in parsed {
        let failure = item.map_err(|err| {
            WorkerError::Malformed(format!("invalid batch delete entry: {err:?}"))
        })?;
        let mut decoded = vec![0u8; failure.key_raw().len()];
        let n = unescape(failure.key_raw(), &mut decoded)
            .ok_or_else(|| WorkerError::Malformed("cannot unescape batch delete key".to_owned()))?;
        let key = String::from_utf8(decoded[..n].to_vec()).map_err(|_| {
            WorkerError::Malformed("batch delete key is not valid UTF-8".to_owned())
        })?;
        let code = String::from_utf8_lossy(failure.code()).into_owned();
        out.push(EraseFailure { key, code });
    }
    Ok(out)
}
