//! The record format and the CRC that frames it on disk.
//!
//! One record is one admitted batch. Layout (version 1), all integers little-endian:
//!
//! ```text
//! version     u8                    1
//! samples     u32
//! per sample:
//!   seconds   i64                   Unix seconds of the timestamp
//!   nanos     u32                   nanoseconds within that second
//!   measures  u16, then per measure: tag u8 (1 = i64, 2 = u64, 3 = f64) and 8 bytes
//!   dims      u16, then per dimension: length u32 and that many UTF-8 bytes
//! ```
//!
//! Decoding never trusts a length it has not checked, so damaged input produces an error rather
//! than a panic or a huge allocation.

use accreta::measures::MeasureValue;
use chrono::DateTime;

use super::PersistenceError;
use crate::batch::{Batch, Observation};

pub(crate) const RECORD_VERSION: u8 = 1;

/// The smallest a sample can be: timestamp (12), two counts (4).
const MIN_SAMPLE_BYTES: usize = 16;

fn corrupt(what: &str) -> PersistenceError {
    PersistenceError::Corrupt(what.to_owned())
}

/// Encode `samples` as one record into `out`, replacing its contents.
pub(crate) fn encode_record(
    samples: &[Observation],
    out: &mut Vec<u8>,
) -> Result<(), PersistenceError> {
    out.clear();
    out.push(RECORD_VERSION);
    let count = u32::try_from(samples.len())
        .map_err(|_| PersistenceError::Other("too many samples in one record".into()))?;
    out.extend_from_slice(&count.to_le_bytes());
    for o in samples {
        out.extend_from_slice(&o.timestamp.timestamp().to_le_bytes());
        out.extend_from_slice(&o.timestamp.timestamp_subsec_nanos().to_le_bytes());
        let measures = u16::try_from(o.measures.len())
            .map_err(|_| PersistenceError::Other("too many measures in one sample".into()))?;
        out.extend_from_slice(&measures.to_le_bytes());
        for m in &o.measures {
            match *m {
                MeasureValue::I64(v) => {
                    out.push(1);
                    out.extend_from_slice(&v.to_le_bytes());
                }
                MeasureValue::U64(v) => {
                    out.push(2);
                    out.extend_from_slice(&v.to_le_bytes());
                }
                MeasureValue::F64(v) => {
                    out.push(3);
                    out.extend_from_slice(&v.to_bits().to_le_bytes());
                }
            }
        }
        let dims = u16::try_from(o.dimensions.len())
            .map_err(|_| PersistenceError::Other("too many dimensions in one sample".into()))?;
        out.extend_from_slice(&dims.to_le_bytes());
        for d in &o.dimensions {
            let len = u32::try_from(d.len())
                .map_err(|_| PersistenceError::Other("dimension value too long".into()))?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(d.as_bytes());
        }
    }
    Ok(())
}

struct Reader<'a> {
    rest: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], PersistenceError> {
        if self.rest.len() < n {
            return Err(corrupt("record is truncated"));
        }
        let (head, tail) = self.rest.split_at(n);
        self.rest = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], PersistenceError> {
        let mut out = [0u8; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, PersistenceError> {
        Ok(self.array::<1>()?[0])
    }

    fn u16(&mut self) -> Result<u16, PersistenceError> {
        Ok(u16::from_le_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32, PersistenceError> {
        Ok(u32::from_le_bytes(self.array()?))
    }
}

/// Decode one record.
pub(crate) fn decode_record(bytes: &[u8]) -> Result<Batch, PersistenceError> {
    let mut r = Reader { rest: bytes };
    let version = r.u8()?;
    if version != RECORD_VERSION {
        return Err(PersistenceError::UnsupportedFormat(u16::from(version)));
    }
    let count = r.u32()? as usize;
    if count > r.rest.len() / MIN_SAMPLE_BYTES {
        return Err(corrupt("sample count does not fit the record"));
    }
    let mut samples = Vec::with_capacity(count);
    for _ in 0..count {
        let seconds = i64::from_le_bytes(r.array()?);
        let nanos = r.u32()?;
        let timestamp =
            DateTime::from_timestamp(seconds, nanos).ok_or_else(|| corrupt("invalid timestamp"))?;
        let measure_count = usize::from(r.u16()?);
        let mut measures = Vec::with_capacity(measure_count.min(r.rest.len() / 9));
        for _ in 0..measure_count {
            let tag = r.u8()?;
            let raw = r.array::<8>()?;
            measures.push(match tag {
                1 => MeasureValue::I64(i64::from_le_bytes(raw)),
                2 => MeasureValue::U64(u64::from_le_bytes(raw)),
                3 => MeasureValue::F64(f64::from_bits(u64::from_le_bytes(raw))),
                _ => return Err(corrupt("unknown measure type")),
            });
        }
        let dimension_count = usize::from(r.u16()?);
        let mut dimensions = Vec::with_capacity(dimension_count.min(r.rest.len() / 4));
        for _ in 0..dimension_count {
            let len = r.u32()? as usize;
            let raw = r.take(len)?;
            let value = std::str::from_utf8(raw).map_err(|_| corrupt("dimension is not UTF-8"))?;
            dimensions.push(value.to_owned());
        }
        samples.push(Observation {
            timestamp,
            measures,
            dimensions,
        });
    }
    if !r.rest.is_empty() {
        return Err(corrupt("bytes left over after the last sample"));
    }
    Ok(Batch { samples })
}

const fn crc_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 == 1 {
                0xEDB8_8320 ^ (c >> 1)
            } else {
                c >> 1
            };
            k += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
}

static CRC_TABLE: [u32; 256] = crc_table();

/// CRC-32 (IEEE 802.3, the one used by zip and PNG).
pub(crate) fn crc32(bytes: &[u8]) -> u32 {
    let mut c = 0xFFFF_FFFFu32;
    for &b in bytes {
        c = CRC_TABLE[((c ^ u32::from(b)) & 0xFF) as usize] ^ (c >> 8);
    }
    !c
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};

    fn sample(i: i64) -> Observation {
        let ts = Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap()
            + chrono::Duration::nanoseconds(i * 1_234_567);
        Observation::new(
            ts,
            [
                MeasureValue::F64(i as f64 / 3.0),
                MeasureValue::I64(-i),
                MeasureValue::U64(i as u64),
            ],
            [format!("host-{i}"), "région-é".to_string()],
        )
    }

    #[test]
    fn crc32_matches_the_standard_check_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn a_record_round_trips() {
        let samples: Vec<_> = (0..50).map(sample).collect();
        let mut buf = Vec::new();
        encode_record(&samples, &mut buf).unwrap();
        let back = decode_record(&buf).unwrap();
        assert_eq!(back.samples, samples);
    }

    #[test]
    fn special_floats_survive() {
        let t = Utc.with_ymd_and_hms(2026, 3, 15, 10, 0, 0).unwrap();
        let samples = vec![Observation::new(
            t,
            [f64::INFINITY, f64::NEG_INFINITY, -0.0],
            ["a"],
        )];
        let mut buf = Vec::new();
        encode_record(&samples, &mut buf).unwrap();
        let back = decode_record(&buf).unwrap();
        assert_eq!(back.samples, samples);
        assert!(back.samples[0].measures[2] == MeasureValue::F64(-0.0));
    }

    #[test]
    fn an_empty_record_round_trips() {
        let mut buf = Vec::new();
        encode_record(&[], &mut buf).unwrap();
        assert!(decode_record(&buf).unwrap().is_empty());
    }

    #[test]
    fn damaged_input_is_an_error_and_never_a_panic() {
        let samples: Vec<_> = (0..5).map(sample).collect();
        let mut buf = Vec::new();
        encode_record(&samples, &mut buf).unwrap();

        // Every truncation fails cleanly.
        for cut in 0..buf.len() {
            assert!(decode_record(&buf[..cut]).is_err(), "cut at {cut}");
        }
        // Flipping any single byte either fails or decodes to something; it must not panic.
        for i in 0..buf.len() {
            let mut damaged = buf.clone();
            damaged[i] ^= 0xFF;
            let _ = decode_record(&damaged);
        }
        // A huge claimed count is rejected without allocating for it.
        let mut huge = vec![RECORD_VERSION];
        huge.extend_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_record(&huge).is_err());
        // Another version is reported as such.
        assert!(matches!(
            decode_record(&[9, 0, 0, 0, 0]),
            Err(PersistenceError::UnsupportedFormat(9))
        ));
    }
}
