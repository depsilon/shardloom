//! Length-framed equality is shared by resident selection and explicit spill.
//! A complete short key can probe by reference. A truncated prefix never
//! participates in comparison, even when every byte in it is identical.

use super::{
    Budgeted, DType, FloatPolicy, LiveMemoryPool, NativeBatch, Result, ScalarValue, Value,
    borrowed, copy_text, failed, native_payload, vortex_error,
};

/// Reuse one bounded buffer per active batch. If the key outgrows it, keep
/// measuring so the exact allocation can be charged before a second write.
pub(in super::super) struct KeyBuffer {
    bytes: [u8; 128],
    len: usize,
}

impl Default for KeyBuffer {
    fn default() -> Self {
        Self {
            bytes: [0; 128],
            len: 0,
        }
    }
}

impl std::fmt::Write for KeyBuffer {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        let start = self.len;
        self.len = self.len.checked_add(value.len()).ok_or(std::fmt::Error)?;
        if let Some(bytes) = self.bytes.get_mut(start..self.len) {
            bytes.copy_from_slice(value.as_bytes());
        }
        Ok(())
    }
}

pub(in super::super) enum ExactKey<'a> {
    Inline(&'a str),
    Owned(Budgeted<String>),
}

impl ExactKey<'_> {
    pub(in super::super) fn value(&self) -> &str {
        match self {
            Self::Inline(value) => value,
            Self::Owned(value) => value.value(),
        }
    }

    pub(in super::super) fn into_owned(self, memory: &LiveMemoryPool) -> Result<Budgeted<String>> {
        match self {
            Self::Owned(key) => Ok(key),
            Self::Inline(value) => {
                let mut lease = memory.reserve(0)?;
                let text = copy_text(value, &mut lease)?;
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|counts| {
                    counts.unary_key_copies += 1;
                });
                Ok(Budgeted::new(text, lease))
            }
        }
    }
}

impl NativeBatch {
    pub(in super::super) fn key<'a>(
        &mut self,
        columns: &[usize],
        row: usize,
        buffer: &'a mut KeyBuffer,
    ) -> Result<ExactKey<'a>> {
        buffer.len = 0;
        self.write_key(columns, row, buffer)?;
        if let Some(bytes) = buffer.bytes.get(..buffer.len) {
            return Ok(ExactKey::Inline(
                std::str::from_utf8(bytes).map_err(vortex_error)?,
            ));
        }
        let lease = self
            .memory
            .reserve(u64::try_from(buffer.len).map_err(vortex_error)?)?;
        let mut key = String::new();
        key.try_reserve_exact(buffer.len).map_err(vortex_error)?;
        if key.capacity() > buffer.len {
            return Err(failed("exact key exceeded reserved capacity"));
        }
        self.write_key(columns, row, &mut key)?;
        if key.len() != buffer.len {
            return Err(failed("native key changed during construction"));
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.unary_key_copies += 1;
        });
        Ok(ExactKey::Owned(Budgeted::new(key, lease)))
    }

    fn write_key(
        &mut self,
        columns: &[usize],
        row: usize,
        output: &mut impl std::fmt::Write,
    ) -> Result<()> {
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.unary_key_writes += 1;
        });
        for &column in columns {
            if native_payload::is_nested(self.column(column)?.dtype()) {
                let cancellation = self.cancellation.clone();
                let key = self.nested_key(column)?;
                let mut count = ByteCount::default();
                key.value()
                    .write_exact_key(row, &mut count, &cancellation)?;
                write!(output, "|{}:", count.0).map_err(vortex_error)?;
                key.value().write_exact_key(row, output, &cancellation)?;
                continue;
            }
            let value = self.value(column, row)?;
            let mut count = ByteCount::default();
            let dtype = self.columns[column].dtype();
            let value = if let Value::Float(value) = value {
                if self.float_policy == FloatPolicy::Extended {
                    Value::Float(f64::from_bits(
                        shardloom_core::float_policy::float_key_bits(value),
                    ))
                } else {
                    Value::Float(value)
                }
            } else {
                value
            };
            write_value_key(&mut count, &value, dtype).map_err(vortex_error)?;
            write!(output, "|{}:", count.0).map_err(vortex_error)?;
            write_value_key(output, &value, dtype).map_err(vortex_error)?;
        }
        Ok(())
    }
}

pub(in super::super) fn scalar_key(value: &ScalarValue) -> Result<String> {
    let mut count = ByteCount::default();
    write_scalar_key(&mut count, value)?;
    let mut key = String::new();
    key.try_reserve_exact(count.0).map_err(vortex_error)?;
    if key.capacity() > count.0 {
        return Err(failed("pivot key exceeded reserved capacity"));
    }
    write_scalar_key(&mut key, value)?;
    Ok(key)
}

fn write_scalar_key(output: &mut impl std::fmt::Write, value: &ScalarValue) -> Result<()> {
    match value {
        ScalarValue::Date32(value) => write!(output, "d32:{value}"),
        ScalarValue::TimestampMicros(value) => write!(output, "tsus:{value}"),
        ScalarValue::Temporal(value) => write!(
            output,
            "temporal:{}:{}:{}",
            value.dtype().as_str().len(),
            value.dtype().as_str(),
            value.value()
        ),
        _ => write_value_key(output, &borrowed(value)?, &DType::Null),
    }
    .map_err(vortex_error)
}

#[derive(Default)]
pub(in super::super) struct ByteCount(pub(in super::super) usize);

impl std::fmt::Write for ByteCount {
    fn write_str(&mut self, value: &str) -> std::fmt::Result {
        self.0 = self.0.checked_add(value.len()).ok_or(std::fmt::Error)?;
        Ok(())
    }
}

// Identical type tags, length framing and floating bit identity to the existing
// exact row-key contract. Hash equality alone never establishes key equality.
fn write_value_key(
    output: &mut impl std::fmt::Write,
    value: &Value<'_>,
    dtype: &DType,
) -> std::fmt::Result {
    match value {
        Value::Null => output.write_str("n:null"),
        Value::Uuid(value) => write!(output, "uuid:{:032x}", u128::from_be_bytes(*value)),
        Value::Bool(value) => write!(output, "b:{value}"),
        Value::Int(value) if matches!(dtype, DType::Extension(_)) => {
            crate::native_temporal::write_key(output, dtype, *value)
        }
        Value::Int(value) => write!(output, "i:{value}"),
        Value::UInt(value) => write!(output, "u:{value}"),
        Value::Float(value) => write!(output, "f:{:016x}", value.to_bits()),
        Value::Text(value) => write!(output, "s:{}:{value}", value.len()),
        Value::SharedText(value) => write!(output, "s:{}:{}", value.as_str().len(), value.as_str()),
        Value::Binary(value) => write_binary_key(output, value),
        Value::SharedBinary(value) => write_binary_key(output, value),
        Value::Decimal(value, dtype) => write!(
            output,
            "dec:{}:{}:{value}",
            dtype.precision(),
            dtype.scale()
        ),
    }
}

fn write_binary_key(output: &mut impl std::fmt::Write, value: &[u8]) -> std::fmt::Result {
    write!(output, "bin:{}:", value.len())?;
    for byte in value {
        write!(output, "{byte:02x}")?;
    }
    Ok(())
}
