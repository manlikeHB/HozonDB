use std::io::{self, Error, ErrorKind};

use crate::constants::INVALID_TRANSACTION_ID;

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Integer(i32),
    Text(String),
    Boolean(bool),
    Null,
}

#[derive(Debug)]
pub struct Row {
    values: Vec<Value>,
    xmin: u64,         // id of the Txn that created this version
    xmax: Option<u64>, // id of the Txn that superseded it
}

impl Row {
    pub fn new(values: Vec<Value>, xmin: u64) -> Self {
        Row {
            values,
            xmin,
            xmax: None,
        }
    }

    pub fn values(&self) -> &Vec<Value> {
        &self.values
    }

    // Get a specific column value by index
    pub fn get_value(&self, index: usize) -> Option<&Value> {
        self.values.get(index)
    }

    pub fn xmin(&self) -> u64 {
        self.xmin
    }

    pub fn xmax(&self) -> Option<u64> {
        self.xmax
    }

    pub fn set_xmax(&mut self, xmax: u64) {
        self.xmax = Some(xmax);
    }

    fn xmin_to_bytes(&self) -> [u8; 8] {
        self.xmin.to_le_bytes()
    }

    fn xmax_to_bytes(&self) -> [u8; 8] {
        if let Some(v) = self.xmax {
            v.to_le_bytes()
        } else {
            INVALID_TRANSACTION_ID.to_le_bytes()
        }
    }

    pub fn to_bytes_from_values(values: &[Value]) -> Vec<u8> {
        let mut bytes = Vec::new();

        for value in values.iter() {
            match value {
                Value::Integer(val) => {
                    bytes.push(1);
                    bytes.extend_from_slice(&val.to_le_bytes());
                }
                Value::Text(text) => {
                    bytes.push(2);
                    let text_bytes = text.as_bytes();
                    bytes.extend_from_slice(&(text_bytes.len() as u32).to_le_bytes());
                    bytes.extend_from_slice(text_bytes);
                }
                Value::Boolean(bool) => {
                    bytes.push(3);
                    bytes.push(if *bool { 1 } else { 0 });
                }
                Value::Null => {
                    bytes.push(4);
                }
            }
        }

        bytes
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut row_bytes = Vec::new();
        row_bytes.extend_from_slice(&Self::to_bytes_from_values(&self.values));
        row_bytes.extend_from_slice(&Self::xmin_to_bytes(&self));
        row_bytes.extend_from_slice(&Self::xmax_to_bytes(&self));
        row_bytes
    }

    pub fn from_bytes(bytes: &[u8]) -> io::Result<(Self, usize)> {
        let mut values = Vec::new();
        let mut offset = 0;

        // check that bytes is at least up to 16
        // an empty row with no values still needs 16 bytes for xmin and xmax
        if bytes.len() < 16 {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "Not enough bytes for a row",
            ));
        }

        // Read all Values
        while offset < bytes.len() - 16 {
            let value_type = bytes[offset];
            offset += 1;

            match value_type {
                1 => {
                    if bytes.len() < offset + 4 {
                        return Err(Error::new(
                            ErrorKind::InvalidData,
                            "Not enough bytes for Integer",
                        ));
                    }

                    let int_val = i32::from_le_bytes([
                        bytes[offset],
                        bytes[offset + 1],
                        bytes[offset + 2],
                        bytes[offset + 3],
                    ]);
                    values.push(Value::Integer(int_val));
                    offset += 4;
                }
                2 => {
                    if bytes.len() < offset + 4 {
                        return Err(Error::new(
                            ErrorKind::InvalidData,
                            "Not enough bytes for Text length",
                        ));
                    }

                    let text_len = u32::from_le_bytes([
                        bytes[offset],
                        bytes[offset + 1],
                        bytes[offset + 2],
                        bytes[offset + 3],
                    ]) as usize;
                    offset += 4;

                    if bytes.len() < offset + text_len {
                        return Err(Error::new(
                            ErrorKind::InvalidData,
                            "Not enough bytes for Text",
                        ));
                    }

                    let text = String::from_utf8(bytes[offset..offset + text_len].to_vec())
                        .map_err(|e| {
                            Error::new(
                                ErrorKind::InvalidData,
                                format!("Invalid UTF-8 in Text value: {}", e),
                            )
                        })?;
                    values.push(Value::Text(text));
                    offset += text_len;
                }
                3 => {
                    if bytes.len() < offset + 1 {
                        return Err(Error::new(
                            ErrorKind::InvalidData,
                            "Not enough bytes for Boolean",
                        ));
                    }

                    let bool_val = bytes[offset] != 0;
                    values.push(Value::Boolean(bool_val));
                    offset += 1;
                }
                4 => {
                    values.push(Value::Null);
                }
                _ => {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        format!("Unknown value type: {}", value_type),
                    ));
                }
            }
        }

        // Extract xmin and xmax
        if bytes.len() < offset + 8 {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "Not enough bytes for xmin",
            ));
        }

        let xmin = u64::from_le_bytes([
            bytes[offset],
            bytes[offset + 1],
            bytes[offset + 2],
            bytes[offset + 3],
            bytes[offset + 4],
            bytes[offset + 5],
            bytes[offset + 6],
            bytes[offset + 7],
        ]);
        offset += 8;

        if bytes.len() < offset + 8 {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "Not enough bytes for xmax",
            ));
        }

        let xmax = u64::from_le_bytes([
            bytes[offset],
            bytes[offset + 1],
            bytes[offset + 2],
            bytes[offset + 3],
            bytes[offset + 4],
            bytes[offset + 5],
            bytes[offset + 6],
            bytes[offset + 7],
        ]);
        offset += 8;

        Ok((
            Row {
                values,
                xmin,
                xmax: if xmax == INVALID_TRANSACTION_ID {
                    None
                } else {
                    Some(xmax)
                },
            },
            offset,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_row_serialization() {
        let mut values = Vec::new();
        let xmin = 75;
        let xmax = 89;

        values.push(Value::Integer(42));
        values.push(Value::Text("Hello".to_string()));
        values.push(Value::Boolean(true));
        values.push(Value::Null);
        let row = Row::new(values, xmin);

        let bytes = row.to_bytes();
        let (mut deserialized_row, _) = Row::from_bytes(&bytes).unwrap();

        assert_eq!(row.values.len(), deserialized_row.values().len());
        for (original, deserialized) in row.values.iter().zip(deserialized_row.values().iter()) {
            match (original, deserialized) {
                (Value::Integer(a), Value::Integer(b)) => assert_eq!(a, b),
                (Value::Text(a), Value::Text(b)) => assert_eq!(a, b),
                (Value::Boolean(a), Value::Boolean(b)) => assert_eq!(a, b),
                (Value::Null, Value::Null) => (),
                _ => panic!("Mismatched value types"),
            }
        }
        assert_eq!(deserialized_row.xmin(), xmin);
        assert_eq!(deserialized_row.xmax(), None);

        deserialized_row.set_xmax(xmax);

        let bytes = deserialized_row.to_bytes();
        let (row, _) = Row::from_bytes(&bytes).unwrap();

        assert_eq!(row.xmin(), xmin);
        assert_eq!(row.xmax(), Some(xmax));
    }

    #[test]
    fn test_invalid_row_serialization() {
        let bytes = vec![];

        assert!(Row::from_bytes(&bytes).is_err());
    }

    #[test]
    fn test_empty_row_serialization() {
        let values = vec![];
        let xmin = 50;

        let row = Row::new(values, xmin);
        let bytes = row.to_bytes();

        let (deserialized_row, _) = Row::from_bytes(&bytes).unwrap();

        assert_eq!(deserialized_row.values, vec![]);
        assert_eq!(deserialized_row.xmin, xmin);
        assert_eq!(deserialized_row.xmax, None);
    }
}
