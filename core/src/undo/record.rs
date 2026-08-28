use crate::undo::constants::NO_BACK_POINTER;
use std::io::{self, Error, ErrorKind};

#[derive(Debug, PartialEq)]
pub struct UndoRecord {
    row_bytes: Vec<u8>,
    back_pointer: Option<u64>, // undo log file offset
}

impl UndoRecord {
    pub fn new(row_bytes: Vec<u8>, back_pointer: Option<u64>) -> Self {
        Self {
            row_bytes,
            back_pointer,
        }
    }

    pub fn row_bytes(&self) -> &[u8] {
        &self.row_bytes
    }

    pub fn back_pointer(&self) -> Option<u64> {
        self.back_pointer
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();

        let byte_len = self.row_bytes.len();
        bytes.extend_from_slice(&(byte_len as u32).to_le_bytes());

        bytes.extend_from_slice(&self.row_bytes);

        if let Some(ptr) = self.back_pointer {
            bytes.extend_from_slice(&ptr.to_le_bytes());
        } else {
            bytes.extend_from_slice(&NO_BACK_POINTER.to_le_bytes());
        }

        bytes
    }

    pub fn from_bytes(bytes: &[u8]) -> io::Result<Self> {
        let mut offset = 0;

        if bytes.len() < offset + 4 {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "Not enough bytes for row bytes len",
            ));
        };
        let row_byte_len = u32::from_le_bytes([
            bytes[offset],
            bytes[offset + 1],
            bytes[offset + 2],
            bytes[offset + 3],
        ]) as usize;
        offset += 4;

        if bytes.len() < offset + row_byte_len {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "Not enough bytes for row bytes",
            ));
        };

        let row_bytes = bytes[offset..offset + row_byte_len].to_vec();
        offset += row_byte_len;

        if bytes.len() < offset + 8 {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "Not enough bytes for back pointer",
            ));
        };

        let back_pointer = u64::from_le_bytes([
            bytes[offset],
            bytes[offset + 1],
            bytes[offset + 2],
            bytes[offset + 3],
            bytes[offset + 4],
            bytes[offset + 5],
            bytes[offset + 6],
            bytes[offset + 7],
        ]);

        Ok(UndoRecord {
            row_bytes,
            back_pointer: if back_pointer == NO_BACK_POINTER {
                None
            } else {
                Some(back_pointer)
            },
        })
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::catalog::row::{Row, Value};

    fn sample_row_bytes() -> Vec<u8> {
        let values = vec![Value::Integer(3), Value::Text("Hello".to_string())];
        Row::new(values, 50).to_bytes()
    }

    #[test]
    fn test_undo_record_roundtrip_with_back_pointer() {
        let record = UndoRecord::new(sample_row_bytes(), Some(67598));
        let bytes = record.to_bytes();
        let deserialized = UndoRecord::from_bytes(&bytes).unwrap();
        assert_eq!(deserialized, record);
    }

    #[test]
    fn test_undo_record_roundtrip_without_back_pointer() {
        let record = UndoRecord::new(sample_row_bytes(), None);
        let bytes = record.to_bytes();
        let deserialized = UndoRecord::from_bytes(&bytes).unwrap();
        assert_eq!(deserialized, record);
        assert_eq!(deserialized.back_pointer, None);
    }

    #[test]
    fn test_undo_record_roundtrip_empty_row_bytes() {
        let record = UndoRecord::new(Vec::new(), Some(10));
        let bytes = record.to_bytes();
        let deserialized = UndoRecord::from_bytes(&bytes).unwrap();
        assert_eq!(deserialized, record);
    }

    #[test]
    fn test_undo_record_to_bytes_layout() {
        let row_bytes = vec![1, 2, 3];
        let record = UndoRecord::new(row_bytes.clone(), Some(99));
        let bytes = record.to_bytes();

        assert_eq!(bytes.len(), 4 + row_bytes.len() + 8);
        assert_eq!(&bytes[0..4], &(row_bytes.len() as u32).to_le_bytes());
        assert_eq!(&bytes[4..4 + row_bytes.len()], &row_bytes[..]);
        assert_eq!(&bytes[4 + row_bytes.len()..], &99u64.to_le_bytes());
    }

    #[test]
    fn test_undo_record_no_back_pointer_uses_sentinel() {
        let record = UndoRecord::new(vec![1, 2, 3], None);
        let bytes = record.to_bytes();
        let back_ptr_bytes = &bytes[bytes.len() - 8..];
        let back_ptr = u64::from_le_bytes(back_ptr_bytes.try_into().unwrap());
        assert_eq!(back_ptr, NO_BACK_POINTER);
    }

    #[test]
    fn test_undo_record_from_bytes_too_short_for_length_prefix() {
        let bytes = vec![1, 2, 3];
        assert!(UndoRecord::from_bytes(&bytes).is_err());
    }

    #[test]
    fn test_undo_record_from_bytes_too_short_for_row_bytes() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&10u32.to_le_bytes());
        bytes.extend_from_slice(&[1, 2, 3]);
        assert!(UndoRecord::from_bytes(&bytes).is_err());
    }

    #[test]
    fn test_undo_record_from_bytes_too_short_for_back_pointer() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&3u32.to_le_bytes());
        bytes.extend_from_slice(&[1, 2, 3]);
        bytes.extend_from_slice(&[0, 0, 0]);
        assert!(UndoRecord::from_bytes(&bytes).is_err());
    }
}
