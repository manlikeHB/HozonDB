use std::{
    fs::File,
    io::{
        self, Read, Seek,
        SeekFrom::{self, Current},
        Write,
    },
    path::Path,
};

use super::constants::NO_BACK_POINTER;
use crate::undo::record::UndoRecord;

const MAGIC_NUMBER: u32 = 0x48554E44; // HUND

pub struct UndoLog {
    file: File,
}

impl UndoLog {
    pub fn new(db_name: &str) -> io::Result<Self> {
        let path = format!("{db_name}.undo");

        if Path::new(&path).exists() {
            let mut file = File::options().read(true).write(true).open(path)?;

            file.seek(SeekFrom::Start(0))?;

            // Verify magic number
            let mut magic_bytes = [0u8; 4];
            file.read_exact(&mut magic_bytes)?;
            let magic_number = u32::from_le_bytes(magic_bytes);

            if magic_number != MAGIC_NUMBER {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Invalid magic number",
                ));
            }

            file.seek(SeekFrom::End(0))?;

            return Ok(UndoLog { file });
        } else {
            let mut file = File::options()
                .read(true)
                .write(true)
                .create(true)
                .open(path)?;

            // add magic number
            file.write_all(&MAGIC_NUMBER.to_le_bytes())?;
            file.sync_all()?;

            file.seek(SeekFrom::End(0))?;

            return Ok(UndoLog { file });
        }
    }

    pub fn append(&mut self, record: &UndoRecord) -> io::Result<u64> {
        self.file.seek(SeekFrom::End(0))?;
        let record_bytes = record.to_bytes();
        let offset = self.file.seek(Current(0))?;
        self.file.write_all(&record_bytes)?;
        Ok(offset)
    }

    pub fn read_at(&mut self, offset: u64) -> io::Result<UndoRecord> {
        self.file.seek(SeekFrom::Start(offset))?;
        // read row bytes len
        let mut row_bytes_len_byte = [0u8; 4];
        self.file.read_exact(&mut row_bytes_len_byte)?;
        let row_bytes_len = u32::from_le_bytes(row_bytes_len_byte);

        // read row bytes
        let mut row_bytes = vec![0u8; row_bytes_len as usize];
        self.file.read_exact(&mut row_bytes)?;

        // read back pointer
        let mut back_ptr_bytes = [0u8; 8];
        self.file.read_exact(&mut back_ptr_bytes)?;
        let back_ptr = u64::from_le_bytes(back_ptr_bytes);
        let back_pointer = if back_ptr == NO_BACK_POINTER {
            None
        } else {
            Some(back_ptr)
        };

        Ok(UndoRecord::new(row_bytes, back_pointer))
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::catalog::row::{Row, Value};
    use std::fs;

    fn cleanup(db_name: &str) {
        let _ = fs::remove_file(format!("{db_name}.undo"));
    }

    fn sample_record(back_pointer: Option<u64>) -> UndoRecord {
        let values = vec![Value::Integer(3), Value::Text("Hello".to_string())];
        let row = Row::new(values, 50);
        UndoRecord::new(row.to_bytes(), back_pointer)
    }

    #[test]
    fn test_new_undo_log_writes_magic_number() {
        let db_name = "test_new_undo_log_writes_magic_number";
        cleanup(db_name);

        let mut undo_log = UndoLog::new(db_name).unwrap();
        undo_log.file.seek(SeekFrom::Start(0)).unwrap();
        let mut magic_bytes = [0u8; 4];
        undo_log.file.read_exact(&mut magic_bytes).unwrap();
        assert_eq!(u32::from_le_bytes(magic_bytes), MAGIC_NUMBER);

        cleanup(db_name);
    }

    #[test]
    fn test_reopen_existing_undo_log_succeeds() {
        let db_name = "test_reopen_existing_undo_log_succeeds";
        cleanup(db_name);

        {
            let _undo_log = UndoLog::new(db_name).unwrap();
        }
        assert!(UndoLog::new(db_name).is_ok());

        cleanup(db_name);
    }

    #[test]
    fn test_reopen_undo_log_rejects_bad_magic_number() {
        let db_name = "test_reopen_undo_log_rejects_bad_magic_number";
        cleanup(db_name);

        fs::write(format!("{db_name}.undo"), [0xDE, 0xAD, 0xBE, 0xEF]).unwrap();
        assert!(UndoLog::new(db_name).is_err());

        cleanup(db_name);
    }

    #[test]
    fn test_append_and_read_single_record() {
        let db_name = "test_append_and_read_single_record";
        cleanup(db_name);

        let mut undo_log = UndoLog::new(db_name).unwrap();
        let record = sample_record(Some(67598));

        let offset = undo_log.append(&record).unwrap();
        assert_eq!(undo_log.read_at(offset).unwrap(), record);

        cleanup(db_name);
    }

    #[test]
    fn test_append_multiple_records_preserves_offsets() {
        let db_name = "test_append_multiple_records_preserves_offsets";
        cleanup(db_name);

        let mut undo_log = UndoLog::new(db_name).unwrap();

        let record_a = sample_record(None);
        let record_b = sample_record(Some(1));
        let record_c = sample_record(Some(2));

        let offset_a = undo_log.append(&record_a).unwrap();
        let offset_b = undo_log.append(&record_b).unwrap();
        let offset_c = undo_log.append(&record_c).unwrap();

        assert!(offset_a < offset_b);
        assert!(offset_b < offset_c);

        assert_eq!(undo_log.read_at(offset_a).unwrap(), record_a);
        assert_eq!(undo_log.read_at(offset_b).unwrap(), record_b);
        assert_eq!(undo_log.read_at(offset_c).unwrap(), record_c);

        cleanup(db_name);
    }

    #[test]
    fn test_walk_chained_records_via_back_pointer() {
        let db_name = "test_walk_chained_records_via_back_pointer";
        cleanup(db_name);

        let mut undo_log = UndoLog::new(db_name).unwrap();

        let version_1 = sample_record(None);
        let offset_1 = undo_log.append(&version_1).unwrap();

        let version_2 = sample_record(Some(offset_1));
        let offset_2 = undo_log.append(&version_2).unwrap();

        let read_2 = undo_log.read_at(offset_2).unwrap();
        assert_eq!(read_2, version_2);

        let back_ptr = read_2
            .back_pointer()
            .expect("version 2 should point back to version 1");
        let read_1 = undo_log.read_at(back_ptr).unwrap();
        assert_eq!(read_1, version_1);
        assert_eq!(read_1.back_pointer(), None);

        cleanup(db_name);
    }

    #[test]
    fn test_append_after_read_does_not_corrupt_existing_data() {
        // Regression test: append must seek to true end-of-file itself,
        // not trust wherever the cursor was left by a previous read.
        let db_name = "test_append_after_read_does_not_corrupt_existing_data";
        cleanup(db_name);

        let mut undo_log = UndoLog::new(db_name).unwrap();

        let record_a = sample_record(None);
        let offset_a = undo_log.append(&record_a).unwrap();

        let read_a = undo_log.read_at(offset_a).unwrap();
        assert_eq!(read_a, record_a);

        let record_b = sample_record(Some(offset_a));
        let offset_b = undo_log.append(&record_b).unwrap();
        assert!(offset_b >= offset_a + record_a.to_bytes().len() as u64);

        assert_eq!(undo_log.read_at(offset_a).unwrap(), record_a);
        assert_eq!(undo_log.read_at(offset_b).unwrap(), record_b);

        cleanup(db_name);
    }

    #[test]
    fn test_read_at_out_of_bounds_offset_errors() {
        let db_name = "test_read_at_out_of_bounds_offset_errors";
        cleanup(db_name);

        let mut undo_log = UndoLog::new(db_name).unwrap();
        undo_log.append(&sample_record(None)).unwrap();

        assert!(undo_log.read_at(10_000).is_err());

        cleanup(db_name);
    }
}
