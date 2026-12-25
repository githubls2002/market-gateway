use crate::{
    bars::{Bar, Period},
    catalog::{Catalog, Contract},
    config::Config,
    error::ApiResult,
    quotes::Snapshot,
    time::now_ms,
};
use anyhow::{Context, Result, ensure};
use parquet::{
    basic::Compression,
    data_type::{ByteArray, ByteArrayType, DoubleType, Int64Type},
    file::{
        metadata::KeyValue,
        properties::WriterProperties,
        reader::{FileReader, SerializedFileReader},
        writer::SerializedFileWriter,
    },
    record::RowAccessor,
    schema::parser::parse_message_type,
};
use rusqlite::{Connection, DatabaseName, OpenFlags};
use serde::Serialize;
use std::{
    collections::HashMap,
    fs::{self, File},
    path::{Path, PathBuf},
    sync::Arc,
};
use tempfile::NamedTempFile;

pub fn write_json(path: &Path, data: &impl Serialize) -> Result<()> {
    let mut file = NamedTempFile::new_in(path.parent().unwrap())?;
    serde_json::to_writer(file.as_file_mut(), data)?;
    file.persist(path)?;
    Ok(())
}

pub fn load_quotes(dir: &Path, catalog: &Catalog, simnow: bool) -> Vec<Snapshot> {
    let data: HashMap<String, Snapshot> = fs::read(dir.join("last_quotes.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default();
    data.into_iter()
        .filter_map(|(symbol, mut item)| {
            let row = catalog.resolve(&symbol)?;
            if row.symbol != symbol
                || !item.valid_for(row)
                || (!simnow && row.delivery_year != item.year)
            {
                return None;
            }
            item.is_stale = true;
            Some(item)
        })
        .collect()
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct Key {
    pub symbol: String,
    pub period: Period,
    pub floor: i64,
    year: Option<i32>,
}

impl Key {
    pub fn new(row: &Contract, period: Period) -> ApiResult<Self> {
        let floor = row.delivery_floor()?;
        Ok(Self {
            symbol: row.tq_symbol.clone(),
            period,
            floor,
            year: if floor > 0 { row.delivery_year } else { None },
        })
    }

    fn relative_path(&self) -> PathBuf {
        let mut folder = PathBuf::from("history").join(&self.symbol);
        if let Some(year) = self.year {
            folder.push(year.to_string());
        }
        folder.join(format!("{}.parquet", self.period.name()))
    }

    pub fn load(&self, root: &Path) -> Result<Vec<Bar>> {
        let file = root.join(self.relative_path());
        if !file.is_file() {
            return Ok(Vec::new());
        }
        let reader = SerializedFileReader::new(File::open(file)?)?;
        let meta = reader.metadata().file_metadata();
        let fields = meta.key_value_metadata().context("缺少历史文件标识")?;
        for (key, expected) in [
            ("symbol", self.symbol.as_str()),
            ("period", self.period.name()),
        ] {
            ensure!(
                fields
                    .iter()
                    .any(|v| v.key == key && v.value.as_deref() == Some(expected)),
                "历史文件的合约或周期不匹配"
            );
        }
        let names = meta.schema().get_fields().iter().map(|p| p.name());
        ensure!(
            names.eq([
                "time",
                "barId",
                "tradingDay",
                "open",
                "high",
                "low",
                "close",
                "volume"
            ]),
            "不兼容的历史文件格式"
        );
        let mut rows: Vec<Bar> = Vec::new();
        for row in reader.get_row_iter(None)? {
            let row = row?;
            let time = row.get_long(0)?;
            if time < self.floor {
                continue;
            }
            let bar = Bar {
                time,
                bar_id: row.get_long(1).ok(),
                trading_day: row.get_string(2).ok().cloned(),
                open: row.get_double(3)?,
                high: row.get_double(4)?,
                low: row.get_double(5)?,
                close: row.get_double(6)?,
                volume: row.get_double(7)?,
            };
            ensure!(
                bar.valid() && rows.last().is_none_or(|b| b.time < time),
                "无效历史记录"
            );
            rows.push(bar);
        }
        Ok(rows)
    }

    pub fn save(&self, root: &Path, rows: &[Bar]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let path = root.join(self.relative_path());
        let folder = path.parent().unwrap();
        fs::create_dir_all(folder)?;
        let schema = parse_message_type(
            "message schema {
            OPTIONAL INT64 time;
            OPTIONAL INT64 barId;
            OPTIONAL BINARY tradingDay (UTF8);
            OPTIONAL DOUBLE open;
            OPTIONAL DOUBLE high;
            OPTIONAL DOUBLE low;
            OPTIONAL DOUBLE close;
            OPTIONAL DOUBLE volume;
        }",
        )?;
        let metadata = vec![
            KeyValue::new("symbol".into(), self.symbol.clone()),
            KeyValue::new("source".into(), "tqsdk".to_string()),
            KeyValue::new("period".into(), self.period.name().to_string()),
            KeyValue::new("savedAt".into(), now_ms().to_string()),
            KeyValue::new("timezone".into(), "Asia/Shanghai".to_string()),
        ];
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(metadata))
            .set_compression(Compression::ZSTD(Default::default()))
            .build();
        let mut temp = NamedTempFile::new_in(folder)?;
        let mut writer =
            SerializedFileWriter::new(temp.as_file_mut(), Arc::new(schema), Arc::new(props))?;
        let mut group = writer.next_row_group()?;
        let times: Vec<_> = rows.iter().map(|r| r.time).collect();
        let defined = vec![1; rows.len()];
        let mut col = group.next_column()?.unwrap();
        col.typed::<Int64Type>()
            .write_batch(&times, Some(&defined), None)?;
        col.close()?;
        let ids: Vec<_> = rows.iter().filter_map(|r| r.bar_id).collect();
        let present: Vec<_> = rows.iter().map(|r| i16::from(r.bar_id.is_some())).collect();
        let mut col = group.next_column()?.unwrap();
        col.typed::<Int64Type>()
            .write_batch(&ids, Some(&present), None)?;
        col.close()?;
        let days: Vec<_> = rows
            .iter()
            .filter_map(|r| r.trading_day.as_deref().map(ByteArray::from))
            .collect();
        let present: Vec<_> = rows
            .iter()
            .map(|r| i16::from(r.trading_day.is_some()))
            .collect();
        let mut col = group.next_column()?.unwrap();
        col.typed::<ByteArrayType>()
            .write_batch(&days, Some(&present), None)?;
        col.close()?;
        let values: [fn(&Bar) -> f64; 5] =
            [|r| r.open, |r| r.high, |r| r.low, |r| r.close, |r| r.volume];
        for field in values {
            let mut col = group.next_column()?.unwrap();
            let numbers: Vec<_> = rows.iter().map(field).collect();
            col.typed::<DoubleType>()
                .write_batch(&numbers, Some(&defined), None)?;
            col.close()?;
        }
        group.close()?;
        writer.close()?;
        temp.persist(path)?;
        Ok(())
    }
}

// Import an old gateway's market data once. Never share open SQLite handles,
// SDK flow files or credentials. Repeating an interrupted import skips existing files.
pub fn import(config: &Config, source: &Path) -> Result<usize> {
    let tq = source.join("tqsdk");
    let catalog = Catalog::cached(&tq).context("未找到有效的 tqsdk/contracts.json")?;
    let mut count = 0;
    for (old, dest) in [
        (&tq, &config.tq_dir),
        (&source.join("simnow_intraday"), &config.sim_dir),
        (&source.join("ctp_md"), &config.ctp_dir),
    ] {
        let files: &[&str] = if dest == &config.ctp_dir {
            &["signals.sqlite3"]
        } else {
            &["last_quotes.json", "signals.sqlite3"]
        };
        for name in files {
            count += copy_once(&old.join(name), &dest.join(name))?;
        }
    }
    let options = Catalog::cached_options(&tq);
    if options.is_some() {
        count += copy_once(
            &tq.join("options.json"),
            &config.tq_dir.join("options.json"),
        )?;
    }
    for row in catalog
        .rows
        .iter()
        .chain(options.iter().flat_map(|cache| &cache.contracts))
    {
        for period in Period::ALL {
            let Ok(key) = Key::new(row, period) else {
                continue;
            };
            let file = key.relative_path();
            count += copy_once(&tq.join(&file), &config.tq_dir.join(&file))?;
        }
    }
    count += copy_once(
        &tq.join("contracts.json"),
        &config.tq_dir.join("contracts.json"),
    )?;
    Ok(count)
}

fn copy_once(from: &Path, to: &Path) -> Result<usize> {
    if !from.is_file() || to.exists() {
        return Ok(0);
    }
    let dir = to.parent().unwrap();
    fs::create_dir_all(dir)?;
    let file = NamedTempFile::new_in(dir)?;
    if from.extension().is_some_and(|ext| ext == "sqlite3") {
        let db = Connection::open_with_flags(from, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        db.backup(DatabaseName::Main, file.path(), None)?;
    } else {
        std::io::copy(&mut File::open(from)?, &mut file.as_file())?;
    }
    file.persist_noclobber(to)?;
    Ok(1)
}
